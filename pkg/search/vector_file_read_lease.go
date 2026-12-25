package search

import (
	"errors"
	"fmt"
	"os"
	"sort"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/util"
)

// vectorFileReadLease is an immutable snapshot used by HNSW construction.
// The mapped bytes and ordinal table remain stable until Close. Returned
// vectors are borrowed read-only views, or copies of sealed rows, and must not
// escape the callback that requested them.
type vectorFileReadLease struct {
	dimensions  int
	rows        vectorRows
	rowErr      *vectorRowFailure
	idToOrdinal map[string]int64
	data        []byte
	reader      *security.RootedFile
	readBytes   int64
	unmap       func() error
	closeOnce   lifecycle.OnceCompletion
}

// errVectorFileUnmapped marks a readable file the platform would not map, for
// example ENOMEM from a whole-file mapping. Its rows stay readable with ReadAt.
var errVectorFileUnmapped = errors.New("vector file mapping unavailable")

func (v *VectorFileStore) beginReadLease() (*vectorFileReadLease, error) {
	v.appendMu.Lock()
	defer v.appendMu.Unlock()
	v.mu.RLock()
	defer v.mu.RUnlock()
	lease, err := v.newMappedReadLeaseLocked()
	if errors.Is(err, errVectorFileUnmapped) {
		// Preserve ReadAt operation when mapping is unavailable, but pin the
		// same file and ordinal table rather than looking up current IDs.
		// Updates append rows and compaction replaces the file, so this owned
		// handle keeps the immutable generation until the lease closes.
		file, openErr := security.OpenRootedFile(v.vecPath, os.O_RDONLY, 0)
		if openErr != nil {
			return nil, openErr
		}
		info, statErr := file.Stat()
		if statErr != nil {
			return nil, errors.Join(statErr, file.Close())
		}
		lease = &vectorFileReadLease{dimensions: v.dimensions, rows: v.rows, rowErr: v.rowErr, reader: file, readBytes: info.Size()}
	} else if err != nil {
		return nil, err
	}
	ordinals := make(map[string]int64, len(v.idToOrdinal))
	for id, ordinal := range v.idToOrdinal {
		ordinals[id] = ordinal
	}
	lease.idToOrdinal = ordinals
	return lease, nil
}

// newMappedReadLeaseLocked maps the current file. Callers own mu and decide
// whether the ordinal table is borrowed under that lock or copied as a snapshot.
func (v *VectorFileStore) newMappedReadLeaseLocked() (*vectorFileReadLease, error) {
	if v.closed || v.file == nil {
		return nil, errVecFileClosed
	}
	stat, err := v.file.Stat()
	if err != nil {
		return nil, err
	}
	if stat.Size() < 0 || uint64(stat.Size()) > uint64(^uint(0)>>1) {
		return nil, fmt.Errorf("%w: vector file size %d cannot be mapped on this platform", errVectorFileUnmapped, stat.Size())
	}
	data, unmap, err := v.mapFile(v.file.File, int(stat.Size()))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errVectorFileUnmapped, err)
	}
	return &vectorFileReadLease{dimensions: v.dimensions, rows: v.rows, rowErr: v.rowErr, idToOrdinal: v.idToOrdinal, data: data, unmap: unmap}, nil
}

func (l *vectorFileReadLease) Close() error {
	if l == nil {
		return nil
	}
	return l.closeOnce.Do(func() error {
		var err error
		if l.unmap != nil {
			err = l.unmap()
		}
		if l.reader != nil {
			err = errors.Join(err, l.reader.Close())
			l.reader = nil
		}
		l.data = nil
		return err
	})
}

func (l *vectorFileReadLease) Lookup(id string) ([]float32, bool) {
	vec, ok, _ := l.lookupInto(nil, id)
	return vec, ok
}

// lookupInto is Lookup that opens a sealed row into scratch, when it has the
// file's dimensions. A row that does not open fails the store and is an error.
func (l *vectorFileReadLease) lookupInto(scratch []float32, id string) ([]float32, bool, error) {
	ordinal, ok := l.idToOrdinal[id]
	if !ok {
		return nil, false, nil
	}
	return l.row(scratch, ordinal)
}

// row is Lookup for a caller that knows the row's number.
func (l *vectorFileReadLease) row(scratch []float32, ordinal int64) ([]float32, bool, error) {
	if ordinal < 0 || l.dimensions <= 0 {
		return nil, false, nil
	}
	vectorBytes, valid := util.SafeIntProduct(l.dimensions, 4)
	if !valid || vectorBytes == 0 {
		return nil, false, nil
	}
	stride := vectorBytes + l.rows.overhead
	if l.reader != nil {
		if ordinal >= (l.readBytes-vecHeaderSize)/int64(stride) {
			return nil, false, nil
		}
		value, err := l.rows.read(l.reader, ordinal)
		return value, err == nil, l.rowErr.note(err)
	}
	offset := vecHeaderSize + int(ordinal)*stride
	if offset < vecHeaderSize || offset+stride > len(l.data) {
		return nil, false, nil
	}
	bytes := l.data[offset : offset+stride]
	if l.rows.seal == nil && nativeLittleEndian {
		return unsafe.Slice((*float32)(unsafe.Pointer(&bytes[0])), l.dimensions), true, nil
	}
	// Mapped platforms supported by NornicDB are little-endian today. Keep a
	// correct fallback for future ports without changing the on-disk format.
	if len(scratch) != l.dimensions {
		scratch = make([]float32, l.dimensions)
	}
	if err := l.rows.decode(scratch, bytes, ordinal); err != nil {
		return nil, false, l.rowErr.note(err)
	}
	return scratch, true, nil
}

func (l *vectorFileReadLease) IterateChunked(chunkSize int, fn func(ids []string, vectors [][]float32) error) error {
	if chunkSize <= 0 {
		chunkSize = 10000
	}
	type ordinalID struct {
		ordinal int64
		id      string
	}
	entries := make([]ordinalID, 0, len(l.idToOrdinal))
	for id, ordinal := range l.idToOrdinal {
		entries = append(entries, ordinalID{ordinal: ordinal, id: id})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ordinal < entries[j].ordinal })
	ids := make([]string, 0, chunkSize)
	vectors := make([][]float32, 0, chunkSize)
	for _, entry := range entries {
		vector, ok := l.Lookup(entry.id)
		if !ok {
			return fmt.Errorf("mapped vector ordinal %d for %q is unavailable", entry.ordinal, entry.id)
		}
		ids = append(ids, entry.id)
		vectors = append(vectors, vector)
		if len(ids) == chunkSize {
			if err := fn(ids, vectors); err != nil {
				return err
			}
			ids = ids[:0]
			vectors = vectors[:0]
		}
	}
	if len(ids) > 0 {
		return fn(ids, vectors)
	}
	return nil
}

var nativeLittleEndian = func() bool {
	value := uint16(1)
	return *(*byte)(unsafe.Pointer(&value)) == 1
}()
