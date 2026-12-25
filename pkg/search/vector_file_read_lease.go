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
	ordinal, ok := l.idToOrdinal[id]
	if !ok {
		return nil, false
	}
	vec, _, _ := l.at(nil, ordinal)
	return vec, vec != nil
}

// view returns id's vector, whether it is lent from the mapping, and nil when
// there is none. scratch may hold a row that cannot be lent (vectorRows.open). A
// row that does not open fails the store and is an error.
func (l *vectorFileReadLease) view(scratch []float32, id string) (vec []float32, lent bool, err error) {
	ordinal, ok := l.idToOrdinal[id]
	if !ok {
		return nil, false, nil
	}
	return l.at(scratch, ordinal)
}

// at is view for the vector at ordinal.
func (l *vectorFileReadLease) at(scratch []float32, ordinal int64) (vec []float32, lent bool, err error) {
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
		if vec, err = l.rows.read(l.reader, ordinal); err != nil {
			return nil, false, l.rowErr.note(err)
		}
		return vec, false, nil
	}
	offset := vecHeaderSize + int(ordinal)*stride
	if offset < vecHeaderSize || offset+stride > len(l.data) {
		return nil, false, nil
	}
	stored := l.data[offset : offset+stride]
	if vec := l.rows.lend(stored); vec != nil {
		return vec, true, nil
	}
	if vec, err = l.rows.open(stored, ordinal, scratch); err != nil {
		return nil, false, l.rowErr.note(err)
	}
	return vec, false, nil
}

func (l *vectorFileReadLease) IterateChunked(chunkSize int, fn func(ids []string, vectors [][]float32) error) error {
	return l.iterateChunked(chunkSize, nil, fn)
}

// iterateChunked is a vectorIteration.
func (l *vectorFileReadLease) iterateChunked(chunkSize int, want vectorSelection, fn func(ids []string, vectors [][]float32) error) error {
	return visitOrdinals(ordinalsOf(l.idToOrdinal), chunkSize, want, func(entry vectorOrdinal) ([]float32, error) {
		vector, _, _ := l.at(nil, entry.ordinal)
		if vector == nil {
			return nil, fmt.Errorf("mapped vector ordinal %d for %q is unavailable", entry.ordinal, entry.id)
		}
		return vector, nil
	}, fn)
}

// vectorOrdinal is one entry of a vector file.
type vectorOrdinal struct {
	ordinal int64
	id      string
}

func ordinalsOf(ids map[string]int64) []vectorOrdinal {
	entries := make([]vectorOrdinal, 0, len(ids))
	for id, ordinal := range ids {
		entries = append(entries, vectorOrdinal{ordinal: ordinal, id: id})
	}
	return entries
}

// visitOrdinals is the one walk over a vector file (vectorIteration), in the
// order of the file. The caller says how a vector is read. It uses the room of
// entries, and visit must not keep the slices it gets.
func visitOrdinals(entries []vectorOrdinal, size int, want vectorSelection, read func(vectorOrdinal) ([]float32, error), visit func(ids []string, vectors [][]float32) error) error {
	if size <= 0 {
		size = 10000
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ordinal < entries[j].ordinal })
	ids := make([]string, 0, size)
	vectors := make([][]float32, 0, size)
	for len(entries) > 0 {
		var chunk []vectorOrdinal
		if chunk, entries = nextOrdinals(entries, size, want); len(chunk) == 0 {
			continue
		}
		ids, vectors = ids[:0], vectors[:0]
		for _, entry := range chunk {
			vector, err := read(entry)
			if err != nil {
				return err
			}
			ids = append(ids, entry.id)
			vectors = append(vectors, vector)
		}
		if err := visit(ids, vectors); err != nil {
			return err
		}
	}
	return nil
}

// nextOrdinals cuts the next chunk of size entries off and returns those want
// takes. It uses the room of entries.
func nextOrdinals(entries []vectorOrdinal, size int, want vectorSelection) (chunk, rest []vectorOrdinal) {
	size = min(size, len(entries))
	chunk, rest = entries[:size], entries[size:]
	if want == nil {
		return chunk, rest
	}
	ids, take := make([]string, size), make([]bool, size)
	for i, entry := range chunk {
		ids[i] = entry.id
	}
	want(ids, take)
	taken := chunk[:0]
	for i, entry := range chunk {
		if take[i] {
			taken = append(taken, entry)
		}
	}
	return taken, rest
}

var nativeLittleEndian = func() bool {
	value := uint16(1)
	return *(*byte)(unsafe.Pointer(&value)) == 1
}()
