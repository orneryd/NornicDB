// Package search provides file-backed vector storage for memory-efficient indexing.
//
// VectorFileStore implements append-only vector storage: vectors are written to a
// fixed-stride .vec file and only ID-to-ordinal metadata is kept in RAM. This allows BuildIndexes
// to index large datasets without holding 2–3× vector data in memory. Vectors are
// stored normalized (one copy per id, cosine-only) per the indexing-memory plan.
package search

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/localization"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

const (
	vecFileMagic             = "NVF\n"
	vecFileVersion           = 3 // 3: vector-entry keys (vectorEntryKeyFormat); older stores are rebuilt
	vecHeaderSize            = 64
	vectorScoreReadBatchSize = 1024 * 1024
)

var (
	errVecFileClosed = errors.New("vector file store is closed")
)

// VectorFileStore is an append-only vector store backed by a file.
// Only ID-to-ordinal metadata is kept in RAM; vector data lives on disk.
// All vectors are stored normalized (one copy per id).
type VectorFileStore struct {
	// metadataCipher seals the tuple's files in an encrypted store; its rows
	// use a key derived from it and the file's header (rows).
	metadataCipher *storage.SearchCheckpointCipher
	logSlot        *atomic.Pointer[slog.Logger]
	dimensions     int
	vecPath        string
	metaPath       string

	// checkpointMu orders the publications of the tuple with whatever replaces
	// or closes its file (compaction, relocation, Load, Close). appendMu orders
	// appends with the same. Lock order: checkpointMu, appendMu, mu.
	checkpointMu sync.Mutex
	mu           sync.RWMutex
	appendMu     sync.Mutex
	file         *security.RootedFile
	rows         vectorRows // the form of file's rows, replaced with it
	rowErr       *vectorRowFailure
	syncFile     func(*os.File) error
	writeRecord  func(*os.File, string, []float32) error // set by tests, instead of rows.append
	mapFile      func(*os.File, int) ([]byte, func() error, error)
	idToOrdinal  map[string]int64
	// By ordinal, and replaced with idToOrdinal: the key and the length of each
	// row, and whether the row is one of a vector that was replaced or removed.
	// layout changes when the rows get other ordinals.
	rowKeys               []vectorEntryID
	rowDead               []bool
	rowLengths            vectorRowLengths
	layout                uint64
	nodeLabels            map[string][]string
	nodeTypes             map[string]string
	nodeNamedVectors      map[string]map[string]string
	nodePropertyVectors   map[string]map[string]string
	nodeChunkVectors      map[string][]string
	nodeMetadataPersisted bool
	nodeTypesPersisted    bool
	nextOrdinal           int64
	buildIndexedCount     int64 // last checkpoint count; persisted in .meta for resume
	obsoleteCount         int64 // approximate number of stale slots in .vec from updates/deletes
	scoreScratchPool      sync.Pool
	queryReadMap          *vectorFileReadLease // borrowed only while mu is read-locked; nil reads with ReadAt
	queryReadSlots        int64                // slot count queryReadMap was established for, mapped or not
	closed                bool
	// The codes of the rows, made when searches over the rows find that they do not
	// stay in memory (wantRowCodes). codes and codesFailed are guarded by mu;
	// background runs their making and ends it with its context, nil makes none.
	codes        *vectorRowCodes
	codesFailed  bool
	makingCodes  atomic.Bool
	background   func(func(context.Context)) bool
	pageInMemory func(data []byte, at int) bool
	// generation changes on every committed content change; checkpointLoaded,
	// checkpointDigest and publicationErr describe the last committed tuple.
	generation       vectorCheckpointGeneration
	checkpointLoaded bool
	checkpointDigest string
	publicationErr   error

	// appendErr is why vectors.vec takes no more vectors: a failed append left
	// part of a row that could not be cut off. It holds for appendErrFile only,
	// so a compacted or relocated file takes vectors again. refusing is whether
	// the last append failed; both guarded by appendMu.
	appendErr     error
	appendErrFile *security.RootedFile
	refusing      bool
}

type vfsCandidateOffset struct {
	id      string
	index   int // the caller's
	ordinal int64
	vecOff  int64
	length  float32
}

type vfsScoreScratch struct {
	offsets []vfsCandidateOffset
	batch   []byte
	row     []float32 // reusable decoded row for ReadAt scoring; mapped reads borrow directly
	code    rowCode   // the same for a code
}

// Has reports whether id is present in the id-to-ordinal map.
func (v *VectorFileStore) Has(id string) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	_, ok := v.idToOrdinal[id]
	return ok
}

// stateVersion is the tuple's derivative identity: live count, committed slot
// count and the generation that changes on every committed content change, so
// a derivative (ANN overlay, graph) can tell its own source apart.
func (v *VectorFileStore) stateVersion() (count int, slots int64, generation vectorCheckpointGeneration) {
	if v == nil {
		return 0, 0, vectorCheckpointGeneration{}
	}
	v.mu.RLock()
	count = len(v.idToOrdinal)
	slots = v.nextOrdinal
	generation = v.generation
	v.mu.RUnlock()
	return count, slots, generation
}

// vectorCheckpointGeneration identifies a source lineage and its mutations.
// Only a new lineage allocates an epoch; normal Add/Remove operations increment
// a value counter rather than generating and allocating a UUID per vector.
type vectorCheckpointGeneration struct {
	Epoch    string `msgpack:"epoch"`
	Revision uint64 `msgpack:"revision"`
}

func (g *vectorCheckpointGeneration) advance() {
	g.Revision++
	if g.Revision == 0 {
		g.Epoch = uuid.NewString()
	}
}

// VectorFileStoreMeta is persisted to the .meta file (msgpack).
type VectorFileStoreMeta struct {
	Version               int                          `msgpack:"v"`
	Dimensions            int                          `msgpack:"dim"`
	IDToOrdinal           map[string]int64             `msgpack:"id2ord"`
	DataSlots             int64                        `msgpack:"slots"`
	BuildIndexedCount     int64                        `msgpack:"build_count,omitempty"` // last checkpoint count during BuildIndexes; used for resume
	NodeLabels            map[string][]string          `msgpack:"node_labels,omitempty"`
	NodeTypes             map[string]string            `msgpack:"node_types,omitempty"`
	NodeNamedVectors      map[string]map[string]string `msgpack:"node_named_vectors,omitempty"`
	NodePropertyVectors   map[string]map[string]string `msgpack:"node_property_vectors,omitempty"`
	NodeChunkVectors      map[string][]string          `msgpack:"node_chunk_vectors,omitempty"`
	NodeMetadataPersisted bool                         `msgpack:"node_metadata_persisted,omitempty"`
	NodeTypesPersisted    bool                         `msgpack:"node_types_persisted,omitempty"`
	// Integrity and derivative identity of this exact tuple. A .meta without
	// them cannot certify its payload/associations and is rebuilt.
	MetadataDigest string                     `msgpack:"metadata_digest,omitempty"`
	PayloadDigest  string                     `msgpack:"payload_digest,omitempty"`
	Generation     vectorCheckpointGeneration `msgpack:"generation,omitempty"`

	// SealedRowLengths is rowLengths as it is stored, bound to the payload by a
	// digest of its own (vectorRowLengths.seal). It is optional and stays out of
	// MetadataDigest, so that a version that does not know it accepts the tuple.
	SealedRowLengths []byte `msgpack:"row_lengths,omitempty" json:"-"`
	rowLengths       vectorRowLengths
}

// NewVectorFileStore creates a new file-backed store and opens the vector file for append.
// vecBasePath is the path prefix: .vec and .meta will be appended.
// If the .vec file exists it is opened for append; otherwise it is created with a header.
func NewVectorFileStore(vecBasePath string, dimensions int) (*VectorFileStore, error) {
	return newVectorFileStore(vecBasePath, dimensions, nil)
}

func newVectorFileStore(vecBasePath string, dimensions int, cipher *storage.SearchCheckpointCipher) (*VectorFileStore, error) {
	if dimensions <= 0 {
		return nil, localizedError(localization.SearchDimensionsMustBePositive(dimensions), nil)
	}
	if err := recoverVectorCheckpoint(vecBasePath, cipher); err != nil {
		return nil, err
	}
	vecPath := vecBasePath + ".vec"
	metaPath := vecBasePath + ".meta"

	v := &VectorFileStore{
		metadataCipher:      cipher,
		dimensions:          dimensions,
		generation:          vectorCheckpointGeneration{Epoch: uuid.NewString()},
		vecPath:             vecPath,
		metaPath:            metaPath,
		rowErr:              &vectorRowFailure{},
		idToOrdinal:         make(map[string]int64),
		nodeLabels:          make(map[string][]string),
		nodeTypes:           make(map[string]string),
		nodeNamedVectors:    make(map[string]map[string]string),
		nodePropertyVectors: make(map[string]map[string]string),
		nodeChunkVectors:    make(map[string][]string),
		syncFile: func(f *os.File) error {
			return f.Sync()
		},
		mapFile:      mapVectorFileReadOnly,
		pageInMemory: vectorPageInMemory,
	}
	v.rowErr.report = func(err error) {
		logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "⚠️ Search: %v; vector searches fail until the index is built again or the server is restarted", err)
	}
	v.scoreScratchPool = sync.Pool{
		New: func() any {
			return &vfsScoreScratch{
				offsets: make([]vfsCandidateOffset, 0, 256),
				batch:   make([]byte, 0, 64*1024),
			}
		},
	}

	// Open or create .vec file
	exists := false
	if _, err := security.RootedStat(vecPath); err == nil {
		exists = true
	}
	if err := security.EnsureRootedParent(vecPath, 0o755); err != nil {
		return nil, err
	}

	flags := os.O_RDWR | os.O_CREATE | os.O_APPEND
	var err error
	v.file, err = security.OpenRootedFile(vecPath, flags, 0o644)
	if err != nil {
		return nil, err
	}

	if !exists {
		if err := v.writeHeader(); err != nil {
			v.file.Close()
			return nil, err
		}
	} else {
		// Verify header
		if err := v.readHeader(); err != nil {
			v.file.Close()
			return nil, err
		}
	}
	stat, err := v.file.Stat()
	if err != nil {
		v.file.Close()
		return nil, err
	}
	dataBytes := stat.Size() - vecHeaderSize
	stride, ok := vectorRowBytes(dimensions, cipher)
	if !ok || dataBytes < 0 || dataBytes%stride != 0 {
		v.file.Close()
		return nil, rejectVectorCheckpoint(fmt.Errorf("invalid fixed-stride vector file size: %d", stat.Size()))
	}
	v.nextOrdinal = dataBytes / stride

	return v, nil
}

func (v *VectorFileStore) writeHeader() error {
	header, err := newVectorFileHeader(v.dimensions, v.metadataCipher)
	if err != nil {
		return err
	}
	if v.rows, err = vectorRowsFor(header, v.dimensions, v.metadataCipher); err != nil {
		return err
	}
	_, err = v.file.Write(header)
	return err
}

// readHeader admits the open file and takes the form of its rows from it.
func (v *VectorFileStore) readHeader() error {
	header := make([]byte, vecHeaderSize)
	if _, err := v.file.ReadAt(header, 0); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return rejectVectorCheckpoint(err)
		}
		return err
	}
	rows, err := vectorRowsFor(header, v.dimensions, v.metadataCipher)
	if err != nil {
		return err
	}
	v.rows = rows
	return nil
}

// Add appends a normalized vector to the store. vec is normalized in place/copied; only one copy is stored.
func (v *VectorFileStore) Add(id string, vec []float32) error {
	if len(vec) != v.dimensions {
		return ErrDimensionMismatch
	}
	return v.addNormalized(id, vector.Normalize(vec), rowLength(vec))
}

// addNormalized is Add for a vector of the store's dimensions that
// vector.Normalize normalized before; length is its rowLength.
func (v *VectorFileStore) addNormalized(id string, normalized []float32, length float32) error {
	v.appendMu.Lock()
	defer v.appendMu.Unlock()

	v.mu.RLock()
	if err := v.checkpointHealthLocked(); err != nil {
		v.mu.RUnlock()
		return err
	}
	file, rows := v.file, v.rows
	writeFn := v.writeRecord
	v.mu.RUnlock()

	if v.appendErr != nil && v.appendErrFile == file {
		return v.appendErr
	}

	ordinal := v.nextOrdinal
	var err error
	if writeFn != nil {
		err = writeFn(file.File, id, normalized)
	} else {
		err = rows.append(file.File, normalized, ordinal)
	}
	if err != nil {
		return v.appendFailed(file, rows.offset(ordinal), err)
	}
	v.refusing = false

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return errVecFileClosed
	}
	v.nextOrdinal++
	replaced, existed := v.idToOrdinal[id]
	if existed {
		v.rowDead[replaced] = true
	}
	v.idToOrdinal[id] = ordinal
	v.setRowLocked(ordinal, id, length)
	v.generation.advance()
	if existed {
		v.obsoleteCount++
	}
	return nil
}

// appendFailed cuts what a failed append left behind size, the end of the last
// whole row: a full disk takes part of a row, and every later vector would be read
// shifted. When it cannot be cut, the file takes no more vectors. A run of
// failures is logged once. The caller holds appendMu and returns the error.
func (v *VectorFileStore) appendFailed(file *security.RootedFile, size int64, cause error) error {
	logger := loggerFromSlot(v.logSlot)
	if !v.refusing {
		v.refusing = true
		logSearchPrintfWithLogger(logger, "⚠️ Search: writing a vector to %s failed: %v; until writing works again, new vectors are missing from vector searches, and stay so until they are written again or the server is restarted", v.vecPath, cause)
	}
	// Through a handle of its own: the append handle may not cut on every system.
	cut, err := security.OpenRootedFile(v.vecPath, os.O_WRONLY, 0)
	if err == nil {
		err = errors.Join(cut.Truncate(size), cut.Close())
	}
	if err == nil {
		return cause
	}
	v.appendErr = fmt.Errorf("search: %s takes no more vectors: a failed write (%w) left part of a vector that could not be removed: %w", v.vecPath, cause, err)
	v.appendErrFile = file
	logSearchPrintfWithLogger(logger, "⚠️ %v; that lasts until the file is replaced, by a compaction or a move, or the server is restarted; the vectors refused until then are missing from vector searches until they are written again or the server is restarted", v.appendErr)
	return v.appendErr
}

// Remove deletes id from the live id-to-ordinal map.
// The old .vec slot is left in-place and reclaimed by compaction.
func (v *VectorFileStore) Remove(id string) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return false
	}
	ordinal, ok := v.idToOrdinal[id]
	if !ok {
		return false
	}
	v.rowDead[ordinal] = true
	delete(v.idToOrdinal, id)
	v.generation.advance()
	v.obsoleteCount++
	return true
}

// GetVector returns a copy of the stored (normalized) vector for id, or (nil, false) if not found.
func (v *VectorFileStore) GetVector(id string) ([]float32, bool) {
	if err := v.lockQueryRead(); err != nil {
		return nil, false
	}
	defer v.mu.RUnlock()
	stored, borrowed, ok := v.vectorLocked(id)
	if !ok {
		return nil, false
	}
	if borrowed {
		return append([]float32(nil), stored...), true
	}
	return stored, true
}

// holds reports whether id's row and length are those of raw. It compares while
// holding the mapping's read lease: a mapped row is borrowed and must not escape
// that lease; a disk or sealed row is released as soon as the comparison
// completes. A row whose length is not known yet gets raw's.
func (v *VectorFileStore) holds(id string, raw []float32) bool {
	length := rowLength(raw)
	if err := v.lockQueryRead(); err != nil {
		return false
	}
	stored, _, ok := v.vectorLocked(id)
	ok = ok && vector.EqualNormalized(stored, raw)
	ordinal, generation := v.idToOrdinal[id], v.generation
	known := v.rowLengths.at(ordinal)
	v.mu.RUnlock()
	if !ok || known == length {
		return ok
	}
	if known != 0 {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.generation == generation {
		v.rowLengths.set(ordinal, length)
	}
	return true
}

// vectorLocked reads id's row while mu is read-locked by lockQueryRead.
// A mapped row is a borrowed view valid only under that lock; a row the query
// mapping does not cover is copied with ReadAt, and a sealed row is opened into
// a copy. A sealed row that does not open fails the store (vectorRowFailure).
func (v *VectorFileStore) vectorLocked(id string) ([]float32, bool, bool) {
	ordinal, ok := v.idToOrdinal[id]
	if !ok || ordinal < 0 || ordinal >= v.nextOrdinal || v.closed || v.file == nil {
		return nil, false, false
	}
	if v.queryReadMap != nil {
		if stored, lent, _ := v.queryReadMap.view(nil, id); stored != nil {
			return stored, lent, true
		}
	}
	vec, err := v.rows.read(v.file, ordinal)
	v.rowErr.note(err)
	return vec, false, err == nil
}

// scoreCandidatesDot scores candidate IDs directly from the vector file without
// allocating a []float32 per candidate. This reduces query-path allocation pressure
// for large rerank windows.
func (v *VectorFileStore) scoreCandidatesDot(ctx context.Context, normalizedQuery []float32, candidates []Candidate) ([]ScoredCandidate, error) {
	// Clamp both operands to retain short-query behavior.
	dims := min(len(normalizedQuery), v.dimensions)
	scored := make([]ScoredCandidate, 0, len(candidates))
	err := v.visitRows(ctx, dims, candidates, func(entry vfsCandidateOffset, row []float32) {
		// Both mapped and decoded rows use the same shared float32 kernel.
		score := vector.DotProductSIMD(normalizedQuery[:dims], row)
		scored = append(scored, ScoredCandidate{ID: entry.id, Score: float64(score)})
	})
	if err != nil || len(scored) == 0 {
		return nil, err
	}
	slices.SortFunc(scored, func(a, b ScoredCandidate) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return 0
	})
	return scored, nil
}

// visitRows calls visit with the first dims coordinates of every candidate's row,
// in the order of the file. A candidate without a row is not visited. The store's
// read lock is held throughout.
func (v *VectorFileStore) visitRows(ctx context.Context, dims int, candidates []Candidate, visit func(entry vfsCandidateOffset, row []float32)) error {
	work := newSearchBatch(ctx)
	if err := work.check(); err != nil {
		return err
	}
	if err := v.lockQueryRead(); err != nil {
		return err
	}
	defer v.mu.RUnlock()
	if v.closed || v.file == nil || dims <= 0 {
		return nil
	}

	scratch := v.getScoreScratch(len(candidates), 0)
	defer v.putScoreScratch(scratch)
	offsets := scratch.offsets[:0]
	for i, cand := range candidates {
		if work.boundary() {
			if err := work.check(); err != nil {
				return err
			}
		}
		ordinal, ok := v.idToOrdinal[cand.ID]
		if !ok || ordinal < 0 || ordinal >= v.nextOrdinal {
			continue
		}
		offsets = append(offsets, vfsCandidateOffset{id: cand.ID, index: i, ordinal: ordinal})
	}
	return v.readRowsLocked(&work, scratch, dims, offsets, false, visit, nil)
}

// readRowsLocked is the one reader of many rows for a query: it calls visit with
// the first dims coordinates of each row named by offsets, in the order of the
// file. It sets the place and the length of each, and reuses offsets. A row is
// borrowed until visit returns. Rows past the end of the file, as an append leaves
// them that the disk cut off, are not visited but given to missing, when set. With
// apart, only the bytes of these rows are read: a mapping, or one read for many rows,
// would bring in what lies between them. The caller has the read lock of
// lockQueryRead.
func (v *VectorFileStore) readRowsLocked(work *searchBatch, scratch *vfsScoreScratch, dims int, offsets []vfsCandidateOffset, apart bool, visit func(entry vfsCandidateOffset, row []float32), missing func(entry vfsCandidateOffset)) error {
	offsetsSorted := true
	for i := range offsets {
		offsets[i].vecOff = v.rows.offset(offsets[i].ordinal)
		offsets[i].length = v.rowLengths.at(offsets[i].ordinal)
		offsetsSorted = offsetsSorted && (i == 0 || offsets[i-1].vecOff <= offsets[i].vecOff)
	}
	if len(offsets) == 0 {
		return nil
	}
	if !offsetsSorted {
		slices.SortFunc(offsets, func(a, b vfsCandidateOffset) int { return cmp.Compare(a.vecOff, b.vecOff) })
	}

	if v.queryReadMap != nil && !apart {
		// Rows the mapping does not cover stay in offsets for ReadAt below.
		unmapped := offsets[:0]
		for _, entry := range offsets {
			if work.boundary() {
				if err := work.check(); err != nil {
					return err
				}
			}
			stored, _, err := v.queryReadMap.at(scratch.fullRow(v.rows), entry.ordinal)
			if err != nil {
				return err
			}
			if stored == nil {
				unmapped = append(unmapped, entry)
				continue
			}
			visit(entry, stored[:dims])
		}
		offsets = unmapped
	}
	if len(offsets) > 0 {
		vecBytes := v.rows.storedBytes(dims)
		maxBatchBytes := vectorScoreReadBatchSize
		if vecBytes > maxBatchBytes {
			maxBatchBytes = vecBytes
		}
		if cap(scratch.batch) < maxBatchBytes {
			scratch.batch = make([]byte, maxBatchBytes)
		}
		batch := scratch.batch[:maxBatchBytes]
		// Decode into one scratch-owned row per call, not one allocation per
		// candidate. Mapped-only scoring does not acquire this buffer.
		row := scratch.scoringRow(v.rows, dims)
		for i := 0; i < len(offsets); {
			if err := work.check(); err != nil {
				return err
			}

			start := offsets[i].vecOff
			end := start + int64(vecBytes)
			j := i + 1
			for j < len(offsets) {
				nextEnd := offsets[j].vecOff + int64(vecBytes)
				if nextEnd-start > int64(maxBatchBytes) || apart && offsets[j].ordinal != offsets[j-1].ordinal+1 {
					break
				}
				end = nextEnd
				j++
			}
			batchLen := int(end - start)
			n, err := v.file.ReadAt(batch[:batchLen], start)
			if err != nil && err != io.EOF {
				// A row that cannot be read is an error, not a missing candidate;
				// rows past the end of the file (io.EOF) stay absent as before.
				return err
			}
			limit := n
			for k := i; k < j; k++ {
				if work.boundary() {
					if err := work.check(); err != nil {
						return err
					}
				}
				localOff := int(offsets[k].vecOff - start)
				if localOff < 0 || localOff+vecBytes > limit {
					if err := v.rows.absent(offsets[k].ordinal); err != nil {
						return v.rowErr.note(err)
					}
					if missing != nil {
						missing(offsets[k])
					}
					continue
				}
				if err := v.rows.decode(row, batch[localOff:localOff+vecBytes], offsets[k].ordinal); err != nil {
					return v.rowErr.note(err)
				}
				visit(offsets[k], row[:dims])
			}
			i = j
		}
	}
	return work.check()
}

// sweepRows calls visit with every row of the file that is in use, from front to
// back, without looking up any key: with the row itself, or with its code. The row is
// nil when it is past the end of the file. visit returns whether the search may need
// the row for the score; it needs most rows at most. The read lock is held for a
// block of rows at a time, so appends go on, and rows appended meanwhile are visited
// too. A row that was visited may be replaced or removed before the end. The layout
// returned is that of the ordinals.
//
// The rows themselves are read when they are in memory, and in blocks where many of
// them are needed anyway. Otherwise the codes are, as far as there are any.
func (v *VectorFileStore) sweepRows(ctx context.Context, most int, visit func(entry vfsCandidateOffset, row []float32, code rowCode) (needed bool)) (layout uint64, coded bool, err error) {
	work := newSearchBatch(ctx)
	scratch := v.getScoreScratch(exactBlock, 0)
	defer v.putScoreScratch(scratch)
	next, needed := int64(0), 0
	inMemory, dense := true, false
	block := func() (ended bool, err error) {
		if err := v.lockQueryRead(); err != nil {
			return false, err
		}
		defer v.mu.RUnlock()
		if err := v.checkpointHealthLocked(); err != nil {
			return false, err
		}
		if next == 0 {
			layout = v.layout
			inMemory = v.codes == nil || v.rowsInMemoryLocked()
		} else if layout != v.layout {
			return false, errVectorsMoved
		}
		offsets, neededBefore := scratch.offsets[:0], needed
		count := func(is bool) {
			if is {
				needed++
			}
		}
		rows := int64(len(v.rowKeys))
		first, end := next, min(rows, next+exactBlock)
		for ; next < end; next++ {
			if v.rowDead[next] {
				continue
			}
			entry := vfsCandidateOffset{ordinal: next}
			if !inMemory && !dense {
				if code := v.codes.at(scratch.codeRow(v.codes.view.rows), next); code != nil {
					entry.length, coded = v.rowLengths.at(next), true
					count(visit(entry, nil, code))
					continue
				}
			}
			offsets = append(offsets, entry)
		}
		err = v.readRowsLocked(&work, scratch, v.dimensions, offsets, false,
			func(entry vfsCandidateOffset, row []float32) { count(visit(entry, row, nil)) },
			func(entry vfsCandidateOffset) { count(visit(entry, nil, nil)) })
		dense = needed < most && int64(needed-neededBefore)*4 > end-first
		return next == rows, err
	}
	for {
		if err := exactStep(ctx, "pass"); err != nil {
			return layout, coded, err
		}
		if ended, err := block(); ended || err != nil {
			if err == nil {
				v.wantRowCodes()
			}
			return layout, coded, err
		}
	}
}

// bestRows returns the k best rows whose dot product with the normalized query is at
// least minimum, and how many rows there are of them.
//
// Over codes a product is known only within limits. The k-th highest lower limit is a
// product that k rows reach: only rows whose upper limit reaches it can be among the
// best and are read, and those whose limits lie on both sides of minimum.
func (v *VectorFileStore) bestRows(ctx context.Context, query []float32, k int, minimum float64) (best []Candidate, population int, err error) {
	type found struct {
		ordinal   uint32
		low, high float64
	}
	if len(query) != v.dimensions {
		return nil, 0, nil
	}
	var rows []found
	var coded *codedQuery
	layout, _, err := v.sweepRows(ctx, k, func(entry vfsCandidateOffset, row []float32, code rowCode) bool {
		seen := found{ordinal: uint32(entry.ordinal)}
		switch {
		case row != nil:
			seen.low = vector.DotProduct(query, row)
			seen.high = seen.low
		case code != nil:
			if coded == nil {
				coded = newCodedQuery(query)
			}
			seen.low, seen.high = coded.product(code, func(highest float64) bool { return !(highest < minimum) })
		default:
			return false
		}
		if seen.high < minimum {
			return false
		}
		rows = append(rows, seen)
		return true
	})
	if err != nil {
		return nil, 0, err
	}
	cut := math.Inf(-1)
	if k < len(rows) {
		lows := make([]float64, len(rows))
		for i, row := range rows {
			lows[i] = row.low
		}
		slices.Sort(lows)
		cut = lows[len(lows)-max(k, 1)]
	}
	var unread []uint32
	var places []int
	for i, row := range rows {
		if row.low != row.high && (row.high >= cut || row.low < minimum) {
			unread, places = append(unread, row.ordinal), append(places, i)
		}
	}
	err = v.visitPlaces(ctx, layout, unread, func(float32) bool { return true }, true, func(i int, row []float32, _ float32) {
		product := vector.DotProduct(query, row)
		rows[places[i]].low, rows[places[i]].high = product, product
	})
	if err != nil {
		return nil, 0, err
	}
	err = v.withLayout(layout, func() {
		rows = slices.DeleteFunc(rows, func(row found) bool { return v.rowDead[row.ordinal] || row.high < minimum })
		population = len(rows)
		slices.SortFunc(rows, func(a, b found) int {
			return cmp.Or(cmp.Compare(b.low, a.low), cmp.Compare(a.ordinal, b.ordinal))
		})
		for _, row := range rows[:min(k, len(rows))] {
			best = append(best, Candidate{ID: v.rowKeys[row.ordinal].entryKeyString(), Score: row.low})
		}
	})
	return best, population, err
}

// withLayout calls read under the read lock when the rows still have the ordinals
// of layout.
func (v *VectorFileStore) withLayout(layout uint64, read func()) error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if err := v.checkpointHealthLocked(); err != nil {
		return err
	}
	if v.layout != layout {
		return errVectorsMoved
	}
	read()
	return nil
}

// visitPlaces calls visit with the position in ordinals, the row and the length of
// each vector that is asked for by its length. A row past the end of the file, or
// replaced or removed by now, is not visited. apart is that of readRowsLocked.
func (v *VectorFileStore) visitPlaces(ctx context.Context, layout uint64, ordinals []uint32, wanted func(length float32) bool, apart bool, visit func(i int, row []float32, length float32)) error {
	work := newSearchBatch(ctx)
	if err := v.lockQueryRead(); err != nil {
		return err
	}
	defer v.mu.RUnlock()
	if err := v.checkpointHealthLocked(); err != nil {
		return err
	}
	if v.layout != layout {
		return errVectorsMoved
	}
	scratch := v.getScoreScratch(len(ordinals), 0)
	defer v.putScoreScratch(scratch)
	offsets := scratch.offsets[:0]
	for i, ordinal := range ordinals {
		if wanted(v.rowLengths.at(int64(ordinal))) && !v.rowDead[ordinal] {
			offsets = append(offsets, vfsCandidateOffset{index: i, ordinal: int64(ordinal)})
		}
	}
	return v.readRowsLocked(&work, scratch, v.dimensions, offsets, apart, func(entry vfsCandidateOffset, row []float32) { visit(entry.index, row, entry.length) }, nil)
}

// setRowLocked records the vector that a new row holds.
func (v *VectorFileStore) setRowLocked(ordinal int64, id string, length float32) {
	if missing := int(ordinal) + 1 - len(v.rowKeys); missing > 0 {
		v.rowKeys = append(v.rowKeys, make([]vectorEntryID, missing)...)
		for range missing {
			v.rowDead = append(v.rowDead, true)
		}
	}
	v.rowKeys[ordinal], v.rowDead[ordinal] = vectorEntryIdentity(id), false
	v.rowLengths.set(ordinal, length)
}

func (v *VectorFileStore) getScoreScratch(offsetCap, batchCap int) *vfsScoreScratch {
	if v.scoreScratchPool.New == nil {
		v.scoreScratchPool = sync.Pool{
			New: func() any { return &vfsScoreScratch{} },
		}
	}
	s, _ := v.scoreScratchPool.Get().(*vfsScoreScratch)
	if s == nil {
		s = &vfsScoreScratch{}
	}
	if cap(s.offsets) < offsetCap {
		s.offsets = make([]vfsCandidateOffset, 0, offsetCap)
	} else {
		s.offsets = s.offsets[:0]
	}
	if cap(s.batch) < batchCap {
		s.batch = make([]byte, batchCap)
	} else {
		s.batch = s.batch[:batchCap]
	}
	return s
}

func (v *VectorFileStore) putScoreScratch(s *vfsScoreScratch) {
	if s == nil || v.scoreScratchPool.New == nil {
		return
	}
	// Scoring and mapped compaction write through local slice headers.
	// The pool owns the full allocation, including their hidden tails.
	clear(s.offsets[:cap(s.offsets)])
	s.offsets = s.offsets[:0]
	v.scoreScratchPool.Put(s)
}

// Count returns the number of vectors in the store.
func (v *VectorFileStore) Count() int {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return len(v.idToOrdinal)
}

// lengthUnknown reports whether id has a row without a known length.
func (v *VectorFileStore) lengthUnknown(id string) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	ordinal, ok := v.idToOrdinal[id]
	return ok && v.rowLengths.at(ordinal) == 0
}

// IDs returns the IDs of the vectors in the store, without reading them.
func (v *VectorFileStore) IDs() []string {
	v.mu.RLock()
	defer v.mu.RUnlock()
	ids := make([]string, 0, len(v.idToOrdinal))
	for id := range v.idToOrdinal {
		ids = append(ids, id)
	}
	return ids
}

// GetDimensions returns the vector dimension.
func (v *VectorFileStore) GetDimensions() int {
	return v.dimensions
}

// IterateChunked reads the vector file in chunks and calls fn(ids, vecs) for each chunk.
// Used to build HNSW without loading all vectors into memory. fn may be called with
// fewer than chunkSize vectors on the last chunk. Callbacks run without mu:
// HNSW construction looks vectors up through Service and this store. An owned
// read handle and copied ordinals keep this snapshot valid across close or
// compaction, which replaces the store's handle and file.
func (v *VectorFileStore) IterateChunked(chunkSize int, fn func(ids []string, vecs [][]float32) error) error {
	return v.iterateChunked(chunkSize, nil, fn)
}

// iterateChunked is a vectorIteration.
func (v *VectorFileStore) iterateChunked(chunkSize int, want vectorSelection, fn func(ids []string, vecs [][]float32) error) error {
	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		return errVecFileClosed
	}
	if v.file == nil {
		v.mu.RUnlock()
		return errVecFileClosed
	}
	if _, err := v.file.Stat(); err != nil {
		v.mu.RUnlock()
		return err
	}
	file, err := security.OpenRootedFile(v.vecPath, os.O_RDONLY, 0)
	if err != nil {
		v.mu.RUnlock()
		return err
	}
	defer file.Close()
	nextOrdinal, rows := v.nextOrdinal, v.rows

	if _, ok := util.SafeIntProduct(v.dimensions, 4); !ok {
		v.mu.RUnlock()
		return fmt.Errorf("vector dimensions overflow iteration buffer size: %d", v.dimensions)
	}
	entries := ordinalsOf(v.idToOrdinal)
	v.mu.RUnlock()
	buf := make([]byte, rows.stride())
	return visitOrdinals(entries, chunkSize, want, func(entry vectorOrdinal) ([]float32, error) {
		if entry.ordinal < 0 || entry.ordinal >= nextOrdinal {
			return nil, fmt.Errorf("vector ordinal %d for %q is outside %d slots", entry.ordinal, entry.id, nextOrdinal)
		}
		if _, err := file.ReadAt(buf, rows.offset(entry.ordinal)); err != nil {
			return nil, err
		}
		vec := make([]float32, v.dimensions)
		if err := rows.decode(vec, buf, entry.ordinal); err != nil {
			return nil, v.rowErr.note(err)
		}
		return vec, nil
	}, fn)
}

// Save commits the ID-to-ordinal map and its associations as one recoverable
// tuple after syncing vector payloads. Appends leave the committed payload
// prefix untouched, so this publication writes metadata only; compaction and
// relocation stage a complete replacement payload and use the same decision.
func (v *VectorFileStore) Save() error {
	capture, err := v.captureCheckpoint()
	if err != nil {
		return err
	}
	return capture.publish()
}

// vectorCheckpointCapture is the tuple a save publishes, as it was when captured.
// It owns checkpointMu until publish returns.
type vectorCheckpointCapture struct {
	store *VectorFileStore
	meta  VectorFileStoreMeta
	file  *security.RootedFile
	base  string
}

// captureCheckpoint describes the tuple as it is now. The slots it names are
// complete and never written again, so appends and removals go on while publish
// syncs, digests and writes: only what replaces or closes the file waits.
func (v *VectorFileStore) captureCheckpoint() (*vectorCheckpointCapture, error) {
	v.checkpointMu.Lock()
	v.mu.RLock()
	defer v.mu.RUnlock()
	if err := v.checkpointHealthLocked(); err != nil {
		v.checkpointMu.Unlock()
		return nil, err
	}
	return &vectorCheckpointCapture{store: v, meta: v.checkpointMetadataLocked(), file: v.file, base: v.vecPath[:len(v.vecPath)-len(".vec")]}, nil
}

// publish makes the captured tuple the committed one.
func (c *vectorCheckpointCapture) publish() error {
	v, meta := c.store, &c.meta
	defer v.checkpointMu.Unlock()
	if err := c.file.Sync(); err != nil {
		return err
	}
	var err error
	meta.PayloadDigest, err = vectorPayloadDigest(c.file.File, vectorFileBytes(meta.DataSlots, meta.Dimensions, v.metadataCipher))
	if err != nil {
		return err
	}
	err = publishVectorCheckpoint(c.base, meta, false, v.metadataCipher)
	v.mu.Lock()
	defer v.mu.Unlock()
	if err != nil {
		v.publicationErr = err
		return err
	}
	v.checkpointLoaded = true
	v.checkpointDigest = meta.MetadataDigest
	return nil
}

// checkpointMetadataLocked captures one tuple description. The caller owns mu.
// Service sets its query metadata and captures in one turn of indexMu
// (saveVectorStore), so an ordinal map is never paired with associations from
// another turn.
func (v *VectorFileStore) checkpointMetadataLocked() VectorFileStoreMeta {
	ordinals := make(map[string]int64, len(v.idToOrdinal))
	for id, ordinal := range v.idToOrdinal {
		ordinals[id] = ordinal
	}
	return VectorFileStoreMeta{
		Version: vecFileVersion, Dimensions: v.dimensions, DataSlots: v.nextOrdinal,
		IDToOrdinal: ordinals, BuildIndexedCount: v.buildIndexedCount,
		NodeLabels: cloneStringSlices(v.nodeLabels), NodeTypes: cloneStringMap(v.nodeTypes),
		NodeNamedVectors:      cloneNestedStringMaps(v.nodeNamedVectors),
		NodePropertyVectors:   cloneNestedStringMaps(v.nodePropertyVectors),
		NodeChunkVectors:      cloneStringSlices(v.nodeChunkVectors),
		NodeMetadataPersisted: v.nodeMetadataPersisted, NodeTypesPersisted: v.nodeTypesPersisted,
		Generation: v.generation, rowLengths: v.rowLengths.upTo(v.nextOrdinal),
	}
}

// Load is the sole vector tuple installer. It verifies metadata and the
// committed payload prefix before truncating any uncommitted append tail; an
// append tail is uncommitted because the .meta slot count is the commit point.
func (v *VectorFileStore) Load() error {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.appendMu.Lock()
	defer v.appendMu.Unlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.checkpointHealthLocked(); err != nil {
		return err
	}
	meta, err := decodeVectorCheckpoint(v.metaPath, v.metadataCipher)
	if err != nil {
		if os.IsNotExist(err) && v.nextOrdinal == 0 {
			return nil // A new, header-only store has no committed population.
		}
		if os.IsNotExist(err) {
			return rejectVectorCheckpoint(err)
		}
		return err
	}
	if meta.Dimensions != v.dimensions {
		return rejectVectorCheckpoint(fmt.Errorf("meta dimensions %d do not match vector store dimensions %d", meta.Dimensions, v.dimensions))
	}
	if meta.DataSlots > v.nextOrdinal {
		return rejectVectorCheckpoint(fmt.Errorf("vector checkpoint slots %d exceed payload slots %d", meta.DataSlots, v.nextOrdinal))
	}
	digest, err := vectorPayloadDigest(v.file.File, vectorFileBytes(meta.DataSlots, meta.Dimensions, v.metadataCipher))
	if err != nil {
		return err
	}
	if digest != meta.PayloadDigest {
		return rejectVectorCheckpoint(errors.New("vector payload integrity mismatch"))
	}
	if meta.DataSlots < v.nextOrdinal {
		// Uncommitted append tail: retire it through the same replacement
		// protocol instead of truncating the shared payload in place.
		base := v.vecPath[:len(v.vecPath)-len(".vec")]
		if err := v.stageCheckpointPrefixLocked(base, meta); err != nil {
			return err
		}
		return v.replaceCheckpointLocked(base, meta)
	}
	v.installCheckpointLocked(meta)
	return nil
}

// SetNodeQueryMetadata stores node-to-vector associations in the sidecar.
func (v *VectorFileStore) SetNodeQueryMetadata(labels map[string][]string, named, properties map[string]map[string]string, chunks map[string][]string) {
	v.setNodeQueryMetadata(labels, nil, named, properties, chunks, false)
}

// SetNodeQueryMetadataWithTypes also persists the legacy string type-property
// projection used by metadata-only search candidate filtering.
func (v *VectorFileStore) SetNodeQueryMetadataWithTypes(labels map[string][]string, types map[string]string, named, properties map[string]map[string]string, chunks map[string][]string) {
	v.setNodeQueryMetadata(labels, types, named, properties, chunks, true)
}

func (v *VectorFileStore) setNodeQueryMetadata(labels map[string][]string, types map[string]string, named, properties map[string]map[string]string, chunks map[string][]string, typesPersisted bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	// Empty and nil containers have the same query meaning, including after
	// an optional field's wire omission. They cannot create a new source
	// generation on every unchanged checkpoint. Keys and ordered label/chunk
	// values remain significant; the persisted-presence flags remain separate.
	if !maps.EqualFunc(v.nodeLabels, labels, slices.Equal[[]string]) || !maps.Equal(v.nodeTypes, types) ||
		!maps.EqualFunc(v.nodeNamedVectors, named, maps.Equal[map[string]string, map[string]string]) ||
		!maps.EqualFunc(v.nodePropertyVectors, properties, maps.Equal[map[string]string, map[string]string]) ||
		!maps.EqualFunc(v.nodeChunkVectors, chunks, slices.Equal[[]string]) || !v.nodeMetadataPersisted || v.nodeTypesPersisted != typesPersisted {
		v.generation.advance()
	}
	v.nodeLabels = cloneStringSlices(labels)
	v.nodeTypes = cloneStringMap(types)
	v.nodeNamedVectors = cloneNestedStringMaps(named)
	v.nodePropertyVectors = cloneNestedStringMaps(properties)
	v.nodeChunkVectors = cloneStringSlices(chunks)
	v.nodeMetadataPersisted = true
	v.nodeTypesPersisted = typesPersisted
}

// NodeQueryMetadata returns durable node-to-vector associations, if available.
func (v *VectorFileStore) NodeQueryMetadata() (map[string][]string, map[string]map[string]string, map[string]map[string]string, map[string][]string, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return cloneStringSlices(v.nodeLabels), cloneNestedStringMaps(v.nodeNamedVectors), cloneNestedStringMaps(v.nodePropertyVectors), cloneStringSlices(v.nodeChunkVectors), v.nodeMetadataPersisted
}

// NodeQueryMetadataWithTypes returns query metadata only when the sidecar has
// the complete type-property projection required for storage-free filtering.
// The caller owns the maps and writes to them, so none is nil.
func (v *VectorFileStore) NodeQueryMetadataWithTypes() (map[string][]string, map[string]string, map[string]map[string]string, map[string]map[string]string, map[string][]string, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	types := make(map[string]string, len(v.nodeTypes))
	maps.Copy(types, v.nodeTypes)
	return cloneStringSlices(v.nodeLabels), types, cloneNestedStringMaps(v.nodeNamedVectors), cloneNestedStringMaps(v.nodePropertyVectors), cloneStringSlices(v.nodeChunkVectors), v.hasNodeMetadataLocked()
}

func cloneStringSlices(source map[string][]string) map[string][]string {
	copy := make(map[string][]string, len(source))
	for key, values := range source {
		copy[key] = append([]string(nil), values...)
	}
	return copy
}

func cloneNestedStringMaps(source map[string]map[string]string) map[string]map[string]string {
	copy := make(map[string]map[string]string, len(source))
	for key, values := range source {
		valueCopy := make(map[string]string, len(values))
		for valueKey, value := range values {
			valueCopy[valueKey] = value
		}
		copy[key] = valueCopy
	}
	return copy
}

// SetBuildIndexedCount sets the last checkpoint count from BuildIndexes (for resume).
// Call before Save() when persisting after a checkpoint so the next run can skip already-indexed nodes.
func (v *VectorFileStore) SetBuildIndexedCount(n int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.buildIndexedCount = n
}

// GetBuildIndexedCount returns the last persisted checkpoint count (0 if none).
// Used at start of BuildIndexes to skip the first N nodes when resuming.
func (v *VectorFileStore) GetBuildIndexedCount() int64 {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.buildIndexedCount
}

// Sync flushes the .vec file to disk so progress is visible and durable.
func (v *VectorFileStore) Sync() error {
	v.mu.RLock()
	if err := v.publicationErr; err != nil {
		v.mu.RUnlock()
		return err
	}
	closed := v.closed
	file := v.file
	syncFn := v.syncFile
	v.mu.RUnlock()
	if closed || file == nil {
		return nil
	}
	if syncFn == nil {
		return file.Sync()
	}
	return syncFn(file.File)
}

// CompactIfNeeded rewrites .vec with only live slots when stale entries accumulate.
// The rewrite is atomic: write temp file, fsync, rename.
// Returns true when compaction actually ran.
func (v *VectorFileStore) CompactIfNeeded() (bool, error) {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.appendMu.Lock()
	defer v.appendMu.Unlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.publicationErr; err != nil {
		return false, err
	}
	if v.closed || v.file == nil {
		return false, nil
	}
	minObsolete := int64(envutil.GetInt("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", 50000))
	minSizeMB := int64(envutil.GetInt("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", 256))
	deadRatioThreshold := envFloat("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", 0.30)
	if minObsolete < 1 {
		minObsolete = 1
	}
	if minSizeMB < 0 {
		minSizeMB = 0
	}
	if deadRatioThreshold < 0 {
		deadRatioThreshold = 0
	}

	live := int64(len(v.idToOrdinal))
	if live == 0 {
		// If everything was deleted, shrink back to a header-only file.
		if v.obsoleteCount == 0 {
			return false, nil
		}
		if err := v.rewriteVecLocked(nil); err != nil {
			return false, err
		}
		v.obsoleteCount = 0
		v.buildIndexedCount = 0
		return true, nil
	}
	if v.obsoleteCount < minObsolete {
		return false, nil
	}
	stat, err := v.file.Stat()
	if err != nil {
		return false, err
	}
	if stat.Size() < minSizeMB*1024*1024 {
		return false, nil
	}
	deadRatio := float64(v.obsoleteCount) / float64(live+v.obsoleteCount)
	if deadRatio < deadRatioThreshold {
		return false, nil
	}

	ids := make([]string, 0, len(v.idToOrdinal))
	for id := range v.idToOrdinal {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	if err := v.rewriteVecLocked(ids); err != nil {
		return false, err
	}
	v.obsoleteCount = 0
	v.buildIndexedCount = int64(len(v.idToOrdinal))
	return true, nil
}

func (v *VectorFileStore) rewriteVecLocked(ids []string) error {
	tmpPath := v.vecPath + ".next"
	tmp, err := security.CreateRootedFile(tmpPath, 0o644)
	if err != nil {
		return err
	}
	publicationStarted := false
	defer func() {
		_ = tmp.Close()
		if !publicationStarted {
			_ = security.RemoveRootedPath(tmpPath)
		}
	}()

	header, err := newVectorFileHeader(v.dimensions, v.metadataCipher)
	if err != nil {
		return err
	}
	rows, err := vectorRowsFor(header, v.dimensions, v.metadataCipher)
	if err != nil {
		return err
	}
	if _, err := tmp.Write(header); err != nil {
		return err
	}

	newOrdinals := make(map[string]int64, len(ids))
	var newLengths vectorRowLengths
	for _, id := range ids {
		oldOrdinal, ok := v.idToOrdinal[id]
		if !ok {
			continue
		}
		vec, err := v.readVectorAtLocked(oldOrdinal)
		if err != nil {
			return fmt.Errorf("compact read id %q at ordinal %d: %w", id, oldOrdinal, err)
		}
		if err := rows.append(tmp.File, vec, int64(len(newOrdinals))); err != nil {
			return err
		}
		newLengths.set(int64(len(newOrdinals)), v.rowLengths.at(oldOrdinal))
		newOrdinals[id] = int64(len(newOrdinals))
	}

	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	meta := v.checkpointMetadataLocked()
	meta.IDToOrdinal, meta.DataSlots, meta.rowLengths = newOrdinals, int64(len(newOrdinals)), newLengths
	meta.BuildIndexedCount = int64(len(newOrdinals))
	publicationStarted = true
	if err := v.replaceCheckpointLocked(v.vecPath[:len(v.vecPath)-len(".vec")], meta); err != nil {
		return err
	}
	return nil
}

func (v *VectorFileStore) readVectorAtLocked(ordinal int64) ([]float32, error) {
	if v.file == nil {
		return nil, errVecFileClosed
	}
	if ordinal < 0 || ordinal >= v.nextOrdinal {
		return nil, fmt.Errorf("vector ordinal %d is outside %d slots", ordinal, v.nextOrdinal)
	}
	vec, err := v.rows.read(v.file, ordinal)
	return vec, v.rowErr.note(err)
}

// Close closes the underlying file. The store must not be used after Close.
func (v *VectorFileStore) Close() error {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.appendMu.Lock()
	defer v.appendMu.Unlock()
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	mappingErr := errors.Join(v.releaseQueryReadMapLocked(), v.dropRowCodesLocked())
	if v.file != nil {
		err := v.file.Close()
		v.file = nil
		return errors.Join(mappingErr, err)
	}
	return mappingErr
}
