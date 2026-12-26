package search

import (
	"context"
	"errors"
	"io"
	"os"
	"sync/atomic"
	"time"
	"unsafe"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/simd"
)

// vectorRowCodes has an int8 code for each of the first rows of a vector file, a
// quarter of the row's size. While the file does not fit in memory an exact search
// passes over the codes: the bound of a code (int8ScoreSlack) shows which rows it
// has to read.
//
// A row of the vector file is never changed, so its code cannot become wrong. What
// gives the rows other numbers drops the codes (installCheckpointLocked).
//
// The codes are read as file pages, which the system can drop, and are in no saved
// file: theirs loses its name as soon as it is open, and is gone with the process.
type vectorRowCodes struct {
	file *security.RootedFile
	view *vectorFileReadLease // of the whole file, also of the part still to be written
	made atomic.Int64         // rows that have their code; written by makeRowCodes alone
}

// rowCode is one code as it is stored, sealed like a row in an encrypted store: the
// scale, the highest error (int8Residual), and an int8 for each coordinate.
type rowCode []float32

const rowCodeHead = 2

func rowCodeSize(dimensions int) int { return rowCodeHead + (dimensions+3)/4 }

func (c rowCode) numbers(dimensions int) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(&c[rowCodeHead])), 4*(len(c)-rowCodeHead))[:dimensions]
}

// encode writes the code of a normalized vector. One that does not have length 1 has
// no bound, as in the pass over the vectors themselves (exactSearch.copyBound).
func (c rowCode) encode(normalized []float32) {
	numbers := c.numbers(len(normalized))
	c[0] = encodeHNSWInt8(numbers, normalized)
	c[1] = atLeast32(int8Residual(normalized, numbers, c[0]))
	if !hasUnitLength(normalized) {
		c[1] = float32(math.Inf(1))
	}
}

// hasUnitLength reports whether a normalized copy has the direction of its vector.
func hasUnitLength(normalized []float32) bool {
	return math.Abs(float64(vector.DotProductSIMD(normalized, normalized))-1) <= 2*exactScoreSlack(len(normalized))
}

// codedQuery is a normalized query as two codes: of the query, and of what the first
// one leaves over. A row that the first cannot rule out is looked at with both.
type codedQuery struct {
	numbers [2][]byte
	scales  [2]float64
	errors  [2]float64 // what is left over after each
	slack   float64    // for the float32 rounding of a dot product
}

func newCodedQuery(query []float32) *codedQuery {
	coded, rest := &codedQuery{slack: exactScoreSlack(len(query))}, query
	for i := range coded.numbers {
		numbers := make([]byte, len(query))
		scale := encodeHNSWInt8(numbers, rest)
		left := make([]float32, len(query))
		for d := range left {
			left[d] = rest[d] - float32(int8(numbers[d]))*scale
		}
		coded.numbers[i], coded.scales[i], coded.errors[i] = numbers, float64(scale), vectorLength(left)
		rest = left
	}
	return coded
}

// look returns a dot product and how far that of the query with the row of code can be
// from it. sum is what the earlier looks at this row have added up.
func (q *codedQuery) look(at int, sum float64, code rowCode) (dot, off, summed float64) {
	sum += q.scales[at] * float64(simd.DotProductInt8(q.numbers[at], code.numbers(len(q.numbers[at]))))
	return sum * float64(code[0]), int8ScoreSlack(q.errors[at], float64(code[1])) + q.slack, sum
}

// product returns the limits of the query's dot product with the row of code. It takes
// the second look only when the highest value of the first one reaches what is wanted.
func (q *codedQuery) product(code rowCode, reaches func(highest float64) bool) (lowest, highest float64) {
	lowest, highest = math.Inf(-1), math.Inf(1)
	for at, sum, dot, off := 0, 0.0, 0.0, 0.0; at < len(q.numbers) && reaches(highest); at++ {
		dot, off, sum = q.look(at, sum, code)
		lowest, highest = dot-off, dot+off
	}
	return lowest, highest
}

// at returns the code of a row, or nil when it has none.
func (c *vectorRowCodes) at(scratch rowCode, ordinal int64) rowCode {
	if ordinal >= c.made.Load() {
		return nil
	}
	code, _, err := c.view.at(scratch, ordinal)
	if err != nil {
		return nil // the row itself is read
	}
	return code
}

func (c *vectorRowCodes) close() error {
	if c == nil {
		return nil
	}
	return errors.Join(c.view.Close(), c.file.Close())
}

// rowsInMemoryLocked reports whether the whole vector file is in memory, by one page
// of each block of rows, at most rowPagesAsked. The caller has the read lock of
// lockQueryRead. A system that cannot tell counts as if it is.
//
// The two states cannot alternate: a search over codes leaves the other rows alone, so
// a file that has begun to lose its pages is read by its codes until all pages asked
// for are back.
func (v *VectorFileStore) rowsInMemoryLocked() bool {
	if v.queryReadMap == nil || v.queryReadMap.data == nil || v.pageInMemory == nil {
		return true
	}
	data := v.queryReadMap.data
	step := max(exactBlock*v.rows.stride(), len(data)/rowPagesAsked)
	for at := step / 2; at < len(data); at += step {
		if !v.pageInMemory(data, at) {
			return false
		}
	}
	return true
}

const rowPagesAsked = 256

// rowCodeTurn lets one store at a time make its codes: that reads a whole vector file
// just when memory is short.
var rowCodeTurn = make(chan struct{}, 1)

// wantRowCodes has the codes made for the rows that have none, in the background, when
// a search over the rows has found that they do not stay in memory. Rows fewer than a
// block are left for later.
func (v *VectorFileStore) wantRowCodes() {
	v.mu.RLock()
	missing := int64(len(v.rowKeys))
	if v.codes != nil {
		missing -= v.codes.made.Load()
	}
	wanted := missing >= exactBlock && !v.closed && v.background != nil && !v.codesFailed && !v.rowsInMemoryLocked()
	v.mu.RUnlock()
	if !wanted || !v.makingCodes.CompareAndSwap(false, true) {
		return
	}
	if !v.background(func(ctx context.Context) {
		defer v.makingCodes.Store(false)
		select {
		case rowCodeTurn <- struct{}{}:
			defer func() { <-rowCodeTurn }()
			v.makeRowCodes(ctx)
		case <-ctx.Done():
		}
	}) {
		v.makingCodes.Store(false)
	}
}

// makeRowCodes makes the codes that are missing now, in portions. After each it rests
// as long as the portion took, so that searches keep half of the disk.
func (v *VectorFileStore) makeRowCodes(ctx context.Context) {
	started := time.Now()
	codes, rows, reader, err := v.openRowCodes()
	var portions codePortions
	if codes != nil && err == nil {
		defer reader.Close()
		portions = codePortions{reader: reader, rows: rows, codeRows: codes.view.rows}
	}
	for more := codes != nil; more && err == nil; {
		begun, first := time.Now(), codes.made.Load()
		var portion []byte
		if portion, err = portions.of(first); err == nil {
			more, err = v.addRowCodes(codes, first, portion)
		}
		if more && err == nil {
			select {
			case <-time.After(time.Since(begun)):
			case <-ctx.Done():
				return
			}
		}
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if codes == nil && err == nil || v.closed || v.codes != codes {
		return // closed or replaced meanwhile
	}
	logger := loggerFromSlot(v.logSlot)
	if v.codesFailed = err != nil; v.codesFailed {
		logSearchPrintfWithLogger(logger, "⚠️ Search: making codes for the vectors in %s failed: %v; exact searches read those vectors in full until the server is restarted", v.vecPath, err)
		return
	}
	made := codes.made.Load()
	logSearchPrintfWithLogger(logger, "📇 Search: %s does not fit in memory; made codes for %d of its vectors in %v, %d MiB on the disk while the server runs", v.vecPath, made, time.Since(started).Round(time.Millisecond), codes.view.rows.offset(made)>>20)
}

// codePortions makes the stored codes of one block of rows after another, in the same
// buffers: memory is short.
type codePortions struct {
	reader         io.ReaderAt
	rows, codeRows vectorRows
	stored, codes  []byte
	vec            []float32
	code           rowCode
}

// of returns the codes of the block that begins at first, until the next call. It
// reads an eighth of the block at a time.
func (p *codePortions) of(first int64) ([]byte, error) {
	const count = exactBlock / 8
	if p.stored == nil {
		p.stored, p.codes = make([]byte, count*p.rows.stride()), make([]byte, 0, exactBlock*p.codeRows.stride())
		p.vec, p.code = make([]float32, p.rows.dimensions), make(rowCode, p.codeRows.dimensions)
	}
	p.codes = p.codes[:0]
	for ordinal := first; ordinal < first+exactBlock; ordinal++ {
		at := int(ordinal-first) % count
		if at == 0 {
			if _, err := p.reader.ReadAt(p.stored, p.rows.offset(ordinal)); err != nil {
				return nil, err
			}
		}
		if err := p.rows.decode(p.vec, p.stored[at*p.rows.stride():][:p.rows.stride()], ordinal); err != nil {
			return nil, err
		}
		p.code.encode(p.vec)
		var err error
		if p.codes, err = p.codeRows.appendRow(p.codes, p.code, ordinal); err != nil {
			return nil, err
		}
	}
	return p.codes, nil
}

// openRowCodes makes room for the codes of all whole blocks of rows there are, and
// opens the vector file for reading. The codes are nil when the store is closed.
func (v *VectorFileStore) openRowCodes() (codes *vectorRowCodes, rows vectorRows, reader *security.RootedFile, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.checkpointHealthLocked() != nil {
		return nil, rows, nil, nil
	}
	if codes = v.codes; codes == nil {
		if codes, err = v.newRowCodesLocked(); err != nil {
			return nil, rows, nil, err
		}
		v.codes = codes
	}
	view := codes.view
	size := view.rows.offset(int64(len(v.rowKeys)) / exactBlock * exactBlock)
	if err = codes.file.Truncate(size); err != nil {
		return codes, rows, nil, err
	}
	data, unmap, err := v.mapFile(codes.file.File, int(size))
	if err != nil {
		return codes, rows, nil, err
	}
	codes.view = &vectorFileReadLease{dimensions: view.dimensions, rows: view.rows, data: data, unmap: unmap}
	if err = view.Close(); err != nil {
		return codes, rows, nil, err
	}
	reader, err = security.OpenRootedFile(v.vecPath, os.O_RDONLY, 0)
	return codes, v.rows, reader, err
}

func (v *VectorFileStore) newRowCodesLocked() (*vectorRowCodes, error) {
	size := rowCodeSize(v.dimensions)
	header, err := newVectorFileHeader(size, v.metadataCipher)
	if err != nil {
		return nil, err
	}
	rows, err := vectorRowsFor(header, size, v.metadataCipher)
	if err != nil {
		return nil, err
	}
	path := v.vecPath + ".codes"
	file, err := security.CreateRootedFile(path, 0o600)
	if err != nil {
		return nil, err
	}
	if err := security.RemoveRootedPath(path); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return &vectorRowCodes{file: file, view: &vectorFileReadLease{dimensions: size, rows: rows}}, nil
}

// addRowCodes stores the codes of the rows from first on, and reports whether there is
// room for more.
func (v *VectorFileStore) addRowCodes(codes *vectorRowCodes, first int64, stored []byte) (more bool, err error) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if v.codes != codes || v.closed {
		return false, errVecFileClosed
	}
	rows := codes.view.rows
	if _, err := codes.file.WriteAt(stored, rows.offset(first)); err != nil {
		return false, err
	}
	codes.made.Store(first + exactBlock)
	return rows.offset(first+2*exactBlock) <= int64(len(codes.view.data)), nil
}

// dropRowCodesLocked is called when the rows get other numbers, and at the end.
func (v *VectorFileStore) dropRowCodesLocked() error {
	codes := v.codes
	v.codes, v.codesFailed = nil, false
	return codes.close()
}
