package search

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"time"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/simd"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// The codes of a vector file are an int8 code for each row, a quarter of the row's size. A
// pass over all vectors reads the codes: the bound of a code (int8ScoreSlack) shows which rows
// it has to read. Their file (internal/rowcodes) is never mapped, so they take no more of the
// server's memory than the buffers of their readers. A row is never changed, so its code
// cannot become wrong. What gives the rows other numbers drops the codes
// (installCheckpointLocked); what moves the vector file takes them along (relocateCheckpoint).

// rowCode is one code, in the bytes in which it is stored on every machine: the scale and
// the highest error (int8Residual) as little-endian float32 values, an int8 for each
// coordinate, and zeros up to a multiple of four.
type rowCode []byte

const rowCodeHead = 8

func rowCodeSize(dimensions int) int { return rowCodeHead + (dimensions+3)/4*4 }

func (c rowCode) numbers(dimensions int) []byte { return c[rowCodeHead:][:dimensions] }

func (c rowCode) scale() float32 { return math.Float32frombits(binary.LittleEndian.Uint32(c)) }

func (c rowCode) residual() float32 { return math.Float32frombits(binary.LittleEndian.Uint32(c[4:])) }

// encode writes the code of a normalized vector. One that does not have length 1 has
// no bound, as in the pass over the vectors themselves (exactSearch.copyBound).
func (c rowCode) encode(normalized []float32) {
	numbers := c.numbers(len(normalized))
	scale := encodeHNSWInt8(numbers, normalized)
	residual := atLeast32(int8Residual(normalized, numbers, scale))
	if !hasUnitLength(normalized) {
		residual = float32(math.Inf(1))
	}
	binary.LittleEndian.PutUint32(c, math.Float32bits(scale))
	binary.LittleEndian.PutUint32(c[4:], math.Float32bits(residual))
}

// hasUnitLength reports whether a normalized copy has length 1, up to exactScoreSlack.
// The copy of a vector whose squares leave the range of float32 has another length and
// not its direction. Of numbers near length 1 none that counts leaves that range.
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
	// blind is set when the query does not have length 1, which every limit needs.
	blind bool
}

func newCodedQuery(query []float32) *codedQuery {
	coded, rest := &codedQuery{slack: exactScoreSlack(len(query)), blind: !hasUnitLength(query)}, query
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
// from it, when both are at most 1+slack long. sum is what the earlier looks at this row
// have added up.
func (q *codedQuery) look(at int, sum float64, code rowCode) (dot, off, summed float64) {
	sum += q.scales[at] * float64(simd.DotProductInt8(q.numbers[at], code.numbers(len(q.numbers[at]))))
	return sum * float64(code.scale()), (1+q.slack)*int8ScoreSlack(q.errors[at], float64(code.residual())) + q.slack, sum
}

// product returns the limits of the query's dot product with the row of code. It takes
// the second look only when the highest value of the first one reaches what is wanted.
func (q *codedQuery) product(code rowCode, reaches func(highest float64) bool) (lowest, highest float64) {
	lowest, highest = math.Inf(-1), math.Inf(1)
	if q.blind {
		return lowest, highest
	}
	for at, sum, dot, off := 0, 0.0, 0.0, 0.0; at < len(q.numbers) && reaches(highest); at++ {
		dot, off, sum = q.look(at, sum, code)
		lowest, highest = dot-off, dot+off
	}
	return lowest, highest
}

// rowCodesKind is the kind of file that has the codes of this store's vectors: its header is
// that of a vector file for rows of one code each.
func (v *VectorFileStore) rowCodesKind() rowcodes.Kind {
	size, cipher := rowCodeSize(v.dimensions), v.metadataCipher
	return rowcodes.Kind{
		BlockRows: exactBlock, BlockBytes: exactBlock * size, Overhead: cipher.RecordOverhead(),
		NewHeader: func() ([]byte, error) { return newVectorFileHeader(size/4, cipher) },
		Admit: func(header []byte) (*storage.SearchRecordCipher, error) {
			rows, err := vectorRowsFor(header, size/4, cipher)
			return rows.seal, err
		},
	}
}

// loadRowCodesLocked takes over the codes that belong to the content that was loaded, and
// logs whether it could. The caller holds mu.
func (v *VectorFileStore) loadRowCodesLocked() {
	codes, err := rowcodes.Open(v.vecPath, v.rowCodesKind(), v.committed)
	if v.useCodesLocked(codes); codes != nil {
		made, _, _ := codes.Status()
		logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "📇 Search: the codes for %d of %d vectors in %s are taken over from %s", made*exactBlock, v.nextOrdinal, v.vecPath, v.vecPath+rowcodes.Suffix)
	} else if !errors.Is(err, rowcodes.ErrNone) {
		logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "📇 Search: the codes in %s are not used: %v; they are made anew when searches compare all vectors", v.vecPath+rowcodes.Suffix, err)
	}
}

// moveRowCodesLocked is called when the vector file has moved with its rows as they were: the
// codes go to the same place, and take that of older ones there. The caller holds mu.
func (v *VectorFileStore) moveRowCodesLocked() {
	if v.codes == nil {
		_ = security.RemoveRootedPath(v.vecPath + rowcodes.Suffix)
	} else if err := v.codes.Move(v.vecPath); err != nil {
		logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "⚠️ Search: the codes could not be moved to %s: %v; they are made anew", v.vecPath+rowcodes.Suffix, err)
		_ = v.useCodesLocked(nil).Remove()
	}
}

// rowCodeStatus tells how many vectors have a code, and the rest of rowcodes.File.Status.
func (v *VectorFileStore) rowCodeStatus() (coded, bytes, damaged int64) {
	v.mu.RLock()
	codes := v.codes
	v.mu.RUnlock()
	made, bytes, damaged := codes.Status()
	return made * exactBlock, bytes, damaged
}

// rowCodeTurn lets one store at a time make its codes: that reads a whole vector file.
var rowCodeTurn = make(chan struct{}, 1)

// missingRowCodes reports whether a block of rows has no codes. The last rows, fewer than a
// block, are left for later.
func (v *VectorFileStore) missingRowCodes() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	_, missing := v.codes.Missing(int64(len(v.rowKeys)) / exactBlock)
	return missing && v.background != nil && v.checkpointHealthLocked() == nil
}

// wantRowCodes has the missing codes made in the background. A pass over the file asks for
// them, and nothing else does: only a pass reads codes (sweepRows).
func (v *VectorFileStore) wantRowCodes() {
	if !passesReadCodes || !v.missingRowCodes() || !v.maker.Begin() {
		return
	}
	turn := func(ctx context.Context) (again bool) {
		defer v.maker.End()
		select {
		case rowCodeTurn <- struct{}{}:
			defer func() { <-rowCodeTurn }()
			return v.makeRowCodes(ctx)
		case <-ctx.Done():
			return false
		}
	}
	if !v.background(func(ctx context.Context) {
		if turn(ctx) {
			v.wantRowCodes() // rows that came at the end, or a file that was compacted
		}
	}) {
		v.maker.End()
	}
}

// makeRowCodes makes the codes that are missing when it begins: rows that come meanwhile wait
// for its next turn, after the other stores. After each block it rests as long as that took,
// so that searches keep half of the disk. When it fails, for example because the disk is full,
// all codes go and give the space back. It returns whether there can be more to do.
func (v *VectorFileStore) makeRowCodes(ctx context.Context) (again bool) {
	started := time.Now()
	maker, first, err := v.beginRowCodes()
	for err == nil && maker.codes != nil {
		begun := time.Now()
		block, missing := maker.codes.Missing(maker.blocks)
		if !missing {
			if first { // a steady writer would fill the log
				coded, bytes, _ := v.rowCodeStatus()
				logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "📇 Search: made codes for %d vectors in %v, %d MiB on the disk", coded, time.Since(started).Round(time.Millisecond), bytes>>20)
			}
			break
		}
		if err = maker.make(block); err != nil {
			break
		}
		again = true
		select {
		case <-time.After(time.Since(begun)):
		case <-ctx.Done():
			return false
		}
	}
	if errors.Is(err, os.ErrClosed) || errors.Is(err, errVecFileClosed) || errors.Is(err, errVectorsMoved) {
		return true // compacted or closed
	}
	if errors.Is(err, errVectorRow) {
		return false // the vectors are damaged, not the codes
	}
	if err != nil {
		v.mu.Lock()
		defer v.mu.Unlock()
		v.loseRowCodesLocked(maker.codes, err)
		return errors.Is(err, rowcodes.ErrShared) // it begins a file of its own
	}
	return again
}

// beginRowCodes returns a maker for the codes of the store, new ones when there are none
// (first), and no codes when the store is closed. Nothing moves, replaces or closes the vector
// file meanwhile: all that takes checkpointMu.
func (v *VectorFileStore) beginRowCodes() (maker codeMaker, first bool, err error) {
	v.checkpointMu.Lock()
	defer v.checkpointMu.Unlock()
	v.mu.RLock()
	healthy, path, committed := v.checkpointHealthLocked() == nil, v.vecPath, v.committed
	maker = codeMaker{store: v, layout: v.layout, codes: v.codes, blocks: int64(len(v.rowKeys)) / exactBlock}
	v.mu.RUnlock()
	if !healthy {
		return codeMaker{}, false, nil
	}
	if maker.codes != nil {
		return maker, false, nil
	}
	if maker.codes, err = rowcodes.Create(path, v.rowCodesKind(), committed); err != nil {
		return maker, true, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.useCodesLocked(maker.codes)
	logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "📇 Search: begins codes for %d vectors in %s", maker.blocks*exactBlock, path)
	return maker, true, nil
}

// codeMaker makes one block of codes after another in the same buffers.
type codeMaker struct {
	store  *VectorFileStore
	layout uint64
	codes  *rowcodes.File
	blocks int64 // so many whole blocks of rows there were when it began
	stored []byte
	block  []byte
	vec    []float32
}

// make makes and stores the codes of a block. It reads an eighth of its rows at a time, from
// the file that the store has open: what lies at its path can be another one.
func (m *codeMaker) make(block int64) error {
	const count = exactBlock / 8
	dimensions := m.store.dimensions
	size := rowCodeSize(dimensions)
	if m.block == nil {
		m.block, m.vec = make([]byte, m.store.rowCodesKind().OpenedBytes()), make([]float32, dimensions)
	}
	for first := block * exactBlock; first < (block+1)*exactBlock; first += count {
		rows, rowErr, err := m.read(first, count)
		if err != nil {
			return err
		}
		for i := range int64(count) {
			if err := rows.decode(m.vec, m.stored[int(i)*rows.stride():][:rows.stride()], first+i); err != nil {
				return rowErr.note(err)
			}
			rowCode(m.block[int(first%exactBlock+i)*size:][:size]).encode(m.vec)
		}
	}
	return m.codes.Put(block, m.block)
}

// read reads so many rows from first on into stored, while they have these numbers. It
// returns what decodes them, and where to note damage of the file that it has read.
func (m *codeMaker) read(first int64, count int) (vectorRows, *vectorRowFailure, error) {
	v := m.store
	if err := v.lockLayout(m.layout); err != nil {
		return vectorRows{}, nil, err
	}
	defer v.mu.RUnlock()
	m.stored = slices.Grow(m.stored[:0], count*v.rows.stride())[:count*v.rows.stride()]
	_, err := v.file.ReadAt(m.stored, v.rows.offset(first))
	if err == io.EOF {
		err = fmt.Errorf("%w: one from row %d on is cut off", errVectorRow, first)
		if v.rows.seal != nil { // in the clear it is left out of the answers (vectorRows.absent)
			_ = v.rowErr.note(err)
		}
	}
	return v.rows, v.rowErr, err
}

// loseRowCodesLocked gives codes up because their file cannot be written, unless the store
// has others by now. A file that another store reads stays, and this one gets its own. The
// vectors themselves are not concerned. The caller holds mu.
func (v *VectorFileStore) loseRowCodesLocked(codes *rowcodes.File, err error) {
	if v.codes != codes || v.closed {
		return
	}
	if errors.Is(err, rowcodes.ErrShared) {
		_ = v.useCodesLocked(nil).Close()
		return
	}
	_ = v.useCodesLocked(nil).Remove()
	v.maker.GiveUp()
	logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "⚠️ Search: making codes for the vectors in %s failed: %v; searches that compare all vectors read those vectors in full until the server is restarted", v.vecPath, err)
}

// useCodesLocked gives the store these codes and returns those that it had. The caller holds mu.
func (v *VectorFileStore) useCodesLocked(codes *rowcodes.File) (old *rowcodes.File) {
	old, v.codes = v.codes, codes
	return old
}
