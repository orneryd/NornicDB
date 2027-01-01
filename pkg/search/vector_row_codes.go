package search

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/simd"
	"github.com/orneryd/nornicdb/pkg/storage"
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
	return sum * float64(code[0]), (1+q.slack)*int8ScoreSlack(q.errors[at], float64(code[1])) + q.slack, sum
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

// Two questions are asked about what of the vector file is in memory, and they have nothing
// to do with each other:
//
//   - What does this pass find missing among the rows that it reads (fileParts)? It goes over
//     the codes there. Nothing of that is kept.
//   - What of the whole file is in memory (wholeFile)? By that alone readBack decides whether
//     memory is short, whichever search asks. No rows of a search get there: a label can have
//     its few nodes in every part of the file, and all of them in memory.

// filePart is what a pass knows of a part of the vector file before it reads: whether it is
// in memory, by the page of this row, and whether the pass goes over its codes. The row is -1
// for a part of which it reads nothing.
type filePart struct {
	row         int64
	away, codes bool
}

// fileParts are the parts of the vector file as one pass finds them. rows is the size of a
// part, count that of the file, missing how many parts are away, and reads tells the rows
// that the pass reads.
type fileParts struct {
	rows, count int64
	parts       []filePart
	missing     int
	reads       func(row int64) bool
}

// partsLocked asks the system which parts of the vector file are not in memory, by the pages
// of pagesAsked rows of each. Only the rows count that a pass reads: pages of others, as
// those of replaced vectors, would not come back by it. A part is a block of rows, or
// several when there are more than mostParts. The caller has the read lock of lockQueryRead.
// A system that cannot tell counts as if all is in memory.
func (v *VectorFileStore) partsLocked(reads func(row int64) bool) fileParts {
	file := fileParts{count: int64(len(v.rowKeys)), reads: reads}
	if v.queryReadMap == nil || v.queryReadMap.data == nil || v.pageInMemory == nil {
		return file
	}
	blocks := (file.count + exactBlock - 1) / exactBlock
	file.rows = exactBlock * max(1, (blocks+mostParts-1)/mostParts)
	file.parts = make([]filePart, (file.count+file.rows-1)/file.rows)
	for part := range file.parts {
		is := &file.parts[part]
		is.row = -1
		row := int64(0)
		for ask := int64(0); ask < pagesAsked && !is.away; ask++ {
			if row = file.next(part, max(row, file.rows*ask/pagesAsked)); row < 0 {
				break
			}
			if is.row = int64(part)*file.rows + row; !v.rowInMemoryLocked(is.row) {
				is.away = true
				file.missing++
			}
			row++
		}
	}
	return file
}

// next returns the first row of a part from this one on that the pass reads, counted from
// the beginning of the part, or -1.
func (f *fileParts) next(part int, from int64) int64 {
	first := int64(part) * f.rows
	for row := from; row < min(f.rows, f.count-first); row++ {
		if f.reads(first + row) {
			return row
		}
	}
	return -1
}

// choose decides of which parts the pass goes over the codes: of those that are away, and
// while memory is short of all. It reads parts that are away all the same until these are
// rows, beginning behind row from, and returns how many rows they have, and where the next
// attempt begins.
func (f *fileParts) choose(rows, from int64, short bool) (read, next int64) {
	for part := range f.parts {
		f.parts[part].codes = f.parts[part].away || short
	}
	if rows == 0 {
		return 0, from
	}
	part := int(from / f.rows)
	for left := f.missing; left > 0 && read < rows; part++ {
		if part >= len(f.parts) {
			part = 0
		}
		is := &f.parts[part]
		if !is.away {
			continue
		}
		is.away, is.codes = false, false
		left--
		for row := f.next(part, 0); row >= 0; row = f.next(part, row+1) {
			read++
		}
	}
	return read, int64(part) * f.rows
}

// beginPassLocked is the beginning of a pass over the rows of a selection: which parts it
// goes over by their codes, and whether it reads some back, when it calls readBack.end.
func (v *VectorFileStore) beginPassLocked(reads func(row int64) bool) (file fileParts, reading bool) {
	file = v.partsLocked(reads)
	rows, from, short := v.readBack.next(file.missing > 0, file.rows, wholeFile{v})
	if file.missing > 0 {
		read, next := file.choose(rows, from, short)
		if reading = rows > 0; reading {
			v.readBack.began(read, next)
		}
	}
	return file, reading
}

func (v *VectorFileStore) rowInMemoryLocked(row int64) bool {
	at := v.rows.offset(row)
	return v.queryReadMap == nil || at >= int64(len(v.queryReadMap.data)) || v.pageInMemory(v.queryReadMap.data, int(at))
}

// A pass asks for at most 256 pages among its rows, and for the pagesSampled of the whole
// file when it judges an attempt or begins one, or may see that a shortage is over.
const mostParts, pagesAsked, pagesSampled = 128, 2, 256

// wholeFile is the vector file without any search. The caller has the read lock of
// lockQueryRead.
type wholeFile struct{ store *VectorFileStore }

// fileSample tells of some rows of the whole file whether they are in memory. of is how many
// rows are in use.
type fileSample struct {
	rows []int64
	in   []bool
	of   int64
}

// sample asks for one row in use in each of pagesSampled stretches of the file, at a place
// that looks as if by chance: equal distances could be those of a label.
func (f wholeFile) sample() fileSample {
	count := int64(len(f.store.rowDead))
	sample := fileSample{of: max(1, count-f.store.obsoleteCount)}
	stretches := min(pagesSampled, count)
	for i := range stretches {
		from, to := i*count/stretches, (i+1)*count/stretches
		start := int64(uint64(i+1) * 0x9E3779B97F4A7C15 >> 33 % uint64(to-from))
		for step := range to - from {
			if row := from + (start+step)%(to-from); !f.store.rowDead[row] {
				sample.rows = append(sample.rows, row)
				break
			}
		}
	}
	return f.again(sample)
}

// again asks for the same rows as before.
func (f wholeFile) again(before fileSample) fileSample {
	now := fileSample{rows: before.rows, of: before.of, in: make([]bool, len(before.rows))}
	for i, row := range now.rows {
		now.in[i] = f.store.rowInMemoryLocked(row)
	}
	return now
}

// against counts the rows that have come into memory since, and those that are gone.
func (s fileSample) against(before fileSample) (came, gone int) {
	for i, in := range s.in {
		if in && !before.in[i] {
			came++
		} else if !in && before.in[i] {
			gone++
		}
	}
	return came, gone
}

// readBack decides how much of the vector file that is not in memory a pass over the rows
// reads all the same, instead of the codes. A search over codes does not bring the vectors
// back, so without this a file that has lost some pages once would be read by its codes for
// ever, which is slower than the vectors themselves when there is room for them.
//
// An attempt reads as many vectors as a part has. Afterwards a sample of the whole file
// tells what came of it: it has helped when more has come into memory than is gone, three
// times as much at least, as the sample is small. Then twice as many are read, until all
// are back. If it has not, memory is short, and what came back has pushed out others: the
// next attempt is as small as the first one, and comes after twice as many passes as the
// last time, up to mostPassesBetween; those count that miss something. An attempt too
// small to show in the sample tells nothing as long as nothing is gone. Each begins behind
// the part tried last, so that one that does not come back does not stand in the way of
// the others.
//
// While memory is short (wait), a pass goes over the codes of the parts that are in memory
// too. Their vectors and the codes of the others need more room together than there is:
// each pass would push out what it reads next, and read most of it from the disk again. The
// shortage is over when the whole sample is in memory, not when some attempts have helped:
// with room for almost all of the file, all of them do but the last one.
type readBack struct {
	mu          sync.Mutex
	reading     bool       // a pass that reads some is under way
	before      fileSample // when the last attempt began
	read        int64      // how many rows it has read, until it is judged
	most        int64      // how many to read next, 0 for one part
	from        int64      // the row to begin with
	wait, pause int        // passes that miss something between two attempts while memory is short, and until the next one
}

const mostPassesBetween = 64

// next is asked at the beginning of each pass, which says whether it misses something and how
// many rows a part has. It returns how many rows the pass reads back, from which row on, and
// whether memory is short. When there are some, the pass calls began and end.
func (r *readBack) next(missing bool, part int64, file wholeFile) (rows, from int64, short bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reading || !missing && r.wait == 0 {
		return 0, 0, r.wait > 0
	}
	var now fileSample
	if r.read > 0 {
		now = file.again(r.before)
		came, gone := now.against(r.before)
		shows := r.read*int64(len(now.rows)) >= now.of
		switch {
		case came < 3*gone || came == 0 && shows:
			r.most, r.wait = 0, min(max(2*r.wait, 1), mostPassesBetween)
			r.pause = r.wait
		case shows:
			r.most = 2 * r.read
		case r.most == 0:
			r.pause = r.wait
		}
		r.read = 0
	} else if !missing || r.pause == 0 {
		now = file.sample()
	}
	if !missing {
		if r.wait > 0 && !slices.Contains(now.in, false) {
			r.most, r.wait, r.pause = 0, 0, 0
		}
		return 0, 0, r.wait > 0
	}
	if r.pause > 0 {
		r.pause--
		return 0, 0, r.wait > 0
	}
	r.reading, r.before = true, now
	return max(r.most, part), r.from, r.wait > 0
}

// began tells how many rows the pass reads back, and where the next attempt begins.
func (r *readBack) began(read, next int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.read, r.from = read, next
}

// end tells whether the pass has read these parts.
func (r *readBack) end(complete bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.reading = false; !complete {
		r.read = 0
	}
}

// forget is for a file whose rows have got other numbers.
func (r *readBack) forget() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.read, r.most, r.from, r.wait, r.pause = 0, 0, 0, 0, 0
}

// rowCodeTurn lets one store at a time make its codes: that reads a whole vector file
// just when memory is short.
var rowCodeTurn = make(chan struct{}, 1)

func (v *VectorFileStore) anyAwayLocked() bool {
	return v.partsLocked(func(row int64) bool { return !v.rowDead[row] }).missing > 0
}

// wantRowCodes has the codes made for the rows that have none, in the background, when
// a search over the rows has found that they do not stay in memory: missed says that it
// has asked already, before it began. Rows fewer than a block are left for later.
func (v *VectorFileStore) wantRowCodes(missed bool) {
	v.mu.RLock()
	missing := int64(len(v.rowKeys))
	if v.codes != nil {
		missing -= v.codes.made.Load()
	}
	wanted := missing >= exactBlock && !v.closed && v.background != nil && !v.codesFailed && (missed || v.anyAwayLocked())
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
// as long as the portion took, so that searches keep half of the disk. When it fails,
// for example because the disk is full, all codes go: they give the space back.
func (v *VectorFileStore) makeRowCodes(ctx context.Context) {
	started := time.Now()
	codes, rows, reader, err := v.openRowCodes()
	var portions codePortions
	added := false // to codes that there are already, for vectors written since
	if codes != nil && err == nil {
		defer reader.Close()
		added = codes.made.Load() > 0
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
	if err != nil {
		_ = v.dropRowCodesLocked()
		v.codesFailed = true
		logSearchPrintfWithLogger(logger, "⚠️ Search: making codes for the vectors in %s failed: %v; exact searches read those vectors in full until the server is restarted", v.vecPath, err)
		return
	}
	if added {
		return // a steady writer would fill the log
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
	v.mu.RLock()
	path, before, layout, count, healthy := v.vecPath, v.codes, v.layout, int64(len(v.rowKeys)), v.checkpointHealthLocked() == nil
	v.mu.RUnlock()
	if !healthy {
		return nil, rows, nil, nil
	}
	// All that can wait for the disk comes before the lock: a search would wait too. The
	// file only grows, so the codes that searches read meanwhile stay where they are.
	if codes = before; codes == nil {
		if codes, err = newRowCodes(path, v.dimensions, v.metadataCipher); err != nil {
			return nil, rows, nil, err
		}
	}
	var view *vectorFileReadLease
	if view, err = codes.mapRows(v.mapFile, count/exactBlock*exactBlock); err == nil {
		reader, err = security.OpenRootedFile(path, os.O_RDONLY, 0)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.checkpointHealthLocked() != nil || v.codes != before || v.layout != layout || v.vecPath != path { // closed, compacted or moved
		err = nil
		if reader != nil {
			err = reader.Close()
		}
		if view != nil {
			err = errors.Join(err, view.Close())
		}
		if before == nil {
			err = errors.Join(err, codes.close())
		}
		return nil, rows, nil, err
	}
	v.codes = codes
	if view != nil {
		old := codes.view
		codes.view = view
		err = errors.Join(err, old.Close())
	}
	if err != nil && reader != nil {
		err = errors.Join(err, reader.Close())
	}
	return codes, v.rows, reader, err
}

// mapRows makes the file as long as the codes of count rows and maps it.
func (c *vectorRowCodes) mapRows(mapFile func(*os.File, int) ([]byte, func() error, error), count int64) (*vectorFileReadLease, error) {
	size := c.view.rows.offset(count)
	if err := c.file.Truncate(size); err != nil {
		return nil, err
	}
	data, unmap, err := mapFile(c.file.File, int(size))
	if err != nil {
		return nil, err
	}
	return &vectorFileReadLease{dimensions: c.view.dimensions, rows: c.view.rows, data: data, unmap: unmap}, nil
}

// newRowCodes opens an empty file for the codes of the vector file at vecPath.
func newRowCodes(vecPath string, dimensions int, cipher *storage.SearchCheckpointCipher) (*vectorRowCodes, error) {
	size := rowCodeSize(dimensions)
	header, err := newVectorFileHeader(size, cipher)
	if err != nil {
		return nil, err
	}
	rows, err := vectorRowsFor(header, size, cipher)
	if err != nil {
		return nil, err
	}
	path := vecPath + ".codes"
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

// dropRowCodesLocked is called when the rows get other numbers, when making the codes
// has failed, and at the end.
func (v *VectorFileStore) dropRowCodesLocked() error {
	codes := v.codes
	v.codes, v.codesFailed = nil, false
	v.readBack.forget()
	return codes.close()
}
