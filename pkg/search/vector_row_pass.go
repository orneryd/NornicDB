package search

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/rowcodes"
)

// A pass goes over all rows of a vector file, a block at a time: over the rows themselves
// when they are in memory, which answers without reading anything again, and otherwise over
// their codes, where there are any (vector_file_pages.go).

const (
	// mostPassReaders and mostPassBytes bound what the passes of the process do at once: how
	// many blocks they read and compare, and the memory for it. The reader that every pass has
	// is not refused, so that searches do not wait for each other.
	mostPassReaders = 8
	mostPassBytes   = 16 << 20
)

// passStretch is how many blocks a pass goes over before it asks for helpers again, which other
// passes can have given back. Tests shorten it.
var passStretch int64 = 16

// passScratch is all that one reader of a pass holds. passForm says how large each part is,
// for the reservation (passHelpers) as for the making, and a block needs no more of any. It
// has a pool of its own: a scratch of getScoreScratch is as large as what somebody asked for
// before.
type passScratch struct {
	vfsScoreScratch
	opened []byte // the codes of a block of an encrypted store
	form   passForm
}

// passForm is how many of each a passScratch has.
type passForm struct {
	offsets int // the places of the rows of a block
	pages   int // what the system answers about these
	row     int // the numbers of one row
	batch   int // bytes of a stored block of codes, or of rows that are read together
	opened  int // bytes of an opened block of codes
}

func (v *VectorFileStore) passForm() passForm {
	codes := v.rowCodesKind()
	form := passForm{
		offsets: exactBlock,
		pages:   exactBlock*v.rows.stride()/pageSize + 2,
		row:     v.dimensions,
		batch:   max(vectorScoreReadBatchSize, v.rows.stride(), codes.StoredBytes()),
	}
	if v.rows.seal != nil {
		form.opened = codes.OpenedBytes()
	}
	return form
}

func (f passForm) bytes() int {
	return f.offsets*int(unsafe.Sizeof(vfsCandidateOffset{})) + f.pages + 4*f.row + f.batch + f.opened
}

// passScratch returns a scratch of this form. A pass over vectors in memory has no use for
// the two large parts: they are made when they are needed, in their size.
func (v *VectorFileStore) passScratch(form passForm) *passScratch {
	if scratch, ok := v.passScratches.Get().(*passScratch); ok {
		return scratch
	}
	return &passScratch{form: form, vfsScoreScratch: vfsScoreScratch{
		offsets: make([]vfsCandidateOffset, 0, form.offsets),
		pages:   make([]byte, form.pages),
		row:     make([]float32, form.row),
	}}
}

// room is for a stored and for an opened block of codes. Rows alone need less (readRowsLocked).
func (s *passScratch) room() (stored, opened []byte) {
	if cap(s.batch) < s.form.batch {
		s.batch = make([]byte, s.form.batch)
	}
	if len(s.opened) < s.form.opened {
		s.opened = make([]byte, s.form.opened)
	}
	return s.batch[:s.form.batch], s.opened
}

// passReaders is how many readers a pass has at most when each holds so many bytes: half of
// the processors, so that other work goes on. Where there are two or three processors, it
// is two all the same: one reads the next block while the other compares its own.
func passReaders(each int) int {
	processors := runtime.GOMAXPROCS(0)
	return max(1, min(mostPassReaders, max(min(2, processors), processors/2), mostPassBytes/each))
}

// passHelpers are the readers beside the first one of each pass, of all passes together, and
// what they hold.
var passHelpers struct {
	sync.Mutex
	count, bytes int
}

// takePassHelpers returns how many helpers a pass gets now for so many blocks, when there may
// be so many readers and each holds so many bytes. The pass gives them back.
func takePassHelpers(blocks int64, readers, each int) (taken int, giveBack func()) {
	passHelpers.Lock()
	defer passHelpers.Unlock()
	taken = max(0, min(int(blocks)-1, readers-1-passHelpers.count, (mostPassBytes-each-passHelpers.bytes)/each))
	passHelpers.count += taken
	passHelpers.bytes += taken * each
	return taken, func() {
		passHelpers.Lock()
		defer passHelpers.Unlock()
		passHelpers.count -= taken
		passHelpers.bytes -= taken * each
	}
}

// rowLook is asked about each row of a pass that is in use: with the row itself, or with
// its code; with neither when the row is past the end of the file. It appends what the
// search keeps to found. Several blocks are looked at at once.
type rowLook[T any] func(found []T, ordinal int64, length float32, row []float32, code rowCode) []T

// sweepRows looks at every selected row and returns what was found, and whether some of it
// comes from codes. The order of what was found means nothing (exactHit.before). The read
// lock is held for a block at a time, so appends go on, and codes can go between two blocks
// (makeRowCodes).
func sweepRows[T any](ctx context.Context, v *VectorFileStore, most int, selected *rowSelection, look rowLook[T]) (found []T, coded bool, err error) {
	blocks := (int64(len(selected.rows)) + exactBlock - 1) / exactBlock
	if err := v.checkpointHealth(); err != nil {
		return nil, false, err
	}
	if err := v.lockQueryRead(); err != nil {
		return nil, false, err
	}
	form := v.passForm()
	each := form.bytes()
	v.mu.RUnlock()
	readers := passReaders(each)
	pass := rowPass[T]{store: v, form: form, most: int64(most), rows: selected, look: look, parts: make([][]T, blocks)}
	for next := int64(0); next < blocks; next += passStretch {
		if err := exactStep(ctx, "pass"); err != nil {
			return nil, false, err
		}
		if err := pass.stretch(ctx, next, min(blocks, next+passStretch), readers, each); err != nil {
			return nil, false, err
		}
	}
	v.wantRowCodes()
	total := 0
	for _, part := range pass.parts {
		total += len(part)
	}
	found = make([]T, 0, total)
	for _, part := range pass.parts {
		found = append(found, part...)
	}
	return found, pass.coded.Load(), nil
}

// rowPass is one pass over the rows.
type rowPass[T any] struct {
	store *VectorFileStore
	form  passForm
	most  int64 // so many are needed at most
	rows  *rowSelection
	look  rowLook[T]
	parts [][]T // what was found in each block
	found atomic.Int64
	coded atomic.Bool // some of it comes from codes
	// dense is set after a block in which so many rows were found that most of the next
	// one would be read beside its codes: then it is read at once.
	dense atomic.Bool
}

// stretch goes over the blocks from first to end with as many readers as it gets.
func (p *rowPass[T]) stretch(ctx context.Context, first, end int64, readers, each int) error {
	helpers, giveBack := takePassHelpers(end-first, readers, each)
	defer giveBack()
	return p.over(ctx, first, end, helpers+1)
}

// over looks at the blocks from first to end with so many readers. It ends, also by
// a panic, when all readers have ended; the panic of one goes on in the caller.
func (p *rowPass[T]) over(ctx context.Context, first, end int64, readers int) error {
	caller := ctx
	ctx, stop := context.WithCancelCause(ctx)
	var next atomic.Int64
	var others sync.WaitGroup
	defer func() {
		stop(nil)
		others.Wait()
	}()
	next.Store(first)
	reader := func() {
		scratch := p.store.passScratch(p.form)
		defer p.store.passScratches.Put(scratch)
		work := newSearchBatch(ctx)
		for block := next.Add(1) - 1; block < end; block = next.Add(1) - 1 {
			if err := p.block(&work, block, scratch); err != nil {
				stop(err)
				return
			}
		}
	}
	var lost atomic.Pointer[any]
	for range readers - 1 {
		others.Go(func() {
			defer func() {
				if panicked := recover(); panicked != nil {
					lost.CompareAndSwap(nil, &panicked)
					stop(nil)
				}
			}()
			reader()
		})
	}
	reader()
	others.Wait()
	if panicked := lost.Load(); panicked != nil {
		panic(*panicked)
	}
	if err := caller.Err(); err != nil {
		return err
	}
	return context.Cause(ctx)
}

// block looks at one block: at its rows when they are in memory, and otherwise at its codes
// when it has any. No lock is held while these are read: the layout is asked again after it.
func (p *rowPass[T]) block(work *searchBatch, block int64, scratch *passScratch) error {
	if err := work.check(); err != nil {
		return err
	}
	v, selected, look := p.store, p.rows, p.look
	first := block * exactBlock
	rows := selected.rows[first:min(first+exactBlock, int64(len(selected.rows)))]
	if err := v.lockLayout(selected.layout); err != nil {
		return err
	}
	here := v.inMemoryLocked(&scratch.vfsScoreScratch, v.rows.offset(first), v.rows.offset(first+int64(len(rows))))
	var codes []byte
	if file := v.codes; !here && file != nil && len(rows) == exactBlock && !p.dense.Load() {
		path := v.vecPath + rowcodes.Suffix
		v.mu.RUnlock()
		stored, opened := scratch.room()
		var damage error
		codes, damage = file.Read(block, stored, opened)
		if damage != nil {
			logSearchPrintfWithLogger(loggerFromSlot(v.logSlot), "⚠️ Search: block %d of the vector codes in %s cannot be used: %v; the search reads these %d vectors themselves, and the block is made again. If this comes back, look at the disk", block, path, damage, exactBlock)
		}
		if err := v.lockLayout(selected.layout); err != nil {
			return err
		}
	}
	defer v.mu.RUnlock()
	var found []T
	defer func() {
		p.parts[block] = found
		all, few := p.found.Add(int64(len(found))), int64(len(found))*vectorBlockReadGap < int64(len(rows)*v.rows.stride())
		p.dense.Store(!few && all < p.most)
	}()
	if codes != nil {
		size := rowCodeSize(v.dimensions)
		for i, used := range rows {
			if work.boundary() {
				if err := work.check(); err != nil {
					return err
				}
			}
			if used {
				ordinal := first + int64(i)
				found = look(found, ordinal, v.rowLengths.at(ordinal), nil, rowCode(codes[i*size:][:size]))
			}
		}
		p.coded.Store(true)
		return nil
	}
	offsets := scratch.offsets[:0]
	for i, used := range rows {
		if used {
			offsets = append(offsets, vfsCandidateOffset{ordinal: first + int64(i)})
		}
	}
	return v.readRowsLocked(work, &scratch.vfsScoreScratch, v.dimensions, offsets, here, func(entry vfsCandidateOffset, row []float32) {
		found = look(found, entry.ordinal, entry.length, row, nil)
	}, func(entry vfsCandidateOffset) {
		found = look(found, entry.ordinal, entry.length, nil, nil)
	})
}
