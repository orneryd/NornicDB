package storage

import (
	"context"
	"runtime"
	"sync"
)

const (
	// storeReadingReaders is how many goroutines read at most for all stores that are
	// being opened, or as many as Go may run at once, if that is less. A store that is
	// opened while they are all busy begins with one more, until one of them has ended
	// its part.
	storeReadingReaders = 8
	// storeReadingBytes is how much they may have read and not yet handed over, all
	// together. With what each one is just working on they stay below 64 MiB.
	storeReadingBytes = 48 << 20
	// storeReadingChunk is about how much a reader collects before it hands it over.
	storeReadingChunk = 512 << 10
	// storeReadingLargeBody is the size from which a record counts while it is decoded.
	storeReadingLargeBody = 256 << 10
)

// storeReaders are the readers of all stores of the process that are being opened. They are
// set up when the first store is opened, not while the package is initialized.
var storeReaders = sync.OnceValue(func() *storeReaderPool {
	return newStoreReaderPool(storeReadingReaders, storeReadingBytes)
})

// storeReaderPool shares readers and memory out among the stores that are read at the
// same time. A store never waits for a reader: the goroutine that wants the store read
// reads itself, and takes helpers when there are some.
type storeReaderPool struct {
	mu      sync.Mutex
	changed *sync.Cond // of anything below, and of every orderedReading of the pool

	most    int   // readers, those that read for themselves among them
	limit   int64 // bytes
	stores  int
	readers int
	bytes   int64
	peak    int64 // the highest value of bytes
}

func newStoreReaderPool(readers int, limit int64) *storeReaderPool {
	p := &storeReaderPool{most: readers, limit: limit}
	p.changed = sync.NewCond(&p.mu)
	return p
}

func (p *storeReaderPool) mostReaders() int { return max(1, min(p.most, runtime.GOMAXPROCS(0))) }

// shareLocked is how many readers one of the stores may have.
func (p *storeReaderPool) shareLocked() int {
	return max(1, (p.mostReaders()+p.stores-1)/max(1, p.stores))
}

// orderedReading reads parts of a store with several readers, and hands what they read
// to one function in the order of the parts, as one reader would.
type orderedReading[T any] struct {
	pool  *storeReaderPool
	read  func(ctx context.Context, part int, out *partOutput[T]) error
	apply func(part int, chunk T) error
	parts []orderedPart[T]

	// Guarded by pool.mu.
	next     int // the first part that nobody has begun
	turn     int // the part whose results are being handed over
	end      int // no part from here on is begun: an earlier one failed
	helpers  int
	panicked any
}

type orderedPart[T any] struct {
	done  bool
	err   error
	queue []orderedChunk[T]
}

type orderedChunk[T any] struct {
	value T
	bytes int64
}

// readInOrder has read called for each of the parts, for several of them at the same
// time, and apply, by the caller's goroutine alone, for what they hand over: first
// everything of part 0, then of part 1, and so on. The error it returns is that of the
// first part that failed, whatever the others did meanwhile. It returns when no reader
// is left, also when ctx has ended.
func readInOrder[T any](ctx context.Context, pool *storeReaderPool, parts int, read func(ctx context.Context, part int, out *partOutput[T]) error, apply func(part int, chunk T) error) error {
	work, stop := context.WithCancel(ctx)
	r := &orderedReading[T]{pool: pool, read: read, apply: apply, parts: make([]orderedPart[T], parts), end: parts}
	unwatch := context.AfterFunc(work, func() {
		pool.mu.Lock()
		pool.changed.Broadcast()
		pool.mu.Unlock()
	})
	var running sync.WaitGroup
	pool.mu.Lock()
	pool.stores++
	pool.readers++
	pool.mu.Unlock()
	defer func() {
		stop()
		running.Wait()
		unwatch()
		pool.mu.Lock()
		for i := range r.parts {
			for _, chunk := range r.parts[i].queue {
				pool.bytes -= chunk.bytes
			}
		}
		pool.stores--
		pool.readers--
		pool.changed.Broadcast()
		pool.mu.Unlock()
		if r.panicked != nil {
			panic(r.panicked) // a helper's panic is the caller's
		}
	}()
	for part := range parts {
		if err := r.finish(work, part, &running); err != nil {
			if canceled := ctx.Err(); canceled != nil {
				return canceled
			}
			return err
		}
	}
	return ctx.Err()
}

// finish hands over all of one part: it reads the part, or waits for the helper that does.
func (r *orderedReading[T]) finish(ctx context.Context, part int, running *sync.WaitGroup) error {
	pool := r.pool
	pool.mu.Lock()
	r.turn = part
	pool.changed.Broadcast()
	if part == r.next {
		r.next++
		r.recruitLocked(ctx, running)
		pool.mu.Unlock()
		out := &partOutput[T]{reading: r, ctx: ctx, part: part, direct: true}
		defer out.release()
		return r.read(ctx, part, out)
	}
	state := &r.parts[part]
	for {
		for len(state.queue) == 0 && !state.done && r.panicked == nil && ctx.Err() == nil {
			pool.changed.Wait()
		}
		if r.panicked != nil || ctx.Err() != nil {
			pool.mu.Unlock()
			return context.Canceled // the caller's own reason comes first
		}
		if len(state.queue) == 0 {
			err := state.err
			pool.mu.Unlock()
			return err
		}
		// It stays in the queue until it is in its place: so long it takes memory, and
		// its part may not go beyond the limit (takeRoom).
		chunk := state.queue[0]
		r.recruitLocked(ctx, running)
		pool.mu.Unlock()
		err := r.apply(part, chunk.value)
		pool.mu.Lock()
		state.queue[0] = orderedChunk[T]{}
		state.queue = state.queue[1:]
		pool.bytes -= chunk.bytes
		pool.changed.Broadcast()
		if err != nil {
			pool.mu.Unlock()
			return err
		}
	}
}

// recruitLocked starts as many helpers as there are parts for them and the pool has.
func (r *orderedReading[T]) recruitLocked(ctx context.Context, running *sync.WaitGroup) {
	pool := r.pool
	for r.next < r.end && r.helpers+1 < pool.shareLocked() && pool.readers < pool.mostReaders() {
		r.helpers++
		pool.readers++
		running.Go(func() { r.help(ctx) })
	}
}

// help reads parts until none is left, or until other stores want their share.
func (r *orderedReading[T]) help(ctx context.Context) {
	pool := r.pool
	pool.mu.Lock()
	defer func() {
		if value := recover(); value != nil {
			pool.mu.Lock()
			r.panicked = value
		}
		r.helpers--
		pool.readers--
		pool.changed.Broadcast()
		pool.mu.Unlock()
	}()
	for r.next < r.end && r.helpers+1 <= pool.shareLocked() && ctx.Err() == nil {
		part := r.next
		r.next++
		pool.mu.Unlock()
		err := r.readPart(ctx, part)
		pool.mu.Lock()
		r.parts[part].done, r.parts[part].err = true, err
		if err != nil {
			r.end = min(r.end, part)
		}
		pool.changed.Broadcast()
	}
}

func (r *orderedReading[T]) readPart(ctx context.Context, part int) error {
	out := &partOutput[T]{reading: r, ctx: ctx, part: part}
	defer out.release()
	return r.read(ctx, part, out)
}

// partOutput is where a reader hands over what it has read of one part.
//
// The memory of the pool is given out in the order of the parts: the part whose turn it
// is may go beyond the limit when nothing of it is waiting to be put in, since everybody
// else waits for it. All others wait until there is room. So the limit is exceeded by one
// record at most for each store, and one that is larger than all of the memory is read
// as well.
type partOutput[T any] struct {
	reading *orderedReading[T]
	ctx     context.Context
	part    int
	direct  bool  // the caller reads itself: nothing is queued
	held    int64 // of the pool's bytes, for records of the chunk that is being made
}

// hold waits for room for a large record, before it is decoded. The room is given back
// after that (release), or when the chunk with the record is handed over.
func (o *partOutput[T]) hold(bytes int64) error {
	if err := o.takeRoom(bytes); err != nil {
		return err
	}
	o.held += bytes
	return nil
}

func (o *partOutput[T]) takeRoom(bytes int64) error {
	r, pool := o.reading, o.reading.pool
	pool.mu.Lock()
	defer pool.mu.Unlock()
	for bytes > 0 && pool.bytes+bytes > pool.limit && !(r.turn == o.part && len(r.parts[o.part].queue) == 0) {
		if err := o.ctx.Err(); err != nil {
			return err
		}
		pool.changed.Wait()
	}
	if err := o.ctx.Err(); err != nil {
		return err
	}
	pool.bytes += bytes
	pool.peak = max(pool.peak, pool.bytes)
	return nil
}

// send hands a chunk over. The reader must not touch it any more.
func (o *partOutput[T]) send(value T, bytes int64) error {
	if o.direct {
		err := o.reading.apply(o.part, value)
		o.release()
		return err
	}
	state := &o.reading.parts[o.part]
	if err := o.takeRoom(bytes - o.held); err != nil {
		return err
	}
	pool := o.reading.pool
	pool.mu.Lock()
	defer pool.mu.Unlock()
	o.held = 0
	state.queue = append(state.queue, orderedChunk[T]{value: value, bytes: bytes})
	pool.changed.Broadcast()
	return nil
}

func (o *partOutput[T]) release() {
	if o.held == 0 {
		return
	}
	pool := o.reading.pool
	pool.mu.Lock()
	pool.bytes -= o.held
	o.held = 0
	pool.changed.Broadcast()
	pool.mu.Unlock()
}
