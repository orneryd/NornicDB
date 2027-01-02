package storage

// Focused regression coverage for a reader that has the sorted key list of an
// index built while writers want the same index (#1693): no writer waits for the
// build, and none can starve the reader out.

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// handoffJoinTimeout bounds every teardown join in this file. A joined
// goroutine is the only proof that teardown left no work behind, but an
// unbounded join turns one failed assertion into a deadlocked package run, so
// teardown reports the stranded goroutine and carries on instead.
const handoffJoinTimeout = 10 * time.Second

// joinedWithin reports whether done closed within handoffJoinTimeout. It never
// blocks past that bound, so teardown always reaches its remaining steps.
func joinedWithin(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	case <-time.After(handoffJoinTimeout):
		return false
	}
}

func awaitedSignal(t *testing.T, signal <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(10 * time.Second):
		t.Fatal(what)
	}
}

// observeIndexAdmission reports goroutines admitted or waiting on the index
// lock, so a test can wait for a writer to queue behind a held index lock.
func observeIndexAdmission(t *testing.T, idx *PropertyIndex) <-chan struct{} {
	t.Helper()
	queued := make(chan struct{}, 16)
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner != &idx.mu {
			return
		}
		select {
		case queued <- struct{}{}:
		default:
		}
	}))
	return queued
}

// TestPropertyIndexCacheRebuildHandsOffReadHold has a writer compete with the
// reader for the index when the reader's list is exchanged, and keep writing new
// keys without a pause until the reader is back. The reader must come back, and
// with every node that was there throughout, in order.
func TestPropertyIndexCacheRebuildHandsOffReadHold(t *testing.T) {
	const keys = 64
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	probe := &orderProbe{}
	probe.fill(t, sm, 0, keys)
	gate := probe.hold(t)
	read := make(chan orderedReadOutcome, 1)
	go func() {
		ids, err := sm.PropertyIndexTopK(t.Context(), "Item", "rank", keys, false)
		read <- orderedReadOutcome{ids, err}
	}()
	awaitedSignal(t, gate.reached.Done(), "the reader never reached the sort")

	// Both the writer and the exchange of the list queue behind this hold.
	idx.mu.RLock()
	queued := observeIndexAdmission(t, idx)
	var stop atomic.Bool
	t.Cleanup(func() { stop.Store(true) })
	written := make(chan int, 1)
	go func() {
		n := 0
		for ; !stop.Load(); n++ {
			idx.mu.Lock()
			idx.fileValueLocked(NodeID(fmt.Sprintf("test:w%d", n)), filingKey{key: probe.key(1000000 + n)})
			idx.mu.Unlock()
		}
		written <- n
	}()
	awaitedSignal(t, queued, "the writer never queued behind the index lock")
	probe.open(gate)
	awaitedSignal(t, queued, "the reader never queued to exchange its list")
	idx.mu.RUnlock()

	result := awaitedRead(t, read)
	stop.Store(true)
	require.NoError(t, result.err)
	require.Positive(t, <-written)
	require.Len(t, result.ids, keys)
	for i, id := range result.ids {
		require.Equal(t, orderProbeNode(i), id)
	}
}

// TestPropertyIndexCacheRebuildCancellationReleasesWriteHold keeps the build's
// error path: a canceled build must publish no list and leave the index lock to
// the writers. It must not wait for one of them either, which holds the lock
// here while the read is canceled.
func TestPropertyIndexCacheRebuildCancellationReleasesWriteHold(t *testing.T) {
	sm := NewSchemaManager()
	require.NoError(t, sm.AddPropertyIndex("item_rank", "Item", []string{"rank"}))
	idx, _ := sm.GetCompositeIndex("item_rank")
	probe := &orderProbe{}
	probe.fill(t, sm, 0, 1000)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	gate, read := startHeldRead(t, ctx, sm, probe)
	idx.mu.Lock()
	cancel()
	probe.open(gate)
	result := awaitedRead(t, read)
	idx.mu.Unlock()
	require.ErrorIs(t, result.err, context.Canceled)
	require.True(t, idx.keysDirty, "a canceled build must not publish a partial list")
	require.Nil(t, idx.sortedNonNilKeys)
	require.NoError(t, sm.PropertyIndexInsert("Item", "rank", "test:new", "a"))
	require.Nil(t, idx.keyBuild, "writers stop noting keys for a canceled build")
}

// The kernel holds the downgrade test can own: the write lock it takes first,
// the read hold the downgrade leaves it, and no hold once it gives that back.
const (
	kernelHoldNone = iota
	kernelHoldWrite
	kernelHoldRead
)

// TestContextRWMutexDowngradeKeepsQueuedWriterWaiting pins the kernel
// transition the cache handoff relies on: one atomic write-to-read step that
// keeps the caller's hold, keeps the queued writer queued and keeps new
// readers out until the downgraded hold is released.
func TestContextRWMutexDowngradeKeepsQueuedWriterWaiting(t *testing.T) {
	m := &contextRWMutex{}
	queued := make(chan struct{}, 16)
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner != m {
			return
		}
		select {
		case queued <- struct{}{}:
		default:
		}
	}))
	// The test is the single owner of one kernel hold and gives it back at most
	// once, from the body or from teardown, so a failed assertion cannot leave
	// the queued writer waiting on a hold nobody releases. Both run on the test
	// goroutine, so the mode needs no further synchronization.
	held := kernelHoldNone
	releaseHold := func() {
		switch held {
		case kernelHoldWrite:
			m.Unlock()
		case kernelHoldRead:
			m.RUnlock()
		}
		held = kernelHoldNone
	}
	writerAcquired, writerDone := make(chan struct{}), make(chan struct{})
	writerStarted := false
	t.Cleanup(func() {
		releaseHold()
		if writerStarted && !joinedWithin(writerDone) {
			t.Error("the queued writer did not finish after the kernel hold was released")
		}
	})
	m.Lock()
	held = kernelHoldWrite
	writerStarted = true
	go func() {
		defer close(writerDone)
		m.Lock()
		close(writerAcquired)
		m.Unlock()
	}()
	awaitedSignal(t, queued, "the writer never queued behind the write hold")
	m.downgrade()
	held = kernelHoldRead
	// Read the kernel state under its own mutex and leave that mutex before the
	// assertions: a failing assertion must not Goexit while holding the
	// internal mutex the queued writer needs to make progress.
	m.mu.Lock()
	writer, readers, waitingWriters := m.writer, m.readers, m.waitingWriters
	m.mu.Unlock()
	require.False(t, writer, "the downgraded hold must not keep the write lock")
	require.Equal(t, 1, readers, "the downgraded hold must hold exactly one reader")
	require.Equal(t, 1, waitingWriters, "the queued writer must stay queued")
	writeAcquired := m.TryLock()
	if writeAcquired {
		m.Unlock()
	}
	require.False(t, writeAcquired, "a downgraded hold must keep the write lock out")
	readAcquired := m.TryRLock()
	if readAcquired {
		m.RUnlock()
	}
	require.False(t, readAcquired, "a queued writer must keep new readers out")
	select {
	case <-writerAcquired:
		t.Fatal("a queued writer acquired the mutex during the downgraded read hold")
	default:
	}
	releaseHold()
	awaitedSignal(t, writerAcquired, "the queued writer did not acquire the mutex after the downgraded hold was released")
	awaitedSignal(t, writerDone, "the queued writer did not finish after the downgraded hold was released")
}

// BenchmarkPropertyIndexSortedRead measures the public ordered read a range or
// top-k scan takes through the sorted-key cache: one after another, and each
// after a write that moved a node to a new key.
func BenchmarkPropertyIndexSortedRead(b *testing.B) {
	const keys = 10000
	sm := NewSchemaManager()
	require.NoError(b, sm.AddPropertyIndex("bench_item_t", "Item", []string{"t"}))
	for i := 0; i < keys; i++ {
		sm.PropertyIndexInsert("Item", "t", NodeID(fmt.Sprintf("nornic:n%d", i)), int64(i))
	}
	ctx := b.Context()
	if _, err := sm.PropertyIndexTopK(ctx, "Item", "t", 5, true); err != nil {
		b.Fatal(err)
	}
	b.Run("fresh", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := sm.PropertyIndexTopK(ctx, "Item", "t", 5, true); err != nil {
				b.Fatal(err)
			}
		}
	})
	idx, _ := sm.GetCompositeIndex("bench_item_t")
	var last map[string]interface{}
	key := int64(keys)
	b.Run("after a new key", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			next := map[string]interface{}{"t": key}
			if err := idx.ReplaceNode(ctx, "nornic:moving", last, next); err != nil {
				b.Fatal(err)
			}
			last = next
			key++
			if _, err := sm.PropertyIndexTopK(ctx, "Item", "t", 5, true); err != nil {
				b.Fatal(err)
			}
		}
	})
}
