package observability

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testlatch"
)

type watchFlushContext struct {
	context.Context
	waiting *testlatch.Latch
}

func (c *watchFlushContext) Done() <-chan struct{} {
	c.waiting.Release()
	return c.Context.Done()
}

func TestBSPForceFlushDoesNotBlockOnEnd(t *testing.T) {
	inner := &blockedSpanProcessor{entered: make(chan struct{}, 1), release: make(chan struct{})}
	p := newBSPSelfMetrics(inner, 1)
	ctx, cancel := context.WithCancel(t.Context())
	flushCtx := &watchFlushContext{Context: ctx, waiting: testlatch.New()}
	t.Cleanup(func() {
		cancel()
		close(inner.release)
		end, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		if err := p.Shutdown(end); err != nil {
			t.Error(err)
		}
	})
	p.OnEnd(nil)
	select {
	case <-inner.entered:
	case <-time.After(time.Second):
		t.Fatal("first span never reached worker")
	}
	p.OnEnd(nil)
	flushDone := make(chan error, 1)
	go func() { flushDone <- p.ForceFlush(flushCtx) }()
	select {
	case <-flushCtx.waiting.Done():
	case <-time.After(time.Second):
		t.Fatal("ForceFlush never reached its blocking select")
	}
	endDone := make(chan struct{})
	go func() { p.OnEnd(nil); close(endDone) }()
	select {
	case <-endDone:
	case <-time.After(250 * time.Millisecond):
		t.Error("OnEnd blocked behind ForceFlush despite a full queue")
	}
	cancel()
	select {
	case <-flushDone:
	case <-time.After(time.Second):
		t.Fatal("flush cancellation stuck")
	}
	select {
	case <-endDone:
	case <-time.After(time.Second):
		t.Fatal("OnEnd stuck after cancellation")
	}
}

func TestBSPWaitingFlushesWakeAfterAnotherCancels(t *testing.T) {
	inner := &blockedSpanProcessor{entered: make(chan struct{}, 1), release: make(chan struct{})}
	p := newBSPSelfMetrics(inner, 1)
	var release sync.Once
	open := func() { release.Do(func() { close(inner.release) }) }
	t.Cleanup(func() {
		open()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := p.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	p.OnEnd(nil)
	select {
	case <-inner.entered:
	case <-time.After(time.Second):
		t.Fatal("first span never reached worker")
	}
	p.OnEnd(nil)
	firstCtx, cancelFirst := context.WithCancel(t.Context())
	defer cancelFirst()
	first := &watchFlushContext{Context: firstCtx, waiting: testlatch.New()}
	second := &watchFlushContext{Context: t.Context(), waiting: testlatch.New()}
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)
	go func() { firstDone <- p.ForceFlush(first) }()
	go func() { secondDone <- p.ForceFlush(second) }()
	for _, waiting := range []*testlatch.Latch{first.waiting, second.waiting} {
		select {
		case <-waiting.Done():
		case <-time.After(time.Second):
			t.Fatal("flush did not reach its capacity wait")
		}
	}
	cancelFirst()
	select {
	case err := <-firstDone:
		if err != context.Canceled {
			t.Fatalf("canceled flush: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("first flush did not cancel")
	}
	open()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second flush: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second flush remained asleep after a dequeue")
	}
}
