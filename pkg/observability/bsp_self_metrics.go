package observability

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// bspSelfMetrics owns a bounded, observable admission queue in front of the
// SDK batch processor. The SDK's own queue does not expose its occupancy or
// drop decision; it is configured to block the single drain worker instead
// of silently dropping spans. Only this queue can drop a completed span.
type bspSelfMetrics struct {
	inner           sdktrace.SpanProcessor
	queue           chan bspQueueItem
	capacityChanged chan struct{}
	stopCh          chan struct{}
	workerDone      chan struct{}
	shutdownDone    chan struct{}
	shutdownErr     error
	mu              sync.Mutex
	stopped         bool
	queueDepth      prometheus.Gauge
	droppedSpans    prometheus.Counter
}

type bspQueueItem struct {
	span      sdktrace.ReadOnlySpan
	flushCtx  context.Context
	flushDone chan error
}

// bspMetricsRefs is populated by newRegistry before the tracer provider is
// built. A nil bundle leaves instrumentation disabled without changing the
// span processor's delivery behavior.
var bspMetricsRefs atomic.Pointer[bspMetricsBundle]

type bspMetricsBundle struct {
	queueDepth   prometheus.Gauge
	droppedSpans prometheus.Counter
}

func setBSPMetricsRefs(queueDepth prometheus.Gauge, droppedSpans prometheus.Counter) {
	bspMetricsRefs.Store(&bspMetricsBundle{
		queueDepth:   queueDepth,
		droppedSpans: droppedSpans,
	})
}

func newBSPSelfMetrics(inner sdktrace.SpanProcessor, maxSize int) *bspSelfMetrics {
	if maxSize < 0 {
		maxSize = 0
	}
	s := &bspSelfMetrics{
		inner:        inner,
		queue:        make(chan bspQueueItem, maxSize),
		stopCh:       make(chan struct{}),
		workerDone:   make(chan struct{}),
		shutdownDone: make(chan struct{}),
	}
	if b := bspMetricsRefs.Load(); b != nil {
		s.queueDepth = b.queueDepth
		s.droppedSpans = b.droppedSpans
	}
	if maxSize == 0 {
		close(s.workerDone)
	} else {
		go s.drain()
	}
	return s
}

func (s *bspSelfMetrics) drain() {
	defer close(s.workerDone)
	for item := range s.queue {
		s.mu.Lock()
		if s.capacityChanged != nil {
			close(s.capacityChanged)
			s.capacityChanged = nil
		}
		if s.queueDepth != nil {
			s.queueDepth.Set(float64(len(s.queue)))
		}
		s.mu.Unlock()
		if item.flushDone != nil {
			item.flushDone <- s.inner.ForceFlush(item.flushCtx)
			continue
		}
		s.inner.OnEnd(item.span)
	}
}

func (s *bspSelfMetrics) OnStart(parent context.Context, span sdktrace.ReadWriteSpan) {
	s.inner.OnStart(parent, span)
}

// OnEnd never waits for the exporter. It drops exactly when the observable
// admission queue is full, so the counter reflects actual loss at this owner.
func (s *bspSelfMetrics) OnEnd(span sdktrace.ReadOnlySpan) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	if cap(s.queue) > 0 {
		select {
		case s.queue <- bspQueueItem{span: span}:
			if s.queueDepth != nil {
				s.queueDepth.Set(float64(len(s.queue)))
			}
			return
		default:
		}
	}
	if s.droppedSpans != nil {
		s.droppedSpans.Inc()
	}
}

// ForceFlush inserts an ordered barrier, then asks the SDK batch processor
// to flush all spans accepted before the barrier.
func (s *bspSelfMetrics) ForceFlush(ctx context.Context) error {
	done := make(chan error, 1)
	for {
		s.mu.Lock()
		if s.stopped {
			s.mu.Unlock()
			return errors.New("span processor is shut down")
		}
		if cap(s.queue) == 0 {
			s.mu.Unlock()
			return s.inner.ForceFlush(ctx)
		}
		select {
		case s.queue <- bspQueueItem{flushCtx: ctx, flushDone: done}:
			if s.queueDepth != nil {
				s.queueDepth.Set(float64(len(s.queue)))
			}
			s.mu.Unlock()
			goto wait
		default:
		}
		if s.capacityChanged == nil {
			s.capacityChanged = make(chan struct{})
		}
		changed := s.capacityChanged
		s.mu.Unlock()
		// Keep admitting and counting real drops while the exporter is stuck.
		// Every waiting flush receives the same wake-up after a dequeue.
		select {
		case <-changed:
		case <-s.stopCh:
			return errors.New("span processor is shut down")
		case <-ctx.Done():
			return ctx.Err()
		}
	}

wait:
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown stops admission, drains accepted spans, then shuts down the SDK
// processor. A cancelled context bounds the caller's wait.
func (s *bspSelfMetrics) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if !s.stopped {
		s.stopped = true
		close(s.stopCh)
		close(s.queue)
		// The SDK must receive Shutdown even if this caller's deadline expires
		// while the drain worker is finishing an already accepted span.
		go func() {
			<-s.workerDone
			err := s.inner.Shutdown(ctx)
			s.mu.Lock()
			s.shutdownErr = err
			s.mu.Unlock()
			close(s.shutdownDone)
		}()
	}
	s.mu.Unlock()
	select {
	case <-s.shutdownDone:
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.shutdownErr
	case <-ctx.Done():
		return ctx.Err()
	}
}
