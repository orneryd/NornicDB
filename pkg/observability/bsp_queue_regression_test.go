package observability

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

type blockedSpanProcessor struct {
	entered chan struct{}
	release chan struct{}
	ended   atomic.Int64
	closed  atomic.Int64
}

func (p *blockedSpanProcessor) OnStart(context.Context, sdktrace.ReadWriteSpan) {}
func (p *blockedSpanProcessor) OnEnd(sdktrace.ReadOnlySpan) {
	select {
	case p.entered <- struct{}{}:
	default:
	}
	<-p.release
	p.ended.Add(1)
}
func (p *blockedSpanProcessor) ForceFlush(context.Context) error { return nil }
func (p *blockedSpanProcessor) Shutdown(context.Context) error {
	p.closed.Add(1)
	return nil
}

func waitBSPTestSignal(t *testing.T, signal <-chan struct{}, timeout time.Duration, message string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(timeout):
		t.Fatal(message)
	}
}

func TestBSPSelfMetricsCountsQueuedAndDroppedSpans(t *testing.T) {
	inner := &blockedSpanProcessor{entered: make(chan struct{}, 1), release: make(chan struct{})}
	queueDepth := prometheus.NewGauge(prometheus.GaugeOpts{Name: "bsp_queue_depth_regression"})
	dropped := prometheus.NewCounter(prometheus.CounterOpts{Name: "bsp_dropped_regression"})
	setBSPMetricsRefs(queueDepth, dropped)
	t.Cleanup(func() { setBSPMetricsRefs(nil, nil) })
	metrics := newBSPSelfMetrics(inner, 2)
	t.Cleanup(func() {
		close(inner.release)
		_ = metrics.Shutdown(context.Background())
	})

	firstReturned := make(chan struct{})
	go func() {
		metrics.OnEnd(nil)
		close(firstReturned)
	}()
	waitBSPTestSignal(t, firstReturned, time.Second, "OnEnd blocked on a stalled exporter")
	waitBSPTestSignal(t, inner.entered, time.Second, "queued span did not reach the processor")
	metrics.OnEnd(nil)
	metrics.OnEnd(nil)
	metrics.OnEnd(nil)
	require.Equal(t, float64(2), testutil.ToFloat64(queueDepth))
	require.Equal(t, float64(1), testutil.ToFloat64(dropped))
}

func TestBSPShutdownCompletesAfterCallerTimeout(t *testing.T) {
	inner := &blockedSpanProcessor{entered: make(chan struct{}, 1), release: make(chan struct{})}
	processor := newBSPSelfMetrics(inner, 1)
	processor.OnEnd(nil)
	select {
	case <-inner.entered:
	case <-time.After(time.Second):
		t.Fatal("accepted span did not reach processor")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	require.ErrorIs(t, processor.Shutdown(ctx), context.DeadlineExceeded)
	close(inner.release)
	select {
	case <-processor.shutdownDone:
	case <-time.After(time.Second):
		t.Fatal("inner processor was not shut down after the timeout")
	}
	require.Equal(t, int64(1), inner.ended.Load())
	require.Equal(t, int64(1), inner.closed.Load())
	require.NoError(t, processor.Shutdown(context.Background()))
	require.Equal(t, int64(1), inner.closed.Load())
}

func TestBSPQueueReceivesRedactedSpan(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	queue := newBSPSelfMetrics(recorder, 2)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(NewRedactingSpanProcessor(queue)))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	_, span := provider.Tracer("redaction-before-queue").Start(context.Background(), "request")
	span.SetAttributes(attribute.String("db.password", "secret"), attribute.String("db.name", "graph"))
	span.End()
	require.NoError(t, provider.ForceFlush(context.Background()))
	spans := recorder.Ended()
	require.Len(t, spans, 1)
	values := map[string]string{}
	for _, attr := range spans[0].Attributes() {
		values[string(attr.Key)] = attr.Value.AsString()
	}
	require.Equal(t, "REDACTED", values["db.password"])
	require.Equal(t, "graph", values["db.name"])
}

type blockedSpanExporter struct {
	started  chan struct{}
	release  chan struct{}
	exported atomic.Int64
}

func (e *blockedSpanExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	select {
	case e.started <- struct{}{}:
	default:
	}
	select {
	case <-e.release:
		e.exported.Add(int64(len(spans)))
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (e *blockedSpanExporter) Shutdown(context.Context) error { return nil }

// gatedForwardingSpanProcessor keeps the real SDK/exporter path while allowing
// this fixture to stop the outer admission worker at a known handoff.
type gatedForwardingSpanProcessor struct {
	sdktrace.SpanProcessor
	gate *blockedSpanProcessor
}

func (p *gatedForwardingSpanProcessor) OnEnd(span sdktrace.ReadOnlySpan) {
	p.SpanProcessor.OnEnd(span)
	p.gate.OnEnd(span)
}

func TestBSPQueueDropCountMatchesUnexportedSpans(t *testing.T) {
	queueDepth := prometheus.NewGauge(prometheus.GaugeOpts{Name: "bsp_queue_depth_pipeline"})
	dropped := prometheus.NewCounter(prometheus.CounterOpts{Name: "bsp_dropped_pipeline"})
	setBSPMetricsRefs(queueDepth, dropped)
	t.Cleanup(func() { setBSPMetricsRefs(nil, nil) })
	exporter := &blockedSpanExporter{started: make(chan struct{}, 1), release: make(chan struct{})}
	var release sync.Once
	openExporter := func() { release.Do(func() { close(exporter.release) }) }
	bsp := sdktrace.NewBatchSpanProcessor(exporter,
		sdktrace.WithMaxQueueSize(1), sdktrace.WithMaxExportBatchSize(1),
		sdktrace.WithBatchTimeout(time.Millisecond), sdktrace.WithBlocking())
	gate := &blockedSpanProcessor{entered: make(chan struct{}, 1), release: make(chan struct{})}
	var releaseWorker sync.Once
	openWorker := func() { releaseWorker.Do(func() { close(gate.release) }) }
	processor := newBSPSelfMetrics(&gatedForwardingSpanProcessor{SpanProcessor: bsp, gate: gate}, 2)
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()), sdktrace.WithSpanProcessor(processor))
	t.Cleanup(func() {
		openWorker()
		openExporter()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := provider.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	tracer := provider.Tracer("bsp-metrics-regression")
	_, first := tracer.Start(context.Background(), "first")
	first.End()
	waitBSPTestSignal(t, exporter.started, 2*time.Second, "batch export did not start")
	waitBSPTestSignal(t, gate.entered, 2*time.Second, "outer admission worker did not reach the SDK handoff gate")
	// The exporter barrier alone leaves the outer worker free to dequeue into
	// the SDK queue. Hold that worker too, so capacity and loss are exact.
	const total = 32
	for i := 1; i < total; i++ {
		_, span := tracer.Start(context.Background(), "queued")
		span.End()
	}
	require.Equal(t, float64(2), testutil.ToFloat64(queueDepth))
	require.Equal(t, float64(total-3), testutil.ToFloat64(dropped))
	openWorker()
	openExporter()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, provider.ForceFlush(ctx))
	require.Zero(t, testutil.ToFloat64(queueDepth))
	require.Equal(t, int64(3), exporter.exported.Load())
	require.Equal(t, float64(total)-float64(exporter.exported.Load()), testutil.ToFloat64(dropped))
}
