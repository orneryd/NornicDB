package observability

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Provider is the entry point for all observability surfaces. Plan 03
// listeners and Plan 04 main.go consume Provider via its accessors.
//
// Provider is goroutine-safe for read; mutation after construction is
// forbidden.
type Provider struct {
	tracerProvider trace.TracerProvider // interface: SDK or noop
	meterProvider  *sdkmetric.MeterProvider
	registry       *prometheus.Registry
	serviceInfo    ServiceInfo
	instanceID     string
	instanceIDSrc  string
	metricsEnabled bool
	cfg            ObservabilityConfig

	// logger is the production *slog.Logger constructed via NewLogger and
	// passed into observability.New per D-08's two-phase bootstrap. May be
	// nil only in legacy test paths that bypass the new constructor.
	logger *slog.Logger

	// writerRef is the underlying writer the logger emits to (file/stderr/
	// stdout). Held so Provider.Shutdown can opportunistically attempt
	// Sync() per D-09a (captures drain-time finalize logs to disk).
	writerRef io.Writer

	// One native-disposal result; callers share its actual completion without
	// holding publication state across SDK or writer code.
	shutdown lifecycle.OnceCompletion
}

// New constructs a *Provider following the OBS-03 init order:
//
//  1. resource attributes (service.name/version/instance.id resolved via
//     OBS-10 chain).
//  2. Prometheus registry + OTel→Prom bridge (skipped when
//     cfg.Metrics.Enabled=false — OBS-04).
//  3. TracerProvider (SDK + BSP + OTLP exporter, OR noop on failure —
//     OBS-11).
//
// New NEVER returns a non-nil error from OTLP failure — telemetry init failure
// is logged at WARN and a noop tracer provider is installed. Process startup
// is unconditionally robust against observability misconfiguration.
//
// The provided ctx bounds OTLP exporter dial. A context-with-timeout derived
// from cfg.Tracing.Timeout (default 5s) further bounds the dial so a
// misconfigured collector cannot hang startup (Pitfall 2).
//
// Per D-08 two-phase bootstrap: the caller MUST call observability.NewLogger
// BEFORE this function so logger / writerRef can be threaded through. logger
// MAY be nil for legacy callers (provider falls back to a discard logger);
// writerRef MAY be nil (no Sync attempt during Shutdown).
func New(ctx context.Context, cfg ObservabilityConfig, info ServiceInfo, logger *slog.Logger, writerRef io.Writer) (*Provider, error) {
	// Step 1: Resource — also resolves and logs service.instance.id (OBS-10).
	res := buildResourceWithLogger(info, logger)
	instanceID, instanceIDSrc := resolveInstanceID(info.NodeID)

	// Step 2: Registry + OTel→Prom bridge (OBS-04 — skipped when disabled).
	var (
		reg            *prometheus.Registry
		mp             *sdkmetric.MeterProvider
		metricsEnabled = cfg.Metrics.Enabled
	)
	if metricsEnabled {
		r, m, err := newRegistry(info)
		if err != nil {
			return nil, fmt.Errorf("observability: build registry: %w", err)
		}
		reg, mp = r, m
	}

	// Step 3: TracerProvider — SDK or noop (OBS-11).
	tp := buildTracerProviderWithLogger(ctx, cfg.Tracing, res, logger)

	return &Provider{
		tracerProvider: tp,
		meterProvider:  mp,
		registry:       reg,
		serviceInfo:    info,
		instanceID:     instanceID,
		instanceIDSrc:  instanceIDSrc,
		metricsEnabled: metricsEnabled,
		cfg:            cfg,
		logger:         logger,
		writerRef:      writerRef,
	}, nil
}

func buildTracerProviderWithLogger(ctx context.Context, cfg TracingConfig, res *resource.Resource, logger *slog.Logger) trace.TracerProvider {
	if !cfg.Enabled {
		return noop.NewTracerProvider()
	}

	// TRC-09: plaintext guard. If the resolved endpoint starts with http://
	// and neither cfg.Insecure nor the standard OTLP traces insecure setting
	// is true, we
	// refuse to build a real provider and fall back to noop + WARN. This is
	// a cheap check before we spend 5s dialing.
	if ep, _ := cfg.OTLPEndpoint(); strings.HasPrefix(strings.ToLower(ep), "http://") && !traceInsecureAllowed(cfg) {
		logSlogBootstrapEvent(logger, bootstrapOTLPPlaintextRejected, ep)
		return noop.NewTracerProvider()
	}

	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	exporterCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	exporter, err := buildSpanExporter(exporterCtx, cfg)
	if err != nil {
		endpoint, _ := cfg.OTLPEndpoint()
		logSlogBootstrapEvent(logger, bootstrapSpanExporterInitFailed, RedactError(err, ClientCredentials(endpoint)...))
		return noop.NewTracerProvider()
	}

	// TRC-11: set the global propagator chain to W3C traceparent + tracestate +
	// baggage. Done here (not in New) so that a Provider with tracing disabled
	// leaves the global propagator untouched.
	// SEC-02: FilteredBaggagePropagator drops keys not in BaggageAllowList.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		FilteredBaggagePropagator{},
	))

	// Keep the total buffering equal to the previous 8,192 queued spans.
	// The SDK queue blocks its one feeder instead of silently dropping; the
	// bounded outer queue owns the drop decision and publishes its true depth.
	bsp := sdktrace.NewBatchSpanProcessor(exporter,
		sdktrace.WithMaxQueueSize(1024),
		sdktrace.WithMaxExportBatchSize(1024),    // ADR §2.4.1 / A6
		sdktrace.WithBatchTimeout(2*time.Second), // ADR §2.4.1 / A6
		sdktrace.WithBlocking(),
	)
	sp := newBSPSelfMetrics(bsp, 8192-1024)
	// SEC-01: redact before either queue can retain a completed span.
	redactor := NewRedactingSpanProcessor(sp)

	// TRC-05/06/07: root sampler.
	mode, modeErr := parseParentMode(cfg.ParentMode)
	if modeErr != nil {
		logSlogBootstrapEvent(logger, bootstrapSamplerModeInvalid, modeErr)
	}
	if mode == ParentModeStrict {
		logSlogBootstrapEvent(logger, bootstrapParentStrictUnbounded)
	}
	sampler := buildSampler(mode, cfg.SampleRatio, cfg.ParentMaxQPS)

	return sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sampler),
		sdktrace.WithSpanProcessor(redactor),
		sdktrace.WithResource(res),
	)
}

// otlpExporterOptions builds otlptracegrpc options honoring OBS-12 precedence.
//
// If the env var is set, we DO NOT pass WithEndpoint(yaml) — the SDK reads
// the env var directly. Pitfall 9: passing WithEndpoint would override the
// env var and silently break operator expectations.
func otlpExporterOptions(cfg TracingConfig) ([]otlptracegrpc.Option, error) {
	var opts []otlptracegrpc.Option
	endpoint, fromEnv, urlForm, err := configuredOTLPEndpoint(cfg)
	if err != nil {
		return nil, err
	}
	if !fromEnv && endpoint != "" {
		if urlForm {
			opts = append(opts, otlptracegrpc.WithEndpointURL(endpoint))
		} else {
			opts = append(opts, otlptracegrpc.WithEndpoint(endpoint))
		}
	}
	if traceInsecureAllowed(cfg) {
		opts = append(opts, otlptracegrpc.WithInsecure())
	}
	if cfg.Timeout > 0 {
		opts = append(opts, otlptracegrpc.WithTimeout(cfg.Timeout))
	}
	return opts, nil
}

// configuredOTLPEndpoint preserves the SDK's standard environment precedence.
// Only a URL from the config file needs an explicit URL option; WithEndpoint
// accepts a host and port and corrupts a value that already has a scheme.
func configuredOTLPEndpoint(cfg TracingConfig) (string, bool, bool, error) {
	endpoint, fromEnv := cfg.OTLPEndpoint()
	if fromEnv || !strings.Contains(endpoint, "://") {
		return endpoint, fromEnv, false, nil
	}
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", false, false, errors.New("invalid tracing endpoint URL")
	}
	return u.String(), false, true, nil
}

// A traces-specific setting overrides the generic OTel setting. Metrics-only
// permission must never authorize plaintext export of trace data.
func traceInsecureAllowed(cfg TracingConfig) bool {
	if cfg.Insecure {
		return true
	}
	for _, key := range []string{"OTEL_EXPORTER_OTLP_TRACES_INSECURE", "OTEL_EXPORTER_OTLP_INSECURE"} {
		if value, set := os.LookupEnv(key); set && value != "" {
			allowed, err := strconv.ParseBool(strings.TrimSpace(value))
			return err == nil && allowed
		}
	}
	return false
}

// buildSpanExporter selects the exporter implementation based on cfg.Protocol:
//   - "grpc" (default): OTLP/gRPC (TRC-01)
//   - "http" or "http/protobuf": OTLP/HTTP (TRC-03)
//   - "stdout":         stdout exporter for DEV builds (TRC-04)
func buildSpanExporter(ctx context.Context, cfg TracingConfig) (sdktrace.SpanExporter, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Protocol)) {
	case "http", "http/protobuf":
		var opts []otlptracehttp.Option
		endpoint, fromEnv, urlForm, err := configuredOTLPEndpoint(cfg)
		if err != nil {
			return nil, err
		}
		if !fromEnv && endpoint != "" {
			if urlForm {
				u, _ := url.Parse(endpoint) // validated by configuredOTLPEndpoint
				if u.Path == "" || u.Path == "/" {
					u.Path = "/v1/traces"
				}
				opts = append(opts, otlptracehttp.WithEndpointURL(u.String()))
			} else {
				opts = append(opts, otlptracehttp.WithEndpoint(endpoint))
			}
		}
		if traceInsecureAllowed(cfg) {
			opts = append(opts, otlptracehttp.WithInsecure())
		}
		if cfg.Timeout > 0 {
			opts = append(opts, otlptracehttp.WithTimeout(cfg.Timeout))
		}
		return otlptracehttp.New(ctx, opts...)
	case "stdout":
		return stdouttrace.New(stdouttrace.WithPrettyPrint())
	case "", "grpc":
		opts, err := otlpExporterOptions(cfg)
		if err != nil {
			return nil, err
		}
		return otlptracegrpc.New(ctx, opts...)
	default:
		return nil, fmt.Errorf("unsupported tracing protocol %q", cfg.Protocol)
	}
}

// TracerProvider returns the tracer provider. Always non-nil; may be a noop
// (when cfg.Tracing.Enabled=false OR OTLP exporter init failed — OBS-11).
func (p *Provider) TracerProvider() trace.TracerProvider { return p.tracerProvider }

// MeterProvider returns the OTel meter provider. nil when metrics disabled.
func (p *Provider) MeterProvider() *sdkmetric.MeterProvider { return p.meterProvider }

// Registry returns the Prometheus registry. nil when metrics disabled (OBS-04).
// Plan 03 listener uses this nil-ness to skip /metrics handler registration.
func (p *Provider) Registry() *prometheus.Registry { return p.registry }

// InstanceID returns the resolved service.instance.id (OBS-10).
func (p *Provider) InstanceID() string { return p.instanceID }

// InstanceIDSource returns the resolution leg that fired ("config", "POD_NAME",
// "hostname", or "fallback"). Useful for Plan 03 /version handler.
func (p *Provider) InstanceIDSource() string { return p.instanceIDSrc }

// MetricsEnabled mirrors cfg.Metrics.Enabled (OBS-04).
func (p *Provider) MetricsEnabled() bool { return p.metricsEnabled }

// Logger returns the production *slog.Logger that downstream business
// packages (pkg/server, pkg/cypher, pkg/storage, pkg/bolt) consume per the
// D-01 constructor-injection pattern. Returns nil if the Provider was
// constructed via a legacy code path that did not pass a logger; callers
// SHOULD nil-guard with `slog.New(slog.NewTextHandler(io.Discard, nil))` as
// a fallback.
func (p *Provider) Logger() *slog.Logger { return p.logger }

// Config returns a copy of the construction-time config.
func (p *Provider) Config() ObservabilityConfig { return p.cfg }

// Shutdown flushes the BSP and shuts down the meter provider once. ctx bounds
// this caller's wait; retained disposal keeps its values and runs to actual
// completion. A later Shutdown joins the same completion and returns its outcome.
//
// Called by the telemetry listener's Shutdown in Plan 03 (per Open Question 4
// resolution — the lifecycle.Component owns the Provider's flush budget).
func (p *Provider) Shutdown(ctx context.Context) error {
	return p.shutdown.DoContext(ctx, func() error {
		return p.finishShutdown(context.WithoutCancel(ctx))
	})
}

// finishShutdown runs outside the publication fence. A caller deadline never
// supplies a dead context to retained disposal or releases its completion future.
func (p *Provider) finishShutdown(ctx context.Context) error {
	var errs error
	// noop.NewTracerProvider() returns a trace.TracerProvider interface that
	// has no Shutdown method; only the SDK provider does. Type-assert to
	// handle both paths cleanly.
	if tp, ok := p.tracerProvider.(interface {
		Shutdown(context.Context) error
	}); ok {
		if err := tp.Shutdown(ctx); err != nil {
			errs = errors.Join(errs, fmt.Errorf("tracer provider shutdown: %w", err))
		}
	}
	if p.meterProvider != nil {
		if err := p.meterProvider.Shutdown(ctx); err != nil {
			errs = errors.Join(errs, fmt.Errorf("meter provider shutdown: %w", err))
		}
	}
	// Regular files and explicit Sync writers participate in final flush.
	// Pipes/terminals are borrowed streams with no durable Sync operation.
	// Keep every applicable outcome beside the exporter shutdown results.
	if syncer, ok := p.writerRef.(interface{ Sync() error }); ok {
		applicable := true
		if file, ok := p.writerRef.(*os.File); ok {
			info, err := file.Stat()
			if err != nil {
				errs = errors.Join(errs, fmt.Errorf("logger writer stat: %w", err))
				applicable = false
			} else {
				applicable = info.Mode().IsRegular()
			}
		}
		if applicable {
			if err := syncer.Sync(); err != nil {
				errs = errors.Join(errs, fmt.Errorf("logger writer sync: %w", err))
			}
		}
	}
	return errs
}
