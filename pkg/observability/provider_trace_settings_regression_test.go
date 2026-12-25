package observability

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
)

type traceSettingsGRPCCollector struct {
	collectortrace.UnimplementedTraceServiceServer
	posts atomic.Int64
}

func (c *traceSettingsGRPCCollector) Export(context.Context, *collectortrace.ExportTraceServiceRequest) (*collectortrace.ExportTraceServiceResponse, error) {
	c.posts.Add(1)
	return &collectortrace.ExportTraceServiceResponse{}, nil
}

func TestConfiguredOTLPHTTPSettingsDeliverTraces(t *testing.T) {
	for _, tc := range []struct {
		name        string
		protocol    string
		urlInFile   bool
		insecure    bool
		insecureEnv string
	}{
		{name: "standard protocol", protocol: "http/protobuf", insecure: true},
		{name: "URL in file", protocol: "http", urlInFile: true, insecure: true},
		{name: "standard traces insecure variable", protocol: "http", urlInFile: true, insecureEnv: "OTEL_EXPORTER_OTLP_TRACES_INSECURE"},
		{name: "standard global insecure variable", protocol: "http", urlInFile: true, insecureEnv: "OTEL_EXPORTER_OTLP_INSECURE"},
		{name: "monitoring guide settings", protocol: "http/protobuf", urlInFile: true, insecureEnv: "OTEL_EXPORTER_OTLP_TRACES_INSECURE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
			t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "")
			t.Setenv("OTEL_EXPORTER_OTLP_TRACES_INSECURE", "")
			if tc.insecureEnv != "" {
				t.Setenv(tc.insecureEnv, "true")
			}
			var posts atomic.Int64
			collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/v1/traces" {
					posts.Add(1)
				}
				w.WriteHeader(http.StatusOK)
			}))
			defer collector.Close()
			endpoint := collector.URL
			if !tc.urlInFile {
				parsed, err := url.Parse(endpoint)
				require.NoError(t, err)
				endpoint = parsed.Host
			}
			cfg := DefaultConfig()
			cfg.Metrics.Enabled = false
			cfg.Tracing.Enabled = true
			cfg.Tracing.Protocol = tc.protocol
			cfg.Tracing.Endpoint = endpoint
			cfg.Tracing.Insecure = tc.insecure
			cfg.Tracing.SampleRatio = 1
			cfg.Tracing.Timeout = time.Second
			p, err := New(context.Background(), cfg, ServiceInfo{Name: "tracing-test", Version: "test"}, nil, nil)
			require.NoError(t, err)
			_, span := p.TracerProvider().Tracer("settings-regression").Start(context.Background(), "request")
			span.End()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			require.NoError(t, p.Shutdown(ctx))
			require.Equal(t, int64(1), posts.Load())
		})
	}
}

func TestTracePlaintextPermissionDoesNotBorrowMetricsSetting(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_INSECURE", "")
	t.Setenv("OTEL_EXPORTER_OTLP_METRICS_INSECURE", "true")
	cfg := DefaultConfig()
	cfg.Metrics.Enabled = false
	cfg.Tracing.Enabled = true
	cfg.Tracing.Endpoint = "http://127.0.0.1:4318"
	p, err := New(context.Background(), cfg, ServiceInfo{Name: "tracing-test", Version: "test"}, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	_, isNoop := p.TracerProvider().(noop.TracerProvider)
	require.True(t, isNoop, "metrics-only insecure setting must not permit plaintext traces")

	t.Setenv("OTEL_EXPORTER_OTLP_INSECURE", "true")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_INSECURE", "false")
	require.False(t, traceInsecureAllowed(cfg.Tracing), "explicit traces setting must override the generic setting")
}

func TestConfiguredOTLPGRPCURLDeliversTraces(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	collector := &traceSettingsGRPCCollector{}
	server := grpc.NewServer()
	collectortrace.RegisterTraceServiceServer(server, collector)
	go func() { _ = server.Serve(listener) }()
	defer server.Stop()
	cfg := DefaultConfig()
	cfg.Metrics.Enabled = false
	cfg.Tracing.Enabled = true
	cfg.Tracing.Protocol = "grpc"
	cfg.Tracing.Endpoint = "http://" + listener.Addr().String()
	cfg.Tracing.Insecure = true
	cfg.Tracing.SampleRatio = 1
	p, err := New(context.Background(), cfg, ServiceInfo{Name: "tracing-test", Version: "test"}, nil, nil)
	require.NoError(t, err)
	_, span := p.TracerProvider().Tracer("grpc-settings-regression").Start(context.Background(), "request")
	span.End()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, p.Shutdown(ctx))
	require.Equal(t, int64(1), collector.posts.Load())
}

func TestUnknownTracingProtocolDoesNotSilentlyBecomeGRPC(t *testing.T) {
	_, err := buildSpanExporter(context.Background(), TracingConfig{Protocol: "htttp"})
	require.ErrorContains(t, err, `unsupported tracing protocol "htttp"`)
}

func TestConfiguredOTLPURLRejectsEmbeddedCredentials(t *testing.T) {
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "")
	_, err := buildSpanExporter(context.Background(), TracingConfig{
		Protocol: "http", Endpoint: "https://user:secret@example.test/v1/traces",
	})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "secret")
}
