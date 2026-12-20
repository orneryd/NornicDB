package cypher

import (
	"context"
	"log/slog"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestCypherQueryLogsKeepRequestTraceContext(t *testing.T) {
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	forceSlowQueryLogging(t, exec)
	tid, err := trace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	require.NoError(t, err)
	sid, err := trace.SpanIDFromHex("0123456789abcdef")
	require.NoError(t, err)
	// Valid unsampled trace IDs still belong in logs.
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid}))
	got := make(map[string]trace.TraceID)
	exec.SetLogger(slog.New(fixtureowner.RawLogHandler(func(logCtx context.Context, record slog.Record) error {
		if record.Message == "slow query" || record.Message == "query rejected" {
			got[record.Message] = trace.SpanContextFromContext(logCtx).TraceID()
		}
		return nil
	})))
	_, err = exec.Execute(ctx, "RETURN 1 AS value", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "RETURN 1 IN 'invalid' AS value", nil)
	require.Error(t, err)
	require.Equal(t, tid, got["slow query"])
	require.Equal(t, tid, got["query rejected"])
}
