package nornicdb

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

func TestIsolatedCreateMigrationLogsKeepRequestTrace(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	tid, err := trace.TraceIDFromHex("fedcba9876543210fedcba9876543210")
	require.NoError(t, err)
	sid, err := trace.SpanIDFromHex("fedcba9876543210")
	require.NoError(t, err)
	// Store-open logs should correlate even when the upstream span is unsampled.
	ctx, cancel := context.WithCancel(trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid})))
	defer cancel()
	var mu sync.Mutex
	seen := make(map[string]trace.TraceID)
	cfg.Logger = slog.New(fixtureowner.RawLogHandler(func(logCtx context.Context, record slog.Record) error {
		switch record.Message {
		case "storage migration check", "storage upgrade plan", "v1→v2 storage upgrade complete":
			mu.Lock()
			seen[record.Message] = trace.SpanContextFromContext(logCtx).TraceID()
			mu.Unlock()
		}
		return nil
	}))
	db, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	m, err := multidb.NewDatabaseManager(db.LifetimeContext(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, m.CloseIsolatedStores()) })
	mu.Lock()
	clear(seen)
	mu.Unlock()
	require.NoError(t, m.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "traced", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}))
	cancel()
	store, err := m.GetStorage("traced")
	require.NoError(t, err)
	_, err = store.CreateNode(context.Background(), &storage.Node{ID: "traced:still-open"})
	require.NoError(t, err, "request cancellation must not stop the opened database")
	mu.Lock()
	defer mu.Unlock()
	for _, message := range []string{"storage migration check", "storage upgrade plan", "v1→v2 storage upgrade complete"} {
		require.Contains(t, seen, message)
		require.Equal(t, tid, seen[message], message)
	}
}
