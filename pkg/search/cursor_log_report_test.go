package search

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

type cursorLogStream struct{}

func (cursorLogStream) Pull(context.Context, uint64, int) (*resultstream.Page, error) {
	return &resultstream.Page{Rows: [][]any{{"row"}}, HasMore: true, Next: 1}, nil
}
func (cursorLogStream) Close() error { return nil }

func searchLogFixture(t *testing.T, nodeID string) (*slog.Logger, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "search.jsonl")
	logger, writer, err := observability.NewLogger(observability.LoggerConfig{
		Level: "INFO", Format: "json", Output: path,
	}, observability.ServiceInfo{Name: "nornicdb", Version: "test", NodeID: nodeID})
	require.NoError(t, err)
	if closer, ok := writer.(interface{ Close() error }); ok {
		t.Cleanup(func() { require.NoError(t, closer.Close()) })
	}
	return logger, path
}

func TestSearchCursorLifecycleUsesServiceLogger(t *testing.T) {
	logger, path := searchLogFixture(t, "node-1")
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	opts := DefaultServiceOptions("db")
	svc := NewService(store, 2, &opts)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetLogger(logger)
	registry, err := resultstream.NewRegistry(resultstream.Config{})
	require.NoError(t, err)
	t.Cleanup(registry.Close)
	svc.SetContinuationRegistry(registry)
	svc.AttachMetrics(observability.NewSearchMetrics(prometheus.NewRegistry(), false, nil))
	scope := resultstream.Scope{Owner: "reader", Database: "db"}
	page, err := registry.Start(t.Context(), scope, cursorLogStream{}, 1)
	require.NoError(t, err)
	require.NoError(t, registry.Discard(scope, page.QID))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), `"msg":"search cursor lifecycle"`)
	require.Contains(t, string(content), `"node_id":"node-1"`)
	secondLogger, secondPath := searchLogFixture(t, "node-2")
	svc.SetLogger(secondLogger)
	rotated, err := registry.Start(t.Context(), scope, cursorLogStream{}, 1)
	require.NoError(t, err)
	require.NoError(t, registry.Discard(scope, rotated.QID))
	rotatedContent, err := os.ReadFile(secondPath)
	require.NoError(t, err)
	require.Contains(t, string(rotatedContent), `"msg":"search cursor lifecycle"`)
	require.Contains(t, string(rotatedContent), `"node_id":"node-2"`)
	firstAfterRotation, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, string(content), string(firstAfterRotation), "runtime logger changes must not write to the old destination")
}

func TestSearchServiceConcurrentLoggerUpdateKeepsObserverSlotInSync(t *testing.T) {
	svc := &Service{}
	svc.continuationMu.Lock()
	slot := svc.scopedLoggerLocked()
	svc.continuationMu.Unlock()
	loggers := [2]*slog.Logger{
		slog.New(slog.NewTextHandler(os.Stderr, nil)),
		slog.New(slog.NewJSONHandler(os.Stderr, nil)),
	}
	for round := 0; round < 4; round++ {
		var writers sync.WaitGroup
		for i := 0; i < 8; i++ {
			writers.Add(1)
			go func(logger *slog.Logger) {
				defer writers.Done()
				for j := 0; j < 64; j++ {
					svc.SetLogger(logger)
				}
			}(loggers[i%len(loggers)])
		}
		writers.Wait()
		require.Same(t, svc.loggerOrDefault(), loggerFromSlot(slot))
	}
}

func TestServiceFulltextCheckpointWarningUsesServiceLogger(t *testing.T) {
	logger, path := searchLogFixture(t, "node-checkpoint")
	store := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	svc := NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetLogger(logger)
	corrupt := filepath.Join(t.TempDir(), "bm25")
	require.NoError(t, os.WriteFile(corrupt, []byte("not a checkpoint"), 0600))
	require.NoError(t, svc.loadFulltext(corrupt))
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), `"component":"search"`)
	require.Contains(t, string(content), `"node_id":"node-checkpoint"`)
	require.Contains(t, string(content), "BM25 load")
}

func TestServiceVectorFileMappingFallbackUsesOperatorLogger(t *testing.T) {
	if !vectorFileMappingSupported {
		t.Skip("query mappings are unavailable on this platform")
	}
	logger, path := searchLogFixture(t, "node-vector-file")
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	svc := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetLogger(logger)
	file, rejected, err := svc.openVectorStore(t.Context(), filepath.Join(t.TempDir(), "vectors"), 2, "", false)
	require.NoError(t, err)
	require.False(t, rejected)
	t.Cleanup(func() { require.NoError(t, file.Close()) })
	require.NoError(t, file.Add("a", []float32{1, 0}))
	file.mu.Lock()
	file.mapFile = func(*os.File, int) ([]byte, func() error, error) {
		return nil, nil, errors.New("mapping unavailable")
	}
	file.mu.Unlock()
	vector, ok := file.GetVector("a")
	require.True(t, ok)
	require.Equal(t, []float32{1, 0}, vector)
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), `"node_id":"node-vector-file"`)
	require.Contains(t, string(content), "query mapping")
}

func TestHNSWBuildFallbackUsesScopedOperatorLogger(t *testing.T) {
	logger, path := searchLogFixture(t, "node-hnsw")
	pairs := deterministicHNSWBuildPairs(128, 8)
	config := DefaultHNSWConfig()
	config.UseGPUBuild = true
	config.GPUBuildBatchSize = 16
	config.GPUBuildCandidateK = 8
	index, stats, err := buildHNSWWithOptionalGPU(t.Context(), 8, config, nil, len(pairs), hnswPairSliceIterator(pairs), failingHNSWBuildAccelerator{}, logger)
	require.NoError(t, err)
	require.NotNil(t, index)
	require.True(t, stats.Fallback)
	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(content), `"node_id":"node-hnsw"`)
	require.Contains(t, string(content), "building on the CPU")
}
