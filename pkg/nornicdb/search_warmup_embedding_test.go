package nornicdb

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Keep snapshot support so a concurrent Cypher write can enter the search
// build queue. Engines without snapshot support serialize writers with scans.
type warmupScanEngine struct {
	storage.Engine
	entered, release chan struct{}
	held             atomic.Bool
}

func (e *warmupScanEngine) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := storage.OpenReadSnapshot(ctx, e.Engine)
	if err != nil {
		return nil, err
	}
	return &warmupScanSnapshot{ReadSnapshotView: view, engine: e}, nil
}

type warmupScanSnapshot struct {
	storage.ReadSnapshotView
	engine *warmupScanEngine
}

func (s *warmupScanSnapshot) IterateNodes(fn func(*storage.Node) bool) error {
	if s.engine.held.CompareAndSwap(false, true) {
		close(s.engine.entered)
		<-s.engine.release
	}
	return s.ReadSnapshotView.IterateNodes(fn)
}

// Hold the real initial build at its first scan so even a tiny store exercises
// the startup window. The worker must publish to storage before this scan ends.
func TestSearchWarmupGate_EmbedsDuringBuild(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.DeferSearchWarmup = true
	cfg.Memory.EmbeddingEnabled = true
	cfg.Memory.EmbeddingDimensions = 3
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.EmbeddingWorker.NumWorkers = 1
	cfg.EmbeddingWorker.TriggerDebounceDelay = 0
	cfg.EmbeddingWorker.BatchDelay = 0
	db, err := Open("", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	name := db.defaultDatabaseName()
	db.ResetSearchService(name)
	blocking := &warmupScanEngine{Engine: db.GetStorage(), entered: make(chan struct{}), release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(blocking.release) })
	t.Cleanup(release)
	// Bound a regression that makes the foreground write wait for the scan.
	watchdog := time.AfterFunc(20*time.Second, release)
	defer watchdog.Stop()
	svc, err := db.GetOrCreateSearchService(name, blocking)
	require.NoError(t, err)

	var pressure, observed atomic.Bool
	pressure.Store(true)
	db.SetEmbedQueueShouldYield(func() bool {
		observed.Store(true)
		return pressure.Load()
	})
	require.True(t, db.SetEmbedder(&unitVectorEmbedder{dims: 3}))
	db.embedQueue.mu.Lock()
	started := db.embedQueue.workersStarted
	db.embedQueue.mu.Unlock()
	require.False(t, started)
	db.MarkSearchWarmupReady()
	select {
	case <-blocking.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("startup did not reach the index build")
	}
	ctx := t.Context()
	_, err = db.ExecuteCypher(ctx, "CREATE (:Doc {content: 'during warmup'})", nil)
	require.NoError(t, err)
	assert.Eventually(t, observed.Load, 5*time.Second, 10*time.Millisecond, "workers must run during index construction")
	nodes, err := db.GetStorage().AllNodes(ctx)
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.Empty(t, nodes[0].ChunkEmbeddings, "foreground pressure must still pause embedding")

	pressure.Store(false)
	require.Eventually(t, func() bool {
		n, err := db.GetStorage().GetNode(ctx, nodes[0].ID)
		return err == nil && len(n.ChunkEmbeddings) == 1
	}, 5*time.Second, 10*time.Millisecond, "the committed node must have a stored vector while the build is held")
	require.True(t, svc.BuildInProgress())
	query := "CALL db.index.vector.queryNodes('default', 1, [1.0, 0.0, 0.0]) YIELD node RETURN node.content"
	result, err := db.ExecuteCypher(ctx, query, nil)
	require.ErrorContains(t, err, "search index being built")
	require.Nil(t, result)
	require.True(t, svc.BuildInProgress())
	release()
	require.NoError(t, db.ensureSearchIndexesBuilt(ctx, name))
	// The build snapshot predates the write. The deferred refresh must
	// also publish it to the live index after the build completes.
	require.Eventually(t, func() bool { return svc.EmbeddingCount() == 1 }, 5*time.Second, 10*time.Millisecond)
	result, err = db.ExecuteCypher(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"during warmup"}}, result.Rows)
}
