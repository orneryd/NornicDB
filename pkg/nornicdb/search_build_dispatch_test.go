package nornicdb

import (
	"runtime"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestWriteEventsDuringBlockedSearchBuildKeepTaskCountBounded(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingDimensions = 3
	db, err := Open("", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	const dbName = "tenant_build_events"
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), dbName)
	_, err = engine.CreateNode(t.Context(), &storage.Node{
		ID: "n1", Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{{0.2, 0.3, 0.4}},
	})
	require.NoError(t, err)
	blocking := &blockingIterEngine{Engine: engine, entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(blocking.release) }) }
	defer release()
	_, err = db.EnsureSearchIndexes(t.Context(), dbName, blocking, SearchIndexBuildStart)
	require.NoError(t, err)
	select {
	case <-blocking.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("search build did not enter the storage iterator")
	}
	_, err = engine.CreateNode(t.Context(), &storage.Node{
		ID: "n2", Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{{0.4, 0.3, 0.2}},
	})
	require.NoError(t, err)
	before := runtime.NumGoroutine()
	for range 512 {
		db.indexNodeFromEvent(&storage.Node{ID: dbName + ":n2", Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{{0.4, 0.3, 0.2}}})
	}
	require.Less(t, runtime.NumGoroutine()-before, 16)
	release()
	require.NoError(t, db.ensureSearchIndexesBuilt(t.Context(), dbName))
	svc, err := db.GetOrCreateSearchService(dbName, blocking)
	require.NoError(t, err)
	require.Eventually(t, func() bool { return svc.EmbeddingCount() == 2 }, 5*time.Second, 10*time.Millisecond)
}

func TestWriteEventsDoNotStartAnotherRunningSearchBuild(t *testing.T) {
	db := newCoverageSearchDB(t)
	require.False(t, db.shouldStartSearchBuildForWriteEvent("tenant", search.BuildProgress{Building: true}))
}

func TestRepeatedWriteEventsEnrollOneSearchBuildTask(t *testing.T) {
	db := newCoverageSearchDB(t)
	engine := storage.NewNamespacedEngine(db.baseStorage, "tenant")
	svc := search.NewService(engine, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	entry := &dbSearchService{dbName: "tenant", svc: svc}
	finish := holdInitialBuild(entry)
	defer finish()
	before := runtime.NumGoroutine()
	for range 512 {
		db.startSearchIndexBuild(entry, t.Context())
	}
	// Build execution is already owned by holdInitialBuild. Each write event
	// may join that completion, but it must not retain its own waiting task.
	require.Less(t, runtime.NumGoroutine()-before, 16)
}
