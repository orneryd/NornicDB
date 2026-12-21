package nornicdb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// publicBuildSnapshotGate parks a search build at its node snapshot read.
// Public database writes go through the same underlying storage, so they
// overtake the parked build deterministically rather than by timing.
type publicBuildSnapshotGate struct {
	storage.Engine
	entered, release chan struct{}
	once             sync.Once
	releaseOnce      sync.Once
}

func newPublicBuildSnapshotGate(engine storage.Engine) *publicBuildSnapshotGate {
	return &publicBuildSnapshotGate{
		Engine:  engine,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (e *publicBuildSnapshotGate) open() {
	e.releaseOnce.Do(func() { close(e.release) })
}

func (e *publicBuildSnapshotGate) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	inner, err := storage.OpenReadSnapshot(ctx, e.Engine)
	if err != nil {
		return nil, err
	}
	return &publicBuildSnapshot{ReadSnapshotView: inner, gate: e}, nil
}

type publicBuildSnapshot struct {
	storage.ReadSnapshotView
	gate *publicBuildSnapshotGate
}

// IndexSourceStamp keeps the snapshot's source certificate visible through the
// observer, as a forwarding wrapper does.
func (s *publicBuildSnapshot) IndexSourceStamp(ctx context.Context) (string, error) {
	return storage.ReadIndexSourceStamp(ctx, s.ReadSnapshotView)
}

func (s *publicBuildSnapshot) IterateNodes(fn func(*storage.Node) bool) error {
	s.gate.once.Do(func() {
		close(s.gate.entered)
		<-s.gate.release
	})
	return s.ReadSnapshotView.IterateNodes(fn)
}

func publicBuildWriteConfig(dataDir string) *Config {
	cfg := plaintextTestConfig()
	cfg.DeferSearchWarmup = true
	cfg.Database.DataDir = dataDir
	cfg.Database.PersistSearchIndexes = true
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.EmbeddingDimensions = 3
	cfg.Memory.SearchBM25Enabled = true
	cfg.Memory.SearchVectorEnabled = true
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	return cfg
}

// openGatedPublicBuild opens a database whose search build is parked at its
// node snapshot read, with options installed before the service is created.
func openGatedPublicBuild(t *testing.T, dataDir string, configure func(*DB)) (*DB, *search.Service, *publicBuildSnapshotGate, func()) {
	t.Helper()
	cfg := publicBuildWriteConfig(dataDir)
	db, err := Open(dataDir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })

	if configure != nil {
		configure(db)
	}
	name := db.defaultDatabaseName()
	db.ResetSearchService(name)
	gate := newPublicBuildSnapshotGate(db.GetStorage())
	t.Cleanup(gate.open)
	svc, err := db.GetOrCreateSearchService(name, gate)
	require.NoError(t, err)
	_, err = db.EnsureSearchIndexes(t.Context(), name, gate, SearchIndexBuildStart)
	require.NoError(t, err)
	select {
	case <-gate.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("search build did not enter the snapshot read")
	}
	return db, svc, gate, func() {
		gate.open()
		require.NoError(t, db.ensureSearchIndexesBuilt(t.Context(), name))
	}
}

func requirePublicWriteReturnsDuringBuild(t *testing.T, what string, write func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- write() }()
	select {
	case err := <-done:
		require.NoError(t, err, what)
	case <-time.After(5 * time.Second):
		t.Fatalf("%s blocked on the search build", what)
	}
}

func requirePublicSearchIndexed(t *testing.T, db *DB, svc *search.Service, id, propertyID, term string, vector []float32) {
	t.Helper()
	name := db.defaultDatabaseName()
	require.Eventually(t, func() bool {
		if svc.EmbeddingCount() != 1 {
			return false
		}
		hits, err := svc.VectorQueryNodes(t.Context(), vector, search.VectorQuerySpec{Label: "Doc", Property: "emb", Limit: 10})
		if err != nil || len(hits) != 1 || hits[0].ID == "" {
			return false
		}
		results, err := db.Search(t.Context(), term, nil, 10)
		if err != nil || len(results) != 1 || results[0].Node == nil || results[0].Node.ID != hits[0].ID {
			return false
		}
		if id != "" && hits[0].ID != id {
			return false
		}
		if propertyID != "" && results[0].Node.Properties["id"] != propertyID {
			return false
		}
		// The build may leave the refresh to the coalesced pending flush; wait
		// for that owner to settle before checking persisted state.
		return svc.FulltextDocCount() == 1 && db.searchServiceSettled(name)
	}, 5*time.Second, 10*time.Millisecond, "public write was not indexed after the build")
}

// searchServiceSettled reports that no queued refresh for name is waiting to
// run or retry.
func (db *DB) searchServiceSettled(name string) bool {
	db.searchServicesMu.RLock()
	entry := db.searchServices[name]
	db.searchServicesMu.RUnlock()
	if entry == nil || entry.hasPending() {
		return false
	}
	entry.pendingFlushMu.Lock()
	defer entry.pendingFlushMu.Unlock()
	return !entry.pendingFlushRunning
}

func requireReopenedSearchIndexed(t *testing.T, dataDir string, configure func(*DB), id, propertyID, term string, vector []float32) {
	t.Helper()
	cfg := publicBuildWriteConfig(dataDir)
	db, err := Open(dataDir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	if configure != nil {
		configure(db)
	}
	name := db.defaultDatabaseName()
	db.ResetSearchService(name)
	svc, err := db.EnsureSearchIndexes(t.Context(), name, nil, SearchIndexBuildWait)
	require.NoError(t, err)
	requirePublicSearchIndexed(t, db, svc, id, propertyID, term, vector)
}

// TestPublicDBWritesDoNotWaitForSearchBuildWithUnknownDimensions: with the
// index dimensions not fixed, a committed public write must not wait for a
// running search build. The queued refresh is installed once the build's
// baseline settles the dimensions, persists, and survives close/reopen.
func TestPublicDBWritesDoNotWaitForSearchBuildWithUnknownDimensions(t *testing.T) {
	dataDir := t.TempDir()
	db, svc, gate, finishBuild := openGatedPublicBuild(t, dataDir, nil)
	requirePublicWriteReturnsDuringBuild(t, "a public write with unknown vector dimensions", func() error {
		_, err := db.CreateNodeWithID(t.Context(), "dims-doc", []string{"Doc"}, map[string]any{
			"text": "dimensionsresolved",
			"emb":  []float64{1, 0, 0},
		})
		return err
	})
	gate.open()
	finishBuild()
	requirePublicSearchIndexed(t, db, svc, "dims-doc", "", "dimensionsresolved", []float32{1, 0, 0})
	require.NoError(t, db.Close())

	requireReopenedSearchIndexed(t, dataDir, nil, "dims-doc", "", "dimensionsresolved", []float32{1, 0, 0})
}

// TestPublicDBWritesDoNotWaitForSearchBuildWithTightBudget: with tightly
// configured index memory budgets, a committed public write must not wait for
// a running search build. The queued refresh is admitted once the build has
// accounted its baseline, persists, and survives close/reopen under the same
// budgets.
func TestPublicDBWritesDoNotWaitForSearchBuildWithTightBudget(t *testing.T) {
	dataDir := t.TempDir()
	configure := func(db *DB) {
		db.SetDbSearchOptionsResolver(func(name string) search.ServiceOptions {
			options := search.DefaultServiceOptions(name)
			options.BM25MemoryMaxBytes = 128 * 1024
			options.VectorMemoryMaxBytes = 4096
			options.MetadataMemoryMaxBytes = 4096
			return options
		})
	}
	db, svc, gate, finishBuild := openGatedPublicBuild(t, dataDir, configure)
	requirePublicWriteReturnsDuringBuild(t, "a public write with tight index memory budgets", func() error {
		_, err := db.ExecuteCypher(t.Context(), "CREATE (:Doc {id: 'budget-doc', text: 'budgetresolved', emb: [1.0, 0.0, 0.0]})", nil)
		return err
	})
	gate.open()
	finishBuild()
	requirePublicSearchIndexed(t, db, svc, "", "budget-doc", "budgetresolved", []float32{1, 0, 0})
	require.NoError(t, db.Close())

	requireReopenedSearchIndexed(t, dataDir, configure, "", "budget-doc", "budgetresolved", []float32{1, 0, 0})
}
