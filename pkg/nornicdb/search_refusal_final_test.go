package nornicdb

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// countedReads counts the reads of each node and relationship, and fails the next one of
// those in failing.
type countedReads struct {
	storage.Engine
	mu      sync.Mutex
	reads   map[string]int
	failing map[string]bool
}

func (e *countedReads) read(id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.reads[id]++
	if e.failing[id] {
		delete(e.failing, id)
		return errors.New("this read fails once")
	}
	return nil
}

func (e *countedReads) count(id string) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reads[id]
}

func (e *countedReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if err := e.read(string(id)); err != nil {
		return nil, err
	}
	return e.Engine.GetNode(ctx, id)
}

func (e *countedReads) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if err := e.read(string(id)); err != nil {
		return nil, err
	}
	return e.Engine.GetEdge(ctx, id)
}

// openRefusingDB opens a database whose index has a memory budget, and stores two nodes
// and a relationship that it accepts.
func openRefusingDB(t *testing.T, limit func(*search.ServiceOptions)) (*DB, *dbSearchService, storage.Engine, *countedReads) {
	t.Helper()
	db, _, _ := openTextBudgetDB(t)
	db.SetDbSearchOptionsResolver(func(name string) search.ServiceOptions {
		options := search.DefaultServiceOptions(name)
		limit(&options)
		return options
	})
	name := db.defaultDatabaseName()
	db.ResetSearchService(name)
	store := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), name)
	engine := &countedReads{Engine: store, reads: map[string]int{}, failing: map[string]bool{}}
	_, err := db.EnsureSearchIndexes(t.Context(), name, engine, SearchIndexBuildWait)
	require.NoError(t, err)
	db.searchServicesMu.RLock()
	entry := db.searchServices[name]
	db.searchServicesMu.RUnlock()
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "short"}})
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"emb": []float32{1, 0, 0}}}))
	settleQueuedRefreshes()
	return db, entry, store, engine
}

// The embed worker has stored a node that the memory budget refuses. That is final: the
// node is read and tried once, not once more for a report of the same write.
func TestRefusedEmbeddedNodeIsTriedOnce(t *testing.T) {
	db, entry, store, engine := openRefusingDB(t, func(options *search.ServiceOptions) { options.BM25MemoryMaxBytes = 128 * 1024 })
	require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"text": strings.Repeat("payload ", 32768)}}}))
	settleQueuedRefreshes()
	before := engine.count("a")
	db.indexNodeWriteNotice(storage.NodeWriteNotice{ID: storage.NodeID(db.defaultDatabaseName() + ":a"), EmbeddingOutcome: true})
	require.False(t, entry.hasPending(), "a report of the refused write was queued")
	settleQueuedRefreshes()
	require.Equal(t, before+1, engine.count("a"))
}

// The read of a refresh fails once. When it is repeated, the budget refuses the node or
// the relationship. The retry is over then and leaves nothing behind.
func TestRefusalEndsTheRetryOfAFailedRead(t *testing.T) {
	db, entry, store, engine := openRefusingDB(t, func(options *search.ServiceOptions) { options.MetadataMemoryMaxBytes = 600 })
	fail := func(id string) {
		engine.mu.Lock()
		defer engine.mu.Unlock()
		engine.failing[id] = true
	}
	retries := func() int {
		entry.pendingMu.Lock()
		defer entry.pendingMu.Unlock()
		return len(entry.refreshRetries)
	}
	long := strings.Repeat("L", 2000)
	for id, write := range map[string]func() error{
		"a": func() error {
			return store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: "a", Labels: []string{long}, Properties: map[string]any{"text": "short"}}})
		},
		"r": func() error {
			return store.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: &storage.Edge{ID: "r", StartNode: "a", EndNode: "b", Type: long, Properties: map[string]any{"emb": []float32{1, 0, 0}}}})
		},
	} {
		before := engine.count(id)
		fail(id)
		require.NoError(t, write())
		require.Eventually(t, func() bool { return retries() == 1 }, 5*time.Second, time.Millisecond, "the failed read of %s is not retried", id)
		require.Eventually(t, func() bool { return engine.count(id) >= before+2 }, 10*time.Second, 5*time.Millisecond, "%s was not read again", id)
		waitDBWorkIdle(t, db)
		require.Eventually(t, func() bool { return retries() == 0 }, 2*time.Second, 5*time.Millisecond, "the retry of %s stays behind", id)
		require.False(t, entry.hasPending())
	}
	require.ErrorIs(t, entry.svc.RefreshNode(t.Context(), "a"), search.ErrIndexMemoryBudgetExceeded, "the budget did not refuse the node")
	require.ErrorIs(t, entry.svc.RefreshEdge(t.Context(), "r"), search.ErrIndexMemoryBudgetExceeded, "the budget did not refuse the relationship")
}
