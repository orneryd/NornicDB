package search

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestStoredRefreshDoesNotWaitForBuildPayloadBudget(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := newNodeSnapshotGateEngine(t)
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine, svc)
	svc.buildWrites.mu.Lock()
	svc.buildWrites.headroom = 1024
	svc.buildWrites.mu.Unlock()
	node := buildWriteNode("nornic:large-stored", "lateststoredterm", []float32{1, 0, 0})
	node.ChunkEmbeddings = [][]float32{make([]float32, 4096)}
	node.ChunkEmbeddings[0][0] = 1
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	requireReturnsDuringBuild(t, "stored refresh larger than the build payload budget", func() error {
		return svc.RefreshNode(t.Context(), node.ID)
	})
	svc.buildWrites.mu.Lock()
	require.Empty(t, svc.buildWrites.writes)
	require.Len(t, svc.buildWrites.stored, 1)
	for _, write := range svc.buildWrites.stored {
		require.Nil(t, write.node, "a committed refresh retains its identity, never its vector body")
		require.Nil(t, write.edge)
	}
	svc.buildWrites.mu.Unlock()
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, []string{string(node.ID)}, buildWriteSearchIDs(t, svc, "lateststoredterm"))
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(node.ID), "v"), []float32{1, 0, 0})
}

// Thousands of updates of the same stored identity retain one queue entry and
// one reservation rather than one vector copy and predecessor per update.
func TestStoredBuildRefreshCoalescesAcceptedUpdates(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := newNodeSnapshotGateEngine(t)
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine, svc)
	node := buildWriteNode("nornic:repeated", "oldstoredterm", []float32{1, 0, 0})
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	for range 1000 {
		require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	}
	node.Properties["text"] = "laststoredterm"
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	svc.buildWrites.mu.Lock()
	require.Len(t, svc.buildWrites.stored, 1)
	require.Less(t, svc.buildWrites.bytes, 1024)
	svc.buildWrites.mu.Unlock()
	svc.nodeMutationMu.Lock()
	require.Empty(t, svc.mutationReservations.links)
	require.Len(t, svc.nodeMutations.pending, 1)
	svc.nodeMutationMu.Unlock()
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, []string{string(node.ID)}, buildWriteSearchIDs(t, svc, "laststoredterm"))
	require.Empty(t, buildWriteSearchIDs(t, svc, "oldstoredterm"))
}

func TestStoredBuildRefreshOrdersAfterSettingsAndPayload(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := newNodeSnapshotGateEngine(t)
	svc := NewService(engine, 3, nil)
	svc.FixVectorDimensions()
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine, svc)
	node := buildWriteNode("nornic:ordered", "orderedstoredterm", []float32{1, 0, 0})
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	svc.SetIndexFlags(false, false)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	engine.open()
	require.NoError(t, <-built)
	require.Zero(t, svc.FulltextDocCount(), "coalescing must move the refresh behind the flag change")
	require.Zero(t, svc.EmbeddingCount())
}

type storedRefreshFailureEngine struct {
	*nodeSnapshotGateEngine
	fail atomic.Bool
}

func (e *storedRefreshFailureEngine) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if e.fail.Load() {
		return nil, errors.New("stored refresh read failed")
	}
	return e.nodeSnapshotGateEngine.GetNode(ctx, id)
}

func TestStoredBuildRefreshDeferredFailureRetainsRetryOwnership(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := &storedRefreshFailureEngine{nodeSnapshotGateEngine: newNodeSnapshotGateEngine(t)}
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	retries := make(chan RefreshRetry, 1)
	svc.SetRefreshRetryOwner(func(work RefreshRetry, err error) {
		require.ErrorContains(t, err, "stored refresh read failed")
		require.True(t, svc.buildMu.TryLock(), "retry ownership is delivered after the build lock is released")
		svc.buildMu.Unlock()
		retries <- work
	})
	built := startGatedBuild(t, engine.nodeSnapshotGateEngine, svc)
	node := buildWriteNode("nornic:retry", "retrystoredterm", []float32{1, 0, 0})
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	engine.fail.Store(true)
	engine.open()
	require.ErrorContains(t, <-built, "stored refresh read failed")
	work := <-retries
	require.True(t, work.Current(), "a failed deferred read must not complete its reservation")
	engine.fail.Store(false)
	require.NoError(t, svc.RefreshNodeWithMutation(t.Context(), work.Node))
	require.True(t, work.Retired())
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Equal(t, []string{string(node.ID)}, buildWriteSearchIDs(t, svc, "retrystoredterm"))
}

func TestStoredBuildRefreshFailedNewerReadKeepsQueuedPredecessor(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := &storedRefreshFailureEngine{nodeSnapshotGateEngine: newNodeSnapshotGateEngine(t)}
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine.nodeSnapshotGateEngine, svc)
	node := buildWriteNode("nornic:predecessor", "predecessorterm", []float32{1, 0, 0})
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	engine.fail.Store(true)
	require.ErrorContains(t, svc.RefreshNode(t.Context(), node.ID), "stored refresh read failed")
	engine.fail.Store(false)
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, []string{string(node.ID)}, buildWriteSearchIDs(t, svc, "predecessorterm"))
}

func TestStoredBuildRefreshDeleteRecreateUsesNewestImage(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := newNodeSnapshotGateEngine(t)
	buildWriteEdgeEndpoints(t, engine)
	svc := NewService(engine, 3, nil)
	svc.EnableRelationshipSearch(nil)
	svc.FixVectorDimensions()
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine, svc)
	id := storage.NodeID("nornic:incarnation")
	_, err := engine.CreateNode(t.Context(), buildWriteNode(string(id), "removedstoredterm", []float32{1, 0, 0}))
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), id))
	require.NoError(t, engine.DeleteNode(t.Context(), id))
	require.NoError(t, svc.RefreshNode(t.Context(), id))
	_, err = engine.CreateNode(t.Context(), buildWriteNode(string(id), "recreatedstoredterm", []float32{0, 1, 0}))
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), id))
	edge := &storage.Edge{ID: "nornic:incarnation-edge", StartNode: "nornic:s", EndNode: "nornic:e", Type: "REL", Properties: map[string]any{"v": []float32{1, 0, 0}, "note": "oldrelationshipterm"}}
	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	require.NoError(t, svc.RefreshEdge(t.Context(), edge.ID))
	require.NoError(t, engine.DeleteEdge(t.Context(), edge.ID))
	require.NoError(t, svc.RefreshEdge(t.Context(), edge.ID))
	edge.Properties["v"] = []float32{0, 1, 0}
	edge.Properties["note"] = "newrelationshipterm"
	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	require.NoError(t, svc.RefreshEdge(t.Context(), edge.ID))
	svc.buildWrites.mu.Lock()
	require.Len(t, svc.buildWrites.stored, 2)
	require.Empty(t, svc.buildWrites.writes, "relationship text does not retain a second payload queue")
	svc.buildWrites.mu.Unlock()
	engine.open()
	require.NoError(t, <-built)
	require.Equal(t, []string{string(id)}, buildWriteSearchIDs(t, svc, "recreatedstoredterm"))
	require.Empty(t, buildWriteSearchIDs(t, svc, "removedstoredterm"))
	requireBuildWriteVector(t, svc, nodeNamedVectorKey(string(id), "v"), []float32{0, 1, 0})
	svc.mu.RLock()
	value := append([]float32(nil), svc.edgePropVector[string(edge.ID)]["v"]...)
	svc.mu.RUnlock()
	require.Equal(t, []float32{0, 1, 0}, value)
	rs := svc.relationshipSearch()
	rs.mu.Lock()
	text, exists := rs.fulltext.GetDocument(string(edge.ID))
	rs.mu.Unlock()
	require.True(t, exists)
	require.Contains(t, text, "newrelationshipterm")
	require.NotContains(t, text, "oldrelationshipterm")
	svc.buildWrites.mu.Lock()
	require.Nil(t, svc.buildWrites.stored, "draining releases peak identity-map storage")
	svc.buildWrites.mu.Unlock()
}

type storedRefreshTemporalEngine struct{ *nodeSnapshotGateEngine }

func (e *storedRefreshTemporalEngine) IsCurrentTemporalNode(ctx context.Context, node *storage.Node, at time.Time) (bool, error) {
	return node.Properties["current"] == true, ctx.Err()
}

func TestStoredBuildRefreshUsesLatestTemporalEligibility(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := &storedRefreshTemporalEngine{newNodeSnapshotGateEngine(t)}
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	built := startGatedBuild(t, engine.nodeSnapshotGateEngine, svc)
	node := buildWriteNode("nornic:temporal", "expiredstoredterm", []float32{1, 0, 0})
	node.Properties["current"] = true
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	// A later storage publication can precede delivery of its notification.
	// The deferred reader must not attach the old decision to this new image.
	node.Properties["current"] = false
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
	engine.open()
	require.NoError(t, <-built)
	require.Zero(t, svc.FulltextDocCount())
	require.Zero(t, svc.EmbeddingCount())
}

type storedFinalDrainGateEngine struct {
	*nodeSnapshotGateEngine
	armed            atomic.Bool
	entered, release chan struct{}
	once             sync.Once
}

func (e *storedFinalDrainGateEngine) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == "nornic:first-final" && e.armed.Load() {
		e.once.Do(func() { close(e.entered) })
		select {
		case <-e.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return e.nodeSnapshotGateEngine.GetNode(ctx, id)
}

func TestStoredRefreshDoesNotWaitForFinalBuildDrain(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	engine := &storedFinalDrainGateEngine{nodeSnapshotGateEngine: newNodeSnapshotGateEngine(t), entered: make(chan struct{}), release: make(chan struct{})}
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	t.Cleanup(engine.open)
	var release sync.Once
	unblock := func() { release.Do(func() { close(engine.release) }) }
	t.Cleanup(unblock)
	built := startGatedBuild(t, engine.nodeSnapshotGateEngine, svc)
	svc.orderWithBuildEnd(func() {})
	for _, id := range []string{"nornic:first-final", "nornic:second-final"} {
		_, err := engine.CreateNode(t.Context(), buildWriteNode(id, "finaldrainterm", []float32{1, 0, 0}))
		require.NoError(t, err)
	}
	require.NoError(t, svc.RefreshNode(t.Context(), "nornic:first-final"))
	engine.armed.Store(true)
	engine.open()
	select {
	case <-engine.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the build never reached its final stored refresh")
	}
	requireReturnsDuringBuild(t, "a committed refresh during final catch-up", func() error { return svc.RefreshNode(t.Context(), "nornic:second-final") })
	unblock()
	require.NoError(t, <-built)
	require.ElementsMatch(t, []string{"nornic:first-final", "nornic:second-final"}, buildWriteSearchIDs(t, svc, "finaldrainterm"))
}
