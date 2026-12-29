package storage

import (
	"context"
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestSnapshotOverlayVersionedBodyCaches(t *testing.T) {
	b := snapshotOverlayFixture(t)
	require.NoError(t, b.FlushWriteBehind(context.Background()))
	_, err := b.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	_, err = b.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: "test:a"})
	require.NoError(t, err)
	edgeGen := b.edgeCacheGen.current()
	view, err := b.captureReadView(t.Context(), nil)
	require.NoError(t, err)
	defer view.Close()

	writer, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, writer.SetNamespace("test"))
	require.NoError(t, writer.SetImplicit(true))
	require.NoError(t, writer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:a", Labels: []string{"Live"}, Properties: map[string]any{"v": int64(4)}}, Policy: ClientNodeEdits}))
	require.NoError(t, writer.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "REL", Properties: map[string]any{"v": int64(4)}}}))
	require.NoError(t, writer.Commit())
	require.NoError(t, b.FlushWriteBehind(context.Background()))
	// Warm the newer bodies before asking the pinned view for its old records.
	current, err := b.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	require.Equal(t, int64(4), current.Properties["v"])
	edges, err := b.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: "test:a"})
	require.NoError(t, err)
	require.Equal(t, int64(4), edges[0].Properties["v"])

	item, err := view.txn.Get(nodeKey("test:a"))
	require.NoError(t, err)
	old, err := b.readNodeItemInTxn(view.txn, item, "test:a", nodeItemFullEmbeddings, nodeBodyCacheAdmit, false, nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), old.Properties["v"])
	edge, err := b.readIndexedEdgeInTxn(view.txn, new(badger.PointReader), "test:r", edgeGen, 0)
	require.NoError(t, err)
	require.Equal(t, int64(2), edge.Properties["v"])
	// The older read must not refill the current unversioned cache with old data.
	edges, err = b.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: "test:a"})
	require.NoError(t, err)
	require.Equal(t, int64(4), edges[0].Properties["v"])
}

func TestAdjacencyLargePopulationPreservesResidentBodies(t *testing.T) {
	engine := newTestEngine(t)
	ctx := t.Context()
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	keep := &Edge{ID: "test:keep", Type: "R", StartNode: "test:a", EndNode: "test:b", Properties: map[string]any{"v": int64(1)}}
	scanned := &Edge{ID: "test:scan", Type: "R", StartNode: "test:b", EndNode: "test:c", Properties: map[string]any{"v": int64(2)}}
	for _, edge := range []*Edge{keep, scanned} {
		require.NoError(t, engine.CreateEdge(ctx, edge))
	}
	engine.cacheInvalidateEdges()
	engine.edgeCacheMaxItems = 1
	resident, err := engine.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: keep.StartNode, Direction: AdjacentOutgoing})
	require.NoError(t, err)
	require.Len(t, resident, 1)
	_, cached := engine.cacheLoadEdge(keep.ID)
	require.True(t, cached)
	result, err := engine.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: scanned.StartNode, Direction: AdjacentOutgoing, EstimatedPopulation: 10})
	require.NoError(t, err)
	require.Len(t, result, 1)
	require.Equal(t, scanned.ID, result[0].ID)
	require.Equal(t, scanned.Properties, result[0].Properties)
	_, cached = engine.cacheLoadEdge(scanned.ID)
	require.False(t, cached)
	_, cached = engine.cacheLoadEdge(keep.ID)
	require.True(t, cached)
}

func TestSnapshotOverlayBodyCacheHydratesSidecarsAtReadPoint(t *testing.T) {
	b := snapshotOverlayFixture(t)
	require.NoError(t, b.FlushWriteBehind(context.Background()))
	node, err := b.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	view, err := b.captureReadView(t.Context(), nil)
	require.NoError(t, err)
	defer view.Close()
	node.ChunkEmbeddings = [][]float32{{1, 2}}
	node.EmbedMeta = map[string]any{"status": "new", "chunk_count": 1}
	require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), node))
	current, err := b.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	require.NotEmpty(t, current.ChunkEmbeddings)
	require.Equal(t, "new", current.EmbedMeta["status"])
	item, err := view.txn.Get(nodeKey("test:a"))
	require.NoError(t, err)
	old, err := b.readNodeItemInTxn(view.txn, item, "test:a", nodeItemFullEmbeddings, nodeBodyCacheAdmit, false, nil)
	require.NoError(t, err)
	require.Empty(t, old.ChunkEmbeddings)
	require.Empty(t, old.EmbedMeta)
}

func TestSnapshotOverlayProjectionDoesNotHydrateCachedVectors(t *testing.T) {
	b, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), LowMemory: true}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, b.Close()) })
	vector := make([]float32, 20_000)
	for i := range vector {
		vector[i] = float32(i) / 3
	}
	_, err = b.CreateNode(t.Context(), &Node{ID: "test:vector", Properties: map[string]any{"v": int64(1)}, ChunkEmbeddings: [][]float32{vector}})
	require.NoError(t, err)
	b.nodeCacheMu.Lock()
	delete(b.nodeCache, "test:vector")
	b.nodeCacheMu.Unlock()
	light, err := b.GetNodeWithoutEmbeddings(t.Context(), "test:vector")
	require.NoError(t, err)
	require.True(t, light.RuntimeMetadata().EmbeddingsStoredSeparately)
	full, err := b.GetNode(t.Context(), "test:vector")
	require.NoError(t, err)
	require.NotEmpty(t, full.ChunkEmbeddings)
	require.False(t, full.RuntimeMetadata().EmbeddingsStoredSeparately)
	projected, err := b.GetNodeProjected(t.Context(), "test:vector", []string{"v"})
	require.NoError(t, err)
	require.Empty(t, projected.ChunkEmbeddings)
	require.Equal(t, int64(1), projected.Properties["v"])
}
