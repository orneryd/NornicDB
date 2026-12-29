package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAdjacencyWindowPreservesScopeDirectionAndOrder(t *testing.T) {
	b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	b.writeBehind.Close()
	for _, scope := range []string{"test", "other"} {
		store := NewNamespacedEngine(b, scope)
		for _, id := range []NodeID{"a", "b", "c"} {
			_, err := store.CreateNode(t.Context(), &Node{ID: id})
			require.NoError(t, err)
		}
		for _, edge := range []*Edge{
			{ID: "ab", StartNode: "a", EndNode: "b", Type: "R", Properties: map[string]any{"cost": int64(17)}},
			{ID: "ac", StartNode: "a", EndNode: "c", Type: "R"},
			{ID: "cb", StartNode: "c", EndNode: "b", Type: "R"},
			{ID: "bc", StartNode: "b", EndNode: "c", Type: "OTHER"},
		} {
			require.NoError(t, store.CreateEdge(t.Context(), edge))
		}
	}
	store := NewNamespacedEngine(b, "test")
	ctx := t.Context()
	ids := []NodeID{"b", "missing", "a", "c", "a"}
	for _, headers := range []bool{false, true} {
		for _, direction := range []AdjacentEdgeDirection{AdjacentOutgoing, AdjacentIncoming} {
			b.invalidateCachesAfterRestore()
			req := AdjacentEdgeRead{Direction: direction, Types: []string{"R"}, Headers: headers}
			batch, err := ReadAdjacencyWindow(ctx, store, req, ids, 1<<20)
			require.NoError(t, err)
			require.Len(t, batch, len(ids))
			for i, id := range ids {
				req.Node = id
				edges, err := store.ReadAdjacentEdges(ctx, req)
				require.NoError(t, err)
				require.Equal(t, edges, batch[i])
				for _, edge := range batch[i] {
					require.Equal(t, "test", edge.Database)
					if headers {
						require.Empty(t, edge.Properties)
					}
				}
			}
		}
	}

	req := AdjacentEdgeRead{Direction: AdjacentOutgoing, Types: []string{"R"}}
	for run, estimate := range []int{b.edgeCacheMaxItems + 1, 0, 0} {
		if run < 2 {
			b.invalidateCachesAfterRestore()
		}
		req.EstimatedPopulation = estimate
		edges, err := ReadAdjacencyWindow(ctx, store, req, []NodeID{"a"}, 1<<20)
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Len(t, edges[0], 2)
		var seenCost bool
		for _, edge := range edges[0] {
			require.Equal(t, "test", edge.Database)
			require.Equal(t, NodeID("a"), edge.StartNode)
			if edge.ID == EdgeID("ab") {
				require.Equal(t, int64(17), edge.Properties["cost"])
				seenCost = true
			}
		}
		require.True(t, seenCost)
		physical, err := b.GetEdge(ctx, "test:ab")
		require.NoError(t, err)
		require.Equal(t, EdgeID("test:ab"), physical.ID)
		require.Equal(t, NodeID("test:a"), physical.StartNode)
		require.Equal(t, NodeID("test:b"), physical.EndNode)
	}
	batch, err := ReadAdjacencyWindow(ctx, store, req, []NodeID{"a", "c"}, 1)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.Len(t, batch[0], 2)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	batch, err = ReadAdjacencyWindow(canceled, store, req, ids, 1<<20)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, batch)

	decorated := NewNamespacedEngine(&adjacencyOverrideDecorator{BadgerEngine: b}, "test")
	batch, err = ReadAdjacencyWindow(ctx, decorated, req, ids, 1<<20)
	require.NoError(t, err)
	require.Nil(t, batch)
}

func TestAdjacencyWindowLeavesPendingWritesWithSingleSourceOwner(t *testing.T) {
	b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	ctx := t.Context()
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := b.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	bufferedWrite(t, b, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:pending", StartNode: "test:a", EndNode: "test:b", Type: "R"})
	})
	require.Positive(t, b.writeBehind.PendingOps())
	store := NewNamespacedEngine(b, "test")
	req := AdjacentEdgeRead{Direction: AdjacentOutgoing}
	batch, err := ReadAdjacencyWindow(ctx, store, req, []NodeID{"a", "b"}, 4096)
	require.NoError(t, err)
	require.Nil(t, batch)

	req.Node = "a"
	edges, err := store.ReadAdjacentEdges(ctx, req)
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("pending"), edges[0].ID)
}

func TestAdjacencyHeaderWindowDefersToVisibilityPolicy(t *testing.T) {
	b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	b.writeBehind.Close()
	store := NewNamespacedEngine(b, "test")
	seedRelDatabase(t, store, relEdge("link", "x", "y", "R", nil))
	ctx := t.Context()
	request := AdjacentEdgeRead{Direction: AdjacentOutgoing, Types: []string{"R"}, Headers: true}

	require.NoError(t, b.SetManualSuppression(ctx, StoredEntityEdgeKind, "test:link", true))
	window, err := ReadAdjacencyWindow(ctx, store, request, []NodeID{"x"}, 1<<20)
	require.NoError(t, err)
	require.Nil(t, window)
	single := request
	single.Node = "x"
	edges, err := store.ReadAdjacentEdges(ctx, single)
	require.NoError(t, err)
	require.Empty(t, edges)

	require.NoError(t, b.SetManualSuppression(ctx, StoredEntityEdgeKind, "test:link", false))
	window, err = ReadAdjacencyWindow(ctx, store, request, []NodeID{"x"}, 1<<20)
	require.NoError(t, err)
	require.Len(t, window, 1)
	require.Len(t, window[0], 1)
	require.Equal(t, EdgeID("link"), window[0][0].ID)
}
