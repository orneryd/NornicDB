package search

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const guidedEnv = "NORNICDB_EXPERIMENTAL_GUIDED_TRAVERSAL_ENABLED"

func TestGuidedPairCountsDistinctBridges(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	base := storage.NewMemoryEngine()
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	store := storage.NewNamespacedEngine(base, "test")
	for _, id := range []storage.NodeID{"start", "deadEnd", "bridge", "target"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id})
		require.NoError(t, err)
	}
	valid := map[string]any{"validFrom": int64(1), "validTo": int64(2)}
	for _, edge := range []*storage.Edge{
		{ID: "first", StartNode: "start", EndNode: "deadEnd", Type: "CITES", Properties: valid},
		{ID: "second", StartNode: "start", EndNode: "deadEnd", Type: "CITES", Properties: valid},
		{ID: "third", StartNode: "start", EndNode: "bridge", Type: "CITES", Properties: valid},
		{ID: "support", StartNode: "bridge", EndNode: "target", Type: "NEXT", Properties: valid},
	} {
		require.NoError(t, store.CreateEdge(t.Context(), edge))
	}
	hits := []SearchResult{
		{ID: "first", Relationship: &storage.Edge{ID: "first"}},
		{ID: "second", Relationship: &storage.Edge{ID: "second"}},
		{ID: "third", Relationship: &storage.Edge{ID: "third"}},
		{ID: "target"},
	}
	g, err := ParseGuidedTraversal(map[string]any{
		"startId": "start", "firstType": "CITES", "type": "NEXT", "asOf": 1, "width": 2,
	}, 2)
	require.NoError(t, err)
	walk := &countingWalk{Engine: store}
	got, err := g.selectPath(t.Context(), walk, hits, nil, 60)
	require.NoError(t, err)
	require.Equal(t, hits[2:], got)
	require.Equal(t, 3, walk.expansions, "the start and two distinct bridges")
}

func TestGuidedTraversalOptions(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	for _, bad := range []map[string]any{{}, {"type": 1}, {"asOf": "?"}, {"width": 33}, {"pool": 101}, {"pool": 2.5}, {"fields": 1}, {"wrong": 1}, {"type": "A", "asOf": 1, "firstType": "B"}, {"direction": "sideways"}, {"maxDepth": 17}, {"maxDepth": 1, "type": "A", "asOf": 1}} {
		_, err := ParseGuidedTraversal(bad, 2)
		require.Error(t, err)
	}
	m := map[string]any{"type": "A", "asOf": 1, "pool": 3, "fields": true}
	for _, bad := range []int{-1, 1, 4} {
		_, err := ParseGuidedTraversal(m, bad)
		require.Error(t, err)
	}
	g, err := ParseGuidedTraversal(m, 2)
	require.NoError(t, err)
	require.True(t, g.fields)
	base := storage.NewMemoryEngine()
	store := storage.NewNamespacedEngine(base, "test")
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	hits := []SearchResult{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	for i, h := range hits {
		v := []float32{float32(i), 1}
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(h.ID), NamedEmbeddings: map[string][]float32{"title": v, "body": v}})
		require.NoError(t, err)
	}
	for _, h := range []string{"a", "b", "c"} {
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(h), StartNode: "c", EndNode: storage.NodeID(h), Type: "A", Properties: map[string]any{"validFrom": int64(1), "validTo": int64(2)}}))
	}
	got, err := g.selectPath(t.Context(), store, hits, []float32{1, 0}, 0)
	require.NoError(t, err)
	require.Equal(t, []SearchResult{hits[2], hits[1]}, got)
	require.Equal(t, "a", hits[0].ID)
	_, err = g.selectPath(t.Context(), store, hits, []float32{1}, 60)
	require.Error(t, err)
	g.fields = false
	g.width = 1
	got, err = g.selectPath(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Empty(t, got)
	g.width = 3
	g.limit = 3
	got, err = g.selectPath(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Equal(t, []SearchResult{hits[2], hits[0], hits[1]}, got)
	g.start = "absent"
	got, err = g.selectPath(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Empty(t, got)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = g.selectPath(ctx, store, hits, nil, 60)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, g.visit(ctx, store, "c", "A", func(storage.NodeID, storage.EdgeID) {}), context.Canceled)
	require.ErrorIs(t, guidedFields(t.Context(), store, []SearchResult{{ID: "missing"}}, []float32{1, 0}, 60, nil), storage.ErrNotFound)
}
