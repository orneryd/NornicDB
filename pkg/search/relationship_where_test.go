package search

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// RelationshipWhere filters relationship candidates before the limit, with
// both endpoints (nil when not visible), and ranks every relationship so an
// admitted one ranked behind many rejected ones isn't cut.
func TestSearchRelationshipsWhereFiltersBeforeLimit(t *testing.T) {
	ctx := context.Background()
	engine := relationshipTestEngine(t)
	for i := 0; i < 80; i++ {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("x%02d", i)), StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "zephyrine"}}))
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: "keep", StartNode: "c", EndNode: "a", Type: "CITES", Properties: map[string]any{"reason": "zephyrine with a much longer explanation of the river crossing and its history"}}))
	svc := startRelationshipService(t, engine, nil, nil)

	var seen []string
	fromC := func(_ context.Context, edge *storage.Edge, start, end *storage.Node) (bool, error) {
		seen = append(seen, string(edge.ID))
		return start != nil && start.ID == "c" && end != nil && end.ID == "a", nil
	}
	response, err := svc.SearchRelationships(ctx, "zephyrine", nil, &SearchOptions{Limit: 1, RelationshipWhere: fromC})
	require.NoError(t, err)
	require.Len(t, response.Results, 1)
	require.Equal(t, "keep", response.Results[0].ID)
	require.Greater(t, len(seen), 50, "candidates past the unfiltered depth are checked")

	// Without the filter, the admitted relationship ranks behind the others.
	response, err = svc.SearchRelationships(ctx, "zephyrine", nil, &SearchOptions{Limit: 1})
	require.NoError(t, err)
	require.NotEqual(t, "keep", response.Results[0].ID)

	// An endpoint no longer visible is nil.
	require.NoError(t, engine.DeleteNode(t.Context(), "c"))
	var starts []*storage.Node
	response, err = svc.SearchRelationships(ctx, "zephyrine", nil, &SearchOptions{Limit: 100, RelationshipWhere: func(_ context.Context, edge *storage.Edge, start, end *storage.Node) (bool, error) {
		if edge.ID == "keep" {
			starts = append(starts, start)
		}
		return true, nil
	}})
	require.NoError(t, err)
	if len(starts) > 0 {
		require.Nil(t, starts[0])
	}
}

func TestSearchRelationshipsTypedFilterReads(t *testing.T) {
	ctx := t.Context()
	store := &hitReads{NamespacedEngine: relationshipTestEngine(t).(*storage.NamespacedEngine)}
	// A node with the same local ID must never stand in for r1.
	_, err := store.CreateNode(ctx, &storage.Node{ID: "r1"})
	require.NoError(t, err)
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "connector", StartNode: storage.EdgeEndpointID("r1"), EndNode: storage.EdgeEndpointID("r2"), Type: "LINK", Properties: map[string]any{"note": "iridescent"}}))
	svc := startRelationshipService(t, store, nil, nil)
	opts := &SearchOptions{Limit: 1, RelationshipWhere: func(_ context.Context, _ *storage.Edge, start, end *storage.Node) (bool, error) {
		require.Nil(t, start)
		require.Nil(t, end)
		return true, nil
	}}
	opts.RelationshipEndpointWhere = func(_ context.Context, edge *storage.Edge, start, end any) (bool, error) {
		require.Equal(t, storage.EdgeID("connector"), edge.ID)
		require.Equal(t, storage.EdgeID("r1"), start.(*storage.Edge).ID)
		require.Equal(t, storage.EdgeID("r2"), end.(*storage.Edge).ID)
		return false, nil
	}
	result, err := svc.SearchRelationships(ctx, "iridescent", nil, opts)
	require.NoError(t, err)
	require.Empty(t, result.Results, "both callbacks must admit the hit")
	store.mu.Lock()
	store.armed = true
	store.fail = 3 // candidate, start, then end
	store.mu.Unlock()
	result, err = svc.SearchRelationships(ctx, "iridescent", nil, opts)
	require.ErrorIs(t, err, errTestHitRead)
	require.True(t, IsHitReadError(err))
	require.Nil(t, result)
	store.mu.Lock()
	store.gone = "r1"
	store.mu.Unlock()
	opts.RelationshipEndpointWhere = func(_ context.Context, _ *storage.Edge, start, end any) (bool, error) {
		require.Nil(t, start)
		require.Equal(t, storage.EdgeID("r2"), end.(*storage.Edge).ID)
		return false, errTestHitRead
	}
	result, err = svc.SearchRelationships(ctx, "iridescent", nil, opts)
	require.ErrorIs(t, err, ErrFilterEvaluation)
	require.ErrorIs(t, err, errTestHitRead)
	require.Nil(t, result)
}
