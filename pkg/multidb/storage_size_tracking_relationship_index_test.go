package multidb

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestSizeTrackingViewPreservesRelationshipEqualityIndex(t *testing.T) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	const database = "tenant"
	manager, err := NewDatabaseManager(t.Context(), base, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	require.NoError(t, manager.CreateDatabase(t.Context(), DatabaseCreateRequest{Name: database}))
	inner := storage.NewNamespacedEngine(base, database)
	view, err := manager.GetStorage(database)
	require.NoError(t, err)
	lookup, ok := view.(storage.RelationshipPropertyEqualityLookup)
	require.True(t, ok, "a managed database view must preserve the declared relationship index")
	for _, id := range []storage.NodeID{"left", "right"} {
		_, err := view.CreateNode(t.Context(), &storage.Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, view.CreateEdge(t.Context(), &storage.Edge{ID: "target", StartNode: "left", EndNode: "right", Type: "LINK", Properties: map[string]any{"id": "needle"}}))
	constraint := storage.Constraint{Name: "link_id", Type: storage.ConstraintUnique, EntityType: storage.ConstraintEntityRelationship, Label: "LINK", Properties: []string{"id"}}
	require.NoError(t, base.GetSchemaForNamespace(database).AddConstraint(constraint, false))
	require.NoError(t, storage.PrepareRelationshipPropertyEqualityIndexForEngine(t.Context(), inner, constraint))
	edges, handled, err := lookup.LookupEdgesByPropertyEquality(t.Context(), "LINK", []string{"id"}, []interface{}{"needle"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, edges, 1)
	require.Equal(t, storage.EdgeID("target"), edges[0].ID)
}

func TestSizeTrackingViewDeclinesUnsupportedRelationshipIndex(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	view := newSizeTrackingEngine(base, nil, "tenant")
	lookup, ok := view.(storage.RelationshipPropertyEqualityLookup)
	require.True(t, ok)
	edges, handled, err := lookup.LookupEdgesByPropertyEquality(t.Context(), "LINK", []string{"id"}, []interface{}{"needle"})
	require.NoError(t, err)
	require.False(t, handled)
	require.Empty(t, edges)
}
