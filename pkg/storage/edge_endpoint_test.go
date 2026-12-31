package storage

import (
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestTypedRelationshipEndpoints(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := NewNamespacedEngine(db, "test")
	for _, id := range []NodeID{"a", "b", "c", "x:y"} {
		_, err := g.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	for _, id := range []EdgeID{"x:y", "y"} {
		require.NoError(t, g.CreateEdge(ctx, &Edge{ID: id, StartNode: "a", EndNode: "b", Type: "OBSERVED"}))
	}
	first, second := EdgeEndpointID("x:y"), EdgeEndpointID("y")
	for _, edge := range []*Edge{
		{ID: "one", StartNode: first, EndNode: second, Type: "NEXT"},
		{ID: "two", StartNode: "c", EndNode: first, Type: "SOURCE"},
		{ID: "three", StartNode: second, EndNode: "a", Type: "SUPPORTS"},
	} {
		require.NoError(t, g.CreateEdge(ctx, edge))
		got, err := g.GetEdge(ctx, edge.ID)
		require.NoError(t, err)
		require.Equal(t, edge.StartNode, got.StartNode)
		require.Equal(t, edge.EndNode, got.EndNode)
		found, err := g.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: edge.StartNode, Types: []string{edge.Type}})
		require.NoError(t, err)
		require.Len(t, found, 1)
		require.Equal(t, edge.ID, found[0].ID)
	}
	_, err := g.GetNode(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = g.CreateNode(ctx, &Node{ID: first})
	require.ErrorIs(t, err, ErrInvalidID)
	require.ErrorIs(t, g.CreateEdge(ctx, &Edge{ID: "bad", StartNode: EdgeEndpointID("a"), EndNode: "b", Type: "F"}), ErrNotFound)
}

func TestRelationshipEndpointTransactionAndReopen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	db, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	for _, id := range []NodeID{"db:a", "db:b"} {
		_, err := tx.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	endpoint := NodeID("db:") + EdgeEndpointID("r")
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "db:r", StartNode: "db:a", EndNode: "db:b", Type: "ORDERED"}))
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "db:link", StartNode: endpoint, EndNode: "db:b", Type: "SOURCE"}))
	require.NoError(t, tx.Commit())
	require.NoError(t, db.Close())
	reopened, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	g := NewNamespacedEngine(reopened, "db")
	edges, err := g.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: EdgeEndpointID("r")})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("link"), edges[0].ID)
	require.Equal(t, EdgeEndpointID("r"), edges[0].StartNode)
	require.Equal(t, NodeID("b"), edges[0].EndNode)
	count, err := g.NodeCount(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
}

func TestRelationshipEndpointCannotBypassAllowedPolicy(t *testing.T) {
	ctx := t.Context()
	db, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, node := range []*Node{
		{ID: "db:a", Labels: []string{"Source"}},
		{ID: "db:b", Labels: []string{"Target"}},
		{ID: "db:c", Labels: []string{"Source"}},
	} {
		_, err := db.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, db.CreateEdge(ctx, &Edge{ID: "db:r", StartNode: "db:a", EndNode: "db:b", Type: "FACT"}))
	require.NoError(t, db.GetSchemaForNamespace("db").AddConstraint(Constraint{
		Name: "only_node_targets", Type: ConstraintPolicy, EntityType: ConstraintEntityRelationship,
		Label: "LINK", SourceLabel: "Source", TargetLabel: "Target", PolicyMode: "ALLOWED",
	}))
	err = db.CreateEdge(ctx, &Edge{ID: "db:link", StartNode: "db:c", EndNode: NodeID("db:") + EdgeEndpointID("r"), Type: "LINK"})
	var violation *ConstraintViolationError
	require.True(t, errors.As(err, &violation), "a relationship endpoint has no Target node label")
	require.Equal(t, ConstraintPolicy, violation.Type)

	tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	err = tx.CreateEdge(ctx, &Edge{ID: "db:transactional-link", StartNode: "db:c", EndNode: NodeID("db:") + EdgeEndpointID("r"), Type: "LINK"})
	if err == nil {
		err = tx.Commit()
	}
	require.ErrorAs(t, err, &violation, "a transactional relationship endpoint cannot bypass ALLOWED")
	require.Equal(t, ConstraintPolicy, violation.Type)
}

func TestRelationshipEndpointCannotBypassPolicyAtConstraintCreation(t *testing.T) {
	ctx := t.Context()
	db, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	for _, node := range []*Node{
		{ID: "db:a", Labels: []string{"Source"}},
		{ID: "db:b", Labels: []string{"Target"}},
	} {
		_, err := db.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, db.CreateEdge(ctx, &Edge{ID: "db:r", StartNode: "db:a", EndNode: "db:b", Type: "FACT"}))
	require.NoError(t, db.CreateEdge(ctx, &Edge{ID: "db:link", StartNode: "db:a", EndNode: NodeID("db:") + EdgeEndpointID("r"), Type: "LINK"}))
	constraint := Constraint{Name: "only_node_targets", Type: ConstraintPolicy, EntityType: ConstraintEntityRelationship,
		Label: "LINK", SourceLabel: "Source", TargetLabel: "Target", PolicyMode: "ALLOWED"}
	err = ValidateConstraintOnCreationForEngine(ctx, db, constraint)
	var violation *ConstraintViolationError
	require.ErrorAs(t, err, &violation, "an existing typed endpoint cannot satisfy a node-label policy")
	require.Equal(t, ConstraintPolicy, violation.Type)
}

func TestHistoricalRelationshipEndpoints(t *testing.T) {
	db := newTestEngine(t)
	t1, t2 := historicalVersion(1, 1), historicalVersion(2, 2)
	for _, id := range []NodeID{"db:a", "db:b"} {
		historicalPutNode(t, db, &Node{ID: id}, t1, t1)
	}
	historicalPutEdge(t, db, &Edge{ID: "db:r", StartNode: "db:a", EndNode: "db:b", Type: "ORDERED"}, t1, t1)
	endpoint := NodeID("db:") + EdgeEndpointID("r")
	historicalPutEdge(t, db, &Edge{ID: "db:s", StartNode: endpoint, EndNode: "db:b", Type: "NEXT"}, t2, t2)
	before := historicalOpen(t, db, historicalCutoff(t1))
	_, err := before.GetEdge(t.Context(), "db:s")
	require.ErrorIs(t, err, ErrNotFound)
	after := historicalOpen(t, db, historicalCutoff(t2))
	edges, err := after.ReadAdjacentEdges(t.Context(), AdjacentEdgeRead{Node: endpoint})
	require.NoError(t, err)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("db:s"), edges[0].ID)
}

func TestRelationshipEndpointDeletionIntegrity(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := NewNamespacedEngine(db, "db")
	for _, id := range []NodeID{"a", "b", "c"} {
		_, err := g.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "CLAIM"}))
	require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "link", StartNode: "c", EndNode: EdgeEndpointID("r"), Type: "REF"}))
	require.ErrorIs(t, g.DeleteEdge(ctx, "r"), ErrRelationshipReferenced)
	require.ErrorIs(t, g.DeleteNode(ctx, "a"), ErrRelationshipReferenced)
	tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.ErrorIs(t, tx.DeleteEdge(ctx, "db:r"), ErrRelationshipReferenced)
	require.NoError(t, tx.Rollback())
	tx, err = db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.DeleteGraphNode(ctx, "db:a", CascadeEdges))
	require.ErrorIs(t, tx.Commit(), ErrRelationshipReferenced)
	_, err = g.GetEdge(ctx, "r")
	require.NoError(t, err)
	require.NoError(t, g.DeleteEdge(ctx, "link"))
	require.NoError(t, g.DeleteEdge(ctx, "r"))
	require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "r", StartNode: "b", EndNode: "c", Type: "NEW"}))
	edges, err := g.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: EdgeEndpointID("r"), Direction: AdjacentBoth})
	require.NoError(t, err)
	require.Empty(t, edges)
}

func TestRelationshipEndpointTransactionMutations(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := NewNamespacedEngine(db, "db")
	for _, id := range []NodeID{"a", "b", "c"} {
		_, err := g.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "CLAIM"}))
	require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "link", StartNode: "c", EndNode: "a", Type: "REF"}))
	count := CountStoreReadRequest{Kind: CountStoreRelationshipsByType}
	plain, err := g.ReadCountStore(ctx, count)
	require.NoError(t, err)
	require.True(t, plain.DescribesRows)
	edge, err := g.GetEdge(ctx, "link")
	require.NoError(t, err)
	edge.EndNode = EdgeEndpointID("r")
	require.NoError(t, g.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}))
	typed, err := g.ReadCountStore(ctx, count)
	require.NoError(t, err)
	// Retargeting preserves the raw edge count, but only the original
	// CLAIM still connects two nodes. The sparse correction certifies it.
	raw, err := g.EdgeCount(ctx)
	require.NoError(t, err)
	require.Equal(t, int64(2), plain.Count)
	require.Equal(t, plain.Count, raw)
	require.True(t, typed.DescribesRows)
	require.Equal(t, int64(1), typed.Count)
	tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.DeleteEdge(ctx, "db:link"))
	require.NoError(t, tx.DeleteEdge(ctx, "db:r"))
	require.NoError(t, tx.Commit())
	_, err = g.GetEdge(ctx, "r")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestRelationshipEndpointIdentity(t *testing.T) {
	require.Empty(t, EdgeEndpointID(""))
	for _, key := range []NodeID{"", "r", "db:e", edgeEndpointTag} {
		_, ok := ParseEdgeEndpointID(key)
		require.False(t, ok)
	}
	id, ok := ParseEdgeEndpointID(EdgeEndpointID("report:14/5"))
	require.True(t, ok)
	require.Equal(t, EdgeID("report:14/5"), id)
}

func TestRelationshipEndpointBulkDependencies(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := NewNamespacedEngine(db, "db")
	for _, id := range []NodeID{"a", "b"} {
		_, err := g.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	fact := &Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "FACT"}
	link := &Edge{ID: "s", StartNode: "a", EndNode: EdgeEndpointID("r"), Type: "NEXT"}
	require.ErrorIs(t, g.BulkCreateEdges(ctx, []*Edge{link, fact}), ErrNotFound)
	_, err := g.GetEdge(ctx, "r")
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, g.BulkCreateEdges(ctx, []*Edge{fact, link}))
	got, err := g.GetEdge(ctx, "s")
	require.NoError(t, err)
	require.Equal(t, link.EndNode, got.EndNode)
}
