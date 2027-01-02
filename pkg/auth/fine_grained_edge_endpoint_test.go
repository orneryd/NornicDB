package auth

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestFineGrainedRelationshipEndpoints(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := storage.NewNamespacedEngine(db, "db")
	for _, id := range []storage.NodeID{"a", "b", "r"} {
		_, err := g.CreateNode(ctx, &storage.Node{ID: id})
		require.NoError(t, err)
	}
	for _, edge := range []*storage.Edge{
		{ID: "r", StartNode: "a", EndNode: "b", Type: "REPORT"},
		{ID: "step", StartNode: storage.EdgeEndpointID("r"), EndNode: "a", Type: "NEXT"},
		{ID: "nested", StartNode: "b", EndNode: storage.EdgeEndpointID("step"), Type: "NEXT"},
	} {
		require.NoError(t, g.CreateEdge(ctx, edge))
	}
	require.NoError(t, g.GetSchema().RegisterTokens(ctx, nil, []string{"NEXT", "REPORT"}))
	const nodes, rels, create = "graph.node.traverse", "graph.relationship.traverse", "graph.relationship.create"
	policy, err := CompileFineGrainedPolicy([]FineGrainedAction{
		{ID: nodes, ResourceKind: FineGrainedNode},
		{ID: rels, ResourceKind: FineGrainedRelationship},
		{ID: create, ResourceKind: FineGrainedRelationship, Creates: true},
	}, FineGrainedCatalog{
		Definitions: []FineGrainedEntitlement{
			{ID: "nodes", Action: nodes, Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db"}},
			{ID: "steps", Action: rels, Scope: FineGrainedScope{Kind: FineGrainedRelationship, DatabaseID: "db", Types: []string{"NEXT"}}},
			{ID: "reports", Action: rels, Scope: FineGrainedScope{Kind: FineGrainedRelationship, DatabaseID: "db", Types: []string{"REPORT"}}},
			{ID: "create", Action: create, Scope: FineGrainedScope{Kind: FineGrainedRelationship, DatabaseID: "db", Types: []string{"NEXT"}}},
		},
		Assignments: map[string][]string{"limited": {"nodes", "steps", "create"}, "reader": {"nodes", "steps", "reports", "create"}},
	})
	require.NoError(t, err)
	for _, role := range []string{"reader", "limited"} {
		request := &FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(db string) string { return db }}
		view := request.Graph(g, "db")
		next := &storage.Edge{ID: storage.EdgeID(role), StartNode: storage.EdgeEndpointID("step"), EndNode: "b", Type: "NEXT"}
		// The comparison cut can differ from the live graph. Deny a
		// nested link if its underlying relationship is absent at that cut.
		root, err := g.GetEdge(ctx, "nested")
		require.NoError(t, err)
		read := storage.MutationEndpointReader{
			Node: func(id storage.NodeID) (*storage.Node, error) { return g.GetNode(ctx, id) },
			Edge: func(id storage.EdgeID) (*storage.Edge, error) {
				if id == "r" {
					return nil, storage.ErrNotFound
				}
				return g.GetEdge(ctx, id)
			},
		}
		projected, err := ProjectMutationPopulationEdgeAt(ctx, view, root, read)
		require.NoError(t, err)
		require.Nil(t, projected)
		projected, err = ProjectMutationPopulationEdge(ctx, view, root, read.Node)
		require.NoError(t, err)
		require.Nil(t, projected)
		read.Edge = func(id storage.EdgeID) (*storage.Edge, error) { return g.GetEdge(ctx, id) }
		projected, err = ProjectMutationPopulationEdgeAt(ctx, view, root, read)
		require.NoError(t, err)
		require.Equal(t, role == "reader", projected != nil)
		edge, err := view.GetEdge(ctx, "nested")
		if role == "reader" {
			require.NoError(t, err)
			require.Equal(t, storage.EdgeID("nested"), edge.ID)
			require.NoError(t, view.CreateEdge(ctx, next))
			require.NoError(t, view.BulkCreateEdges(ctx, []*storage.Edge{
				{ID: "head", StartNode: "a", EndNode: "b", Type: "NEXT"},
				{ID: "tail", StartNode: storage.EdgeEndpointID("head"), EndNode: "a", Type: "NEXT"},
			}))
		} else {
			require.ErrorIs(t, err, storage.ErrNotFound)
			require.ErrorIs(t, view.CreateEdge(ctx, next), storage.ErrNotFound)
			adjacent, err := view.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: "b"})
			require.NoError(t, err)
			require.Empty(t, adjacent)
		}
	}
}

func TestFineGrainedLinkAdmission(t *testing.T) {
	ctx := t.Context()
	db := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	g := storage.NewNamespacedEngine(db, "db")
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := g.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"N"}})
		require.NoError(t, err)
	}
	require.NoError(t, g.GetSchema().AddConstraint(storage.Constraint{Name: "unique", Type: storage.ConstraintUnique, EntityType: storage.ConstraintEntityRelationship, Label: "NEXT", Properties: []string{"k"}}))
	for _, e := range []*storage.Edge{
		{ID: "hidden", Type: "REPORT", StartNode: "a", EndNode: "b"},
		{ID: "parent", Type: "NEXT", StartNode: "a", EndNode: "b"},
		{ID: "child", Type: "NEXT", StartNode: storage.EdgeEndpointID("hidden"), EndNode: storage.EdgeEndpointID("parent"), Properties: map[string]any{"k": int64(7)}},
	} {
		require.NoError(t, g.CreateEdge(ctx, e))
	}
	var actions []FineGrainedAction
	catalog := FineGrainedCatalog{Assignments: map[string][]string{}}
	for _, id := range []string{"graph.node.traverse", "graph.relationship.traverse", "graph.relationship.create", "graph.relationship.delete", "graph.relationship.property.set", "graph.relationship.property.read", "database.token.property.create"} {
		kind := FineGrainedRelationship
		if id == "graph.node.traverse" {
			kind = FineGrainedNode
		}
		if id == "database.token.property.create" {
			kind = FineGrainedDatabase
		}
		actions = append(actions, FineGrainedAction{ID: id, ResourceKind: kind, Creates: id == "graph.relationship.create", Property: id == "graph.relationship.property.set" || id == "graph.relationship.property.read"})
		for _, role := range []string{"limited", "full"} {
			scope := FineGrainedScope{Kind: kind, DatabaseID: "db"}
			if id == "graph.relationship.traverse" && role == "limited" {
				scope.Types = []string{"NEXT"}
			}
			catalog.Definitions = append(catalog.Definitions, FineGrainedEntitlement{ID: role + id, Action: id, Scope: scope})
			catalog.Assignments[role] = append(catalog.Assignments[role], role+id)
		}
	}
	policy, err := CompileFineGrainedPolicy(actions, catalog)
	require.NoError(t, err)
	for _, role := range []string{"limited", "full"} {
		req := &FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(db string) string { return db }}
		view := req.Graph(g, "db")
		t.Run(role+" counts", func(t *testing.T) {
			n, err := view.EdgeCountByStartLabel(ctx, "N", "NEXT")
			require.NoError(t, err)
			require.Equal(t, int64(1), n)
			n, err = view.EdgeCountByEndLabel(ctx, "N", "NEXT")
			require.NoError(t, err)
			require.Equal(t, int64(1), n)
		})
		t.Run(role+" deletion", func(t *testing.T) {
			err := view.DeleteEdge(ctx, "parent")
			if role == "limited" {
				require.ErrorIs(t, err, ErrFineGrainedForbidden)
			} else {
				require.ErrorIs(t, err, storage.ErrRelationshipReferenced)
			}
		})
		for _, k := range []int64{7, 8} {
			t.Run(role+" constrained", func(t *testing.T) {
				err := view.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(role), Type: "NEXT", StartNode: "a", EndNode: "b", Properties: map[string]any{"k": k}})
				if role == "limited" {
					require.ErrorIs(t, err, ErrFineGrainedForbidden)
				} else if k == 7 {
					require.Error(t, err)
					require.NotErrorIs(t, err, ErrFineGrainedForbidden)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}
}
