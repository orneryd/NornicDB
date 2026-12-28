package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointDeleteConflict(t *testing.T) {
	for _, tc := range []struct {
		name              string
		cascade, buffered bool
	}{{"edge", false, false}, {"cascade", true, false}, {"buffered-edge", false, true}, {"buffered-cascade", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db := newReadSnapshotTestEngine(t, tc.buffered)
			g := NewNamespacedEngine(db, "db")
			for _, id := range []NodeID{"a", "b", "c"} {
				_, err := g.CreateNode(ctx, &Node{ID: id})
				require.NoError(t, err)
			}
			require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "r", StartNode: "a", EndNode: "b", Type: "CLAIM"}))
			tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			if tc.cascade {
				require.NoError(t, tx.DeleteGraphNode(ctx, "db:a", CascadeEdges))
			} else {
				require.NoError(t, tx.DeleteEdge(ctx, "db:r"))
			}
			require.NoError(t, g.CreateEdge(ctx, &Edge{ID: "link", StartNode: "c", EndNode: EdgeEndpointID("r"), Type: "REF"}))
			require.ErrorIs(t, tx.Commit(), ErrConflict)
			for _, id := range []EdgeID{"r", "link"} {
				_, err = g.GetEdge(ctx, id)
				require.NoError(t, err)
			}
		})
	}
}

func TestRelationshipEndpointSelfDelete(t *testing.T) {
	ctx := t.Context()
	db := newReadSnapshotTestEngine(t, false)
	g := NewNamespacedEngine(db, "db")
	for _, id := range []NodeID{"a", "b"} {
		_, err := g.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	for _, id := range []EdgeID{"direct", "transaction"} {
		edge := &Edge{ID: id, StartNode: "a", EndNode: "b", Type: "FACT"}
		require.NoError(t, g.CreateEdge(ctx, edge))
		edge.EndNode = EdgeEndpointID(id)
		require.NoError(t, g.UpdateEdge(ctx, EdgeUpdateRequest{After: edge}))
		if id == "direct" {
			require.NoError(t, g.DeleteEdge(ctx, id))
		} else {
			tx, err := db.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			require.NoError(t, tx.DeleteEdge(ctx, "db:"+id))
			require.NoError(t, tx.Commit())
		}
		_, err := g.GetEdge(ctx, id)
		require.ErrorIs(t, err, ErrNotFound)
		refs, err := g.ReadAdjacentEdges(ctx, AdjacentEdgeRead{Node: EdgeEndpointID(id), Direction: AdjacentBoth})
		require.NoError(t, err)
		require.Empty(t, refs)
	}
}
