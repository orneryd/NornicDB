package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Current locks do not waive the cascade's adjacency snapshot validation.
// A peer-updated neighbor must reject the whole delete before index projection.
func TestCascadeDeleteRejectsChangedAdjacencyBeforeProjection(t *testing.T) {
	for _, late := range []bool{false, true} {
		for _, recreate := range []bool{false, true} {
			t.Run(fmt.Sprintf("lateIndex%t/recreate%t", late, recreate), func(t *testing.T) {
				b := relationshipUniqueRetentionEngine(t)
				ctx := t.Context()
				edge := func(value int64, start, end NodeID) *Edge {
					return &Edge{ID: "test:e", StartNode: start, EndNode: end, Type: "T", Properties: map[string]any{"k": value}}
				}
				require.NoError(t, b.CreateEdge(ctx, edge(7, "test:a", "test:b")))
				if !late {
					require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
				}
				tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				_, err = tx.GetNode(ctx, "test:a")
				require.NoError(t, err)
				require.NoError(t, b.UpdateEdge(ctx, EdgeUpdateRequest{After: edge(9, "test:a", "test:b")}))
				require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:a", Properties: map[string]any{"phase": int64(9)}}}))
				latest, err := tx.LockEdgeForWrite(ctx, "test:e")
				require.NoError(t, err)
				require.NotNil(t, latest)
				require.EqualValues(t, 9, latest.Properties["k"])
				latestNode, err := tx.LockNodeForWrite(ctx, "test:a")
				require.NoError(t, err)
				require.NotNil(t, latestNode)
				require.EqualValues(t, 9, latestNode.Properties["phase"])
				require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
				if late {
					require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
				}
				if recreate {
					require.NoError(t, tx.CreateEdge(ctx, edge(11, "test:c", "test:d")))
				}
				require.ErrorIs(t, tx.Commit(), ErrConflict)
				key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}
				index := b.relationshipUniqueIndexes.entries[key]
				require.NotNil(t, index)
				old, err := index.index.LookupFull(ctx, int64(7))
				require.NoError(t, err)
				require.Empty(t, old)
				current, err := index.index.LookupFull(ctx, int64(9))
				require.NoError(t, err)
				require.Equal(t, []NodeID{"test:e"}, current)
				final, err := index.index.LookupFull(ctx, int64(11))
				require.NoError(t, err)
				require.Empty(t, final, "rejected recreation must not publish")
				stored, err := b.GetStoredEdge(ctx, "test:e")
				require.NoError(t, err)
				require.EqualValues(t, 9, stored.Properties["k"])
				require.Equal(t, NodeID("test:a"), stored.StartNode)
				require.Equal(t, NodeID("test:b"), stored.EndNode)
				node, err := b.GetNode(ctx, "test:a")
				require.NoError(t, err)
				require.EqualValues(t, 9, node.Properties["phase"])
			})
		}
	}
}
