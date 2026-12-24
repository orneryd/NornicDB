package storage

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestMutationSourcesRequireCommitValidationWithoutOperations(t *testing.T) {
	for _, edge := range []bool{false, true} {
		t.Run(map[bool]string{false: "node", true: "relationship"}[edge], func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			seed := beginAdjacencyTransaction(t, engine, false)
			_, err := seed.CreateNode(ctx, &Node{ID: "test:a", Properties: map[string]any{"v": int64(0)}})
			require.NoError(t, err)
			_, err = seed.CreateNode(ctx, &Node{ID: "test:b"})
			require.NoError(t, err)
			require.NoError(t, seed.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R", Properties: map[string]any{"v": int64(0)}}))
			require.NoError(t, seed.Commit())
			locked := beginAdjacencyTransaction(t, engine, false)
			if edge {
				_, err = locked.LockEdgeForWrite(ctx, "test:r")
			} else {
				_, err = locked.LockNodeForWrite(ctx, "test:a")
			}
			require.NoError(t, err)
			if edge {
				require.NoError(t, locked.RecordMutationReadEdge(ctx, "test:r", nil))
			} else {
				require.NoError(t, locked.RecordMutationReadNode(ctx, "test:a", nil))
			}
			require.False(t, locked.RequiresCommitValidation(), "a write-locked entity that has not changed is read as last committed and needs no dependency")
			require.NoError(t, locked.Rollback())

			tx := beginAdjacencyTransaction(t, engine, false)
			require.False(t, tx.RequiresCommitValidation(), "true empty transactions retain their fast path")
			if edge {
				require.NoError(t, tx.RecordMutationReadEdge(ctx, "test:r", nil))
			} else {
				require.NoError(t, tx.RecordMutationReadNode(ctx, "test:a", nil))
			}
			require.Zero(t, tx.OperationCount())
			require.True(t, tx.RequiresCommitValidation(), "source-only transactions must reach the existing commit validator")

			fresh := beginAdjacencyTransaction(t, engine, false)
			if edge {
				require.NoError(t, fresh.RecordMutationReadEdge(ctx, "test:r", nil))
			} else {
				require.NoError(t, fresh.RecordMutationReadNode(ctx, "test:a", nil))
			}
			require.True(t, fresh.RequiresCommitValidation())
			require.NoError(t, fresh.Commit(), "a current no-op source validates successfully")
			require.True(t, fresh.CommitVersion.IsZero(), "validation must not invent an entity publication")
			require.False(t, fresh.RequiresCommitValidation())
			peer := beginAdjacencyTransaction(t, engine, false)
			if edge {
				r, err := peer.GetEdge(ctx, "test:r")
				require.NoError(t, err)
				r.Properties["v"] = int64(1)
				require.NoError(t, peer.UpdateEdge(ctx, EdgeUpdateRequest{After: r}))
			} else {
				n, err := peer.GetNode(ctx, "test:a")
				require.NoError(t, err)
				n.Properties["v"] = int64(1)
				require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: n, Policy: ClientNodeEdits}))
			}
			require.NoError(t, peer.Commit())
			require.ErrorIs(t, tx.Commit(), ErrConflict)
			require.False(t, tx.RequiresCommitValidation(), "terminal transaction releases source identities")
		})
	}
}
