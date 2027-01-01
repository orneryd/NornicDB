package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A committed peer requires no wait to advance write authority. Observe the
// actual native lock result, not an assigned mixed-cut flag. Asking for the
// metadata must not turn on the older, broader candidate population check.
func TestMutationReadCutAdvancedFromCommittedEntity(t *testing.T) {
	for _, relationship := range []bool{false, true} {
		name := "node"
		if relationship {
			name = "relationship"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			engine := newTestEngine(t)
			for _, id := range []NodeID{"test:a", "test:b"} {
				_, err := engine.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"score": int64(0)}})
				require.NoError(t, err)
			}
			require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R", Properties: map[string]any{"score": int64(0)}}))
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("test"))
			if relationship {
				pinned, err := tx.GetEdge(ctx, "test:r")
				require.NoError(t, err)
				require.Equal(t, int64(0), pinned.Properties["score"])
			} else {
				pinned, err := tx.GetNode(ctx, "test:a")
				require.NoError(t, err)
				require.Equal(t, int64(0), pinned.Properties["score"])
			}
			owner := tx.MutationReadOwner()
			advanced, err := owner.MutationReadCutAdvanced(ctx)
			require.NoError(t, err)
			require.False(t, advanced)

			peer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = peer.Rollback() })
			require.NoError(t, peer.SetNamespace("test"))
			if relationship {
				edge, err := peer.GetEdge(ctx, "test:r")
				require.NoError(t, err)
				before := CopyEdge(edge)
				edge.Properties["score"] = int64(5)
				require.NoError(t, peer.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: edge}))
			} else {
				node, err := peer.GetNode(ctx, "test:a")
				require.NoError(t, err)
				node.Properties["score"] = int64(5)
				require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			}
			require.NoError(t, peer.Commit())
			advanced, err = owner.MutationReadCutAdvanced(ctx)
			require.NoError(t, err)
			require.False(t, advanced, "an unrelated publication is not consumption of newer write authority")
			if relationship {
				latest, err := tx.LockEdgeForWrite(ctx, "test:r")
				require.NoError(t, err)
				require.NotNil(t, latest)
				require.Equal(t, int64(5), latest.Properties["score"])
			} else {
				latest, err := tx.LockNodeForWrite(ctx, "test:a")
				require.NoError(t, err)
				require.NotNil(t, latest)
				require.Equal(t, int64(5), latest.Properties["score"])
			}
			advanced, err = owner.MutationReadCutAdvanced(ctx)
			require.NoError(t, err)
			require.True(t, advanced)
			require.False(t, owner.MutationPopulationNeedsCheck(), "metadata does not enable blanket membership validation")
			require.NoError(t, tx.Rollback())
			advanced, err = owner.MutationReadCutAdvanced(ctx)
			require.Error(t, err, "a closed transaction cannot certify an active cut")
			require.False(t, advanced)
		})
	}
}

func TestMutationReadCutAdvancedCancellationAndUnowned(t *testing.T) {
	var owner MutationReadOwner
	advanced, err := owner.MutationReadCutAdvanced(t.Context())
	require.NoError(t, err)
	require.False(t, advanced)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	advanced, err = owner.MutationReadCutAdvanced(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, advanced)
}
