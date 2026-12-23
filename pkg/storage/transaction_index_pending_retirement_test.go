package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReconcileSnapshotLabelReadDoesNotReviveRetiredPendingMatches(t *testing.T) {
	for _, change := range []string{"detach-delete", "deferred-delete", "relabel-out", "property-change"} {
		t.Run(change, func(t *testing.T) {
			f := newReconcileLabelScopeFixture(t)
			id := NodeID("pd:own-retired")
			_, err := f.tx.CreateNode(f.ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]any{"id": "own-retired", "tag": "t"}})
			require.NoError(t, err)
			switch change {
			case "detach-delete":
				require.NoError(t, f.tx.DeleteGraphNode(f.ctx, id, CascadeEdges))
				require.NotContains(t, f.tx.pendingNodes, id)
			case "deferred-delete":
				require.NoError(t, f.tx.DeleteGraphNode(f.ctx, id, RejectConnected))
				// Native connected-delete metadata remains readable until commit,
				// as TestDeleteConnectedNode requires, so later edge cleanup can run.
				require.Contains(t, f.tx.connectedDeletes, id)
				node, err := f.tx.GetNode(f.ctx, id)
				require.NoError(t, err)
				require.Equal(t, id, node.ID)
			default:
				before, err := f.tx.GetNode(f.ctx, id)
				require.NoError(t, err)
				after := copyNode(before)
				if change == "relabel-out" {
					after.Labels = []string{"Other"}
				} else {
					after.Properties["id"] = "changed"
				}
				require.NoError(t, f.tx.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
			}
			ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, []NodeID{id}, "Person", []string{"id"}, []any{"own-retired"})
			require.NoError(t, err)
			require.True(t, complete)
			if change == "deferred-delete" {
				// Candidate IDs are a superset. Commit owns final connected-delete
				// retirement; preserving its metadata must not resurrect persisted data.
				require.NoError(t, f.tx.Commit())
				_, err := f.engine.GetNode(f.ctx, id)
				require.ErrorIs(t, err, ErrNotFound)
			} else {
				require.Empty(t, ids, "an immediate tombstone, other label or new value cannot match the old posting")
				if change == "detach-delete" {
					_, err = f.tx.GetNode(f.ctx, id)
					require.ErrorIs(t, err, ErrNotFound)
				}
			}
		})
	}
}
