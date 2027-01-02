package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A BEGIN that captured a buffered source must still reject a later drained
// deletion. Normal MVCC pruning retains its tombstone until that reader closes;
// the immutable buffered BEGIN presence cannot be mistaken for current state.
func TestMutationSourceBufferedBeginDeleteDrainAndPrune(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	ctx := context.Background()
	bufferedCreate(t, engine, &Node{ID: "test:target", Properties: map[string]any{"copy": int64(-1)}})
	require.NoError(t, engine.FlushWriteBehind(ctx))
	bufferedCreate(t, engine, &Node{ID: "test:source", Properties: map[string]any{"x": int64(0)}})
	tx := beginAdjacencyTransaction(t, engine, false)
	existed, err := tx.mutationSourceExistedAtBeginLocked(t.Context(), mutationSourceKey{kind: bufferedNodeEntity, id: "test:source"})
	require.NoError(t, err)
	require.True(t, existed, "the source must be present in the captured buffered BEGIN prefix")
	source, err := tx.GetNode(ctx, "test:source")
	require.NoError(t, err)
	require.Equal(t, int64(0), source.Properties["x"])
	require.NoError(t, tx.RecordMutationReadNode(ctx, source.ID, nil))
	require.NoError(t, engine.FlushWriteBehind(ctx))
	bufferedWrite(t, engine, func(peer *BadgerTransaction) error {
		return peer.DeleteGraphNode(ctx, source.ID, CascadeEdges)
	})
	require.NoError(t, engine.FlushWriteBehind(ctx))
	require.Zero(t, engine.writeBehind.PendingOps(), "the deletion is no longer buffered")
	_, err = engine.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	head, err := engine.GetNodeCurrentHead(ctx, source.ID)
	require.NoError(t, err)
	require.True(t, head.Tombstoned, "the active reader must prevent tombstone reclamation")
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{
		After: &Node{ID: "test:target", Properties: map[string]any{"copy": int64(0)}}, Policy: ClientNodeEdits,
	}))
	require.ErrorIs(t, tx.Commit(), ErrConflict)
	target, err := engine.GetNode(ctx, "test:target")
	require.NoError(t, err)
	require.Equal(t, int64(-1), target.Properties["copy"])
	_, err = engine.GetNode(ctx, source.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = engine.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	_, err = engine.GetNodeCurrentHead(ctx, source.ID)
	require.ErrorIs(t, err, ErrNotFound, "the tombstone can be reclaimed after the failed reader closes")
}
