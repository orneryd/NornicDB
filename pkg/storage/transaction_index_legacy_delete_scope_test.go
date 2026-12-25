package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// ID-only accepted operations are normalized through the real deletion owner.
// Their old label publication must still repair a transaction's pinned view.
func TestIndexRepairLegacyIDOnlyDeleteRetainsLabelPublication(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:legacy", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	prepared, settle, err := PrepareEntityChanges(ctx, engine, "pd", []Operation{{Type: OpDeleteNode, NodeID: "pd:legacy"}}, CommitModeDirect)
	require.NoError(t, err)
	require.NotNil(t, prepared)
	t.Cleanup(prepared.Abort)
	ops := prepared.Operations()
	require.Len(t, ops, 1)
	require.NotNil(t, ops[0].OldNode, "the supported staging path recovers a legacy operation's before-image")
	require.Contains(t, ops[0].OldNode.Labels, "Target")
	require.NoError(t, prepared.Commit(nil))
	if settle != nil {
		settle(CommitOutcome{State: CommitApplied})
	}
	_, err = engine.GetNode(ctx, "pd:legacy")
	require.ErrorIs(t, err, ErrNotFound)
	incoming, available, err := schema.PropertyIndexLookupAvailable(ctx, "Target", "id", "old")
	require.NoError(t, err)
	require.True(t, available)
	require.Empty(t, incoming, "the current posting really was retired")
	repaired, complete, err := tx.ReconcileNodeIndexCandidates(ctx, incoming, "Target", []string{"id"}, []interface{}{"old"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:legacy"}, repaired, "the pinned transaction still sees the pre-delete match")
}
