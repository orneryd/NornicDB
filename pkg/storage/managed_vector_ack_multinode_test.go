package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFirstMultiNodeEditAfterEmbeddingAckKeepsJournalBounded exercises the
// semantic transaction path that previously included every unchanged vector
// in the first multi-node edit after acknowledgement.
func TestFirstMultiNodeEditAfterEmbeddingAckKeepsJournalBounded(t *testing.T) {
	engine, wrapped := newPropertyUpdateVectorEngine(t, WALRecordsLarge)
	wal := wrapped.GetWAL()
	var ids []NodeID
	beforeSeed := wal.Stats().BytesWritten
	for i := 0; i < 10; i++ {
		id := NodeID(fmt.Sprintf("test:multi-%02d", i))
		ids = append(ids, id)
		seedPropertyUpdateVectorNode(t, engine, wrapped, id, 23)
	}
	seedBytes := wal.Stats().BytesWritten - beforeSeed
	beforeUpdate := wal.Stats().BytesWritten
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	for _, id := range ids {
		node, err := tx.GetNode(t.Context(), id)
		require.NoError(t, err)
		node.Properties["status"] = int64(7)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node}))
	}
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID})
	require.NoError(t, err)
	defer prepared.Abort()
	receipt, err := wrapped.SubmitEntityCommit(t.Context(), prepared, nil)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(t.Context()))
	updateBytes := wal.Stats().BytesWritten - beforeUpdate
	t.Logf("N152222 seed_journal_bytes=%d first_update_journal_bytes=%d total_bytes=%d", seedBytes, updateBytes, seedBytes+updateBytes)
	require.Less(t, updateBytes, int64(32<<10), "the edit must reference the durable predecessor instead of journaling all unchanged vectors")
	recovered := openLargeCommitTestEngine(t, t.TempDir())
	entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
	require.NoError(t, err)
	for _, entry := range entries {
		require.NoError(t, ReplayWALEntry(t.Context(), recovered, entry))
	}
	for _, id := range ids {
		node, err := wrapped.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 7, node.Properties["status"])
		requirePropertyUpdateVectors(t, node, 23)
		node, err = recovered.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.EqualValues(t, 7, node.Properties["status"])
		requirePropertyUpdateVectors(t, node, 23)
	}
}
