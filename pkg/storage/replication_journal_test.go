package storage

import (
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplicationJournalRefusesDamagedPrefixBeforeReturningBatch(t *testing.T) {
	ctx := t.Context()
	source, _ := newSchemaSnapshotOwner(t)
	checkpoint, err := source.WriteReplicationCheckpoint(ctx, io.Discard, SnapshotOptions{})
	require.NoError(t, err)

	graph := NewNamespacedEngine(source, "test")
	for _, id := range []NodeID{"one", "two", "three"} {
		_, err := graph.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	healthy, err := source.ReadReplicationJournal(ctx, checkpoint.Sequence, 1, 1<<20)
	require.NoError(t, err)
	require.Len(t, healthy.Entries, 1)

	file, err := os.OpenFile(walActivePath(source.wal.config.Dir), os.O_RDWR|os.O_APPEND, 0600)
	require.NoError(t, err)
	info, err := file.Stat()
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, file.Truncate(info.Size()))
		require.NoError(t, file.Close())
	})
	_, err = file.Write([]byte{1})
	require.NoError(t, err)
	batch, err := source.ReadReplicationJournal(ctx, checkpoint.Sequence, 1, 1<<20)
	require.ErrorIs(t, err, ErrWALCorrupted)
	require.Empty(t, batch.Entries)
}
