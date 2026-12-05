package storage

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecoveryRefusesSnapshotOlderThanRetiredWAL(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	wal, err := NewWAL(walDir, &WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"cut": 1}))
	require.NoError(t, wal.Append(OpCheckpoint, map[string]any{"cut": 2}))
	require.NoError(t, wal.ManageSnapshot(t.Context(), 2, WALSnapshotTruncate))
	require.NoError(t, wal.Close())

	snapshot := filepath.Join(dir, "snapshot-old.json")
	require.NoError(t, SaveSnapshot(&Snapshot{Sequence: 1}, snapshot))
	destination := newTestMemoryEngine(t)
	_, _, err = RecoverIntoEngine(t.Context(), destination, walDir, snapshot)
	require.ErrorContains(t, err, "older than retired journal sequence 2")
}
