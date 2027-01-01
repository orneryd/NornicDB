package storage

import (
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Every way to rebuild a store refuses if the records between the snapshot and the
// journal are gone, and if there is no snapshot at all.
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
	for _, path := range []string{snapshot, ""} {
		destination := newTestMemoryEngine(t)
		_, _, err = RecoverIntoEngine(t.Context(), destination, walDir, path)
		require.ErrorContains(t, err, "older than retired journal sequence 2")
		_, _, err = fixtureowner.OwnResult3[*MemoryEngine, ReplayResult](t, ErrStorageClosed)(RecoverFromWALWithResult(t.Context(), walDir, path))
		require.ErrorContains(t, err, "older than retired journal sequence 2")
		_, _, err = fixtureowner.OwnResult3[*MemoryEngine, *TransactionRecoveryResult](t, ErrStorageClosed)(RecoverWithTransactions(t.Context(), walDir, path))
		require.ErrorContains(t, err, "older than retired journal sequence 2")
	}
}
