package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestSnapshotRecheckRequiresConfirmedBodyDamage(t *testing.T) {
	dir := t.TempDir()
	snaps := t.TempDir()
	marker := filepath.Join(snaps, failedSnapshotInput)
	engine, journal := largeRecordEngine(t, dir, WALRecordsLarge)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:a", Labels: []string{"Doc"}, Properties: map[string]any{"text": "intact"}})
	require.NoError(t, err)
	other := errors.New("output unavailable")
	require.ErrorIs(t, recordSnapshotSourceFailure(snaps, other), other)
	require.NoFileExists(t, marker)
	require.Error(t, recordSnapshotSourceFailure(snaps, &storedBodyDecodeError{other}))
	require.FileExists(t, marker)
	require.NoError(t, RecheckSnapshotSource(t.Context(), engine, snaps))
	require.NoFileExists(t, marker)

	id, found := engine.propKeyDict.lookupID("test", "text")
	require.True(t, found)
	require.NoError(t, engine.db.Update(func(tx *badger.Txn) error {
		if err := tx.Delete(propKeyForwardKey("test", "text")); err != nil {
			return err
		}
		return tx.Delete(propKeyReverseKey("test", id))
	}))
	crashClose(t, engine, journal)
	engine, journal = largeRecordEngine(t, dir, WALRecordsLarge)
	wrapped := NewWALEngine(engine, journal)
	t.Cleanup(func() { _ = wrapped.Close() })
	err = wrapped.CreateRecoveryBaseline(t.Context(), snaps)
	require.ErrorContains(t, err, "not in dictionary")
	require.ErrorContains(t, err, "journal retained")
	require.FileExists(t, marker)
	require.ErrorContains(t, RecheckSnapshotSource(t.Context(), engine, snaps), "not in dictionary")
	require.FileExists(t, marker)
}
