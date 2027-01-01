package storage

import (
	"bytes"
	"fmt"
	"os"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// The entries behind a cut stay in their file: nothing is written again.
func TestSnapshotKeepsRetainedEntriesInPlace(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	key := encryptedWALTestKey(2)
	w, err := NewWAL(dir, encryptedWALTestConfig(dir, key))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	cut := appendEncryptedTestEntry(t, w, "before")
	for i := range 7 {
		appendEncryptedTestEntry(t, w, fmt.Sprintf("tail-%d", i))
	}
	probe := &walScanObserver{AEAD: w.cipher.aead}
	w.cipher.aead = probe
	require.NoError(t, w.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
	require.Zero(t, probe.firstSealAt, "no retained entry is written again")
	entries, err := ReadWALEntriesAfterWithKey(t.Context(), dir, cut, WALReadDirectory, key)
	require.NoError(t, err)
	require.Len(t, entries, 7)
	for i, e := range entries {
		require.Equal(t, cut+1+uint64(i), e.Sequence)
		require.Contains(t, string(e.Data), fmt.Sprintf("tail-%d", i))
	}
}

func TestSnapshotTailFailurePreservesJournal(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	w, err := NewWAL(dir, encryptedWALTestConfig(dir, encryptedWALTestKey(3)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	cut := appendEncryptedTestEntry(t, w, "before")
	appendEncryptedTestEntry(t, w, "retained")
	path := walActivePath(dir)
	before, err := os.ReadFile(path)
	require.NoError(t, err)
	appendEncryptedTestEntry(t, w, "damaged")
	file, err := os.ReadFile(path)
	require.NoError(t, err)
	file[len(before)+9] ^= 1
	require.NoError(t, os.WriteFile(path, file, 0600))
	original, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.ErrorIs(t, w.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate), ErrWALCorrupted)
	require.True(t, bytes.Equal(file, onlyJournalFile(t, dir)))
	current, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Len(t, current, len(original))
	require.NoError(t, w.physical.Handle().Sync())
}
