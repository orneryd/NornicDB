package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadSnapshotSequenceWithKey(t *testing.T) {
	dir := t.TempDir()
	plain := filepath.Join(dir, "snapshot-plain.json")
	require.NoError(t, SaveSnapshot(&Snapshot{Sequence: 11}, plain))
	seq, err := ReadSnapshotSequenceWithKey(t.Context(), plain, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(11), seq)

	legacy := filepath.Join(dir, "snapshot-legacy.json")
	require.NoError(t, os.WriteFile(legacy, []byte(`{"sequence":12,"timestamp":"2026-01-01T00:00:00Z","nodes":[],"edges":[],"version":"1.0"}`), 0o600))
	seq, err = ReadSnapshotSequenceWithKey(t.Context(), legacy, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(12), seq)

	key := bytes.Repeat([]byte{0x41}, SnapshotEncryptionKeySize)
	encrypted := filepath.Join(dir, "snapshot-encrypted.json")
	require.NoError(t, SaveStreamingSnapshot(t.Context(), newTestMemoryEngine(t), encrypted, SnapshotOptions{Sequence: 13, EncryptionKey: key}))
	seq, err = ReadSnapshotSequenceWithKey(t.Context(), encrypted, key)
	require.NoError(t, err)
	require.Equal(t, uint64(13), seq)
	_, err = ReadSnapshotSequenceWithKey(t.Context(), encrypted, nil)
	require.ErrorIs(t, err, ErrSnapshotEncryptionRequired)
	_, err = ReadSnapshotSequenceWithKey(t.Context(), encrypted, bytes.Repeat([]byte{0x42}, SnapshotEncryptionKeySize))
	require.ErrorIs(t, err, ErrSnapshotEncryptionAuthentication)
	_, err = ReadSnapshotSequenceWithKey(t.Context(), plain, key)
	require.ErrorIs(t, err, ErrSnapshotEncryptionNotEncrypted)
}
