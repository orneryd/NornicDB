package nornicdb

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEncryptedNativeBackupOfflineRestore(t *testing.T) {
	cfg := plaintextTestConfig()
	cfg.Database.BackupEncryptionSuite = "xchacha20-poly1305"
	cfg.Database.BackupEncryptionKey = bytes.Repeat([]byte{0x1d}, 32)
	cfg.Database.AsyncWritesEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Memory.EmbeddingEnabled = false

	db, err := Open(t.TempDir(), cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	value := "sealed-native-backup-property-3f496"
	node, err := db.CreateNode(t.Context(), []string{"Probe"}, map[string]any{"value": value})
	require.NoError(t, err)
	dir := t.TempDir()
	backup := filepath.Join(dir, "backup.native")
	require.NoError(t, db.Backup(t.Context(), backup))
	data, err := os.ReadFile(backup)
	require.NoError(t, err)
	sealed, err := storage.IsSealedNativeBackup(bytes.NewReader(data))
	require.NoError(t, err)
	require.True(t, sealed)
	require.False(t, bytes.Contains(data, []byte(value)))
	require.ErrorIs(t, db.Restore(t.Context(), backup), storage.ErrOfflineDatabaseRestore)

	for _, tc := range []struct {
		name string
		key  []byte
		data []byte
	}{
		{"missing-key", nil, data},
		{"wrong-key", bytes.Repeat([]byte{0x9c}, 32), data},
		{"missing-completion", cfg.Database.BackupEncryptionKey, data[:len(data)-1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := filepath.Join(dir, tc.name+".native")
			require.NoError(t, os.WriteFile(source, tc.data, 0600))
			target := filepath.Join(dir, tc.name)
			require.Error(t, multidb.RestoreDatabaseBackupWithKeys(t.Context(), source, target, tc.key, nil))
			require.NoDirExists(t, target)
		})
	}

	target := filepath.Join(dir, "restored")
	require.NoError(t, multidb.RestoreDatabaseBackupWithKeys(t.Context(), backup, target, cfg.Database.BackupEncryptionKey, nil))
	defaults := plaintextTestConfig()
	defaults.Memory.EmbeddingEnabled = false
	restored, err := Open(target, defaults)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	recovered, err := restored.GetNode(t.Context(), node.ID)
	require.NoError(t, err)
	require.Equal(t, value, recovered.Properties["value"])
}
