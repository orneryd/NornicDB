package nornicdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A pre-WAL-encryption binary can leave a plaintext current-format journal
// beside an encrypted Badger store. The documented one-step upgrade must
// accept that journal before the startup artifact conversion seals it.
func TestEncryptedStoreUpgradesPlaintextCurrentWAL(t *testing.T) {
	dir := t.TempDir()
	cfg := testEncryptionConfig("encrypted-legacy-wal-upgrade-password")
	cfg.Database.AllowStorageUpgrade = true
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	key := append([]byte(nil), db.isolatedStoreEncryptionKey...)
	_, err = db.ExecuteCypher(t.Context(), "CREATE (:Doc {name: 'retained'})", nil)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	walDir := filepath.Join(dir, "wal")
	require.NoError(t, os.RemoveAll(walDir))
	plain, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	_, err = plain.AppendWithDatabaseReturningSeq(storage.OpCheckpoint, map[string]any{"source": "prior-release"}, "nornic")
	require.NoError(t, err)
	require.NoError(t, plain.Close())
	require.NoError(t, storage.ValidateWALFormat(walDir, storage.WALValidateCurrent))
	walPath := filepath.Join(walDir, "wal.log")
	original, err := os.ReadFile(walPath)
	require.NoError(t, err)
	wrong := *cfg
	wrong.Database = cfg.Database
	wrong.Database.EncryptionPassword = "wrong-password"
	_, err = Open(dir, &wrong)
	require.Error(t, err)
	require.Equal(t, original, mustReadUpgradeWAL(t, walPath))
	corrupt := append([]byte(nil), original...)
	corrupt[12] ^= 0x7f
	require.NoError(t, os.WriteFile(walPath, corrupt, 0600))
	_, err = Open(dir, cfg)
	require.Error(t, err)
	require.Equal(t, corrupt, mustReadUpgradeWAL(t, walPath), "refused upgrade must preserve the original bytes")
	require.NoError(t, os.WriteFile(walPath, original, 0600))

	db, err = Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, storage.ValidateWALFormatWithKey(walDir, storage.WALValidateCurrent, key))
	require.ErrorIs(t, storage.ValidateWALFormat(walDir, storage.WALValidateCurrent), storage.ErrWALKeyRequired)
	result, err := db.ExecuteCypher(t.Context(), "MATCH (n:Doc {name: 'retained'}) RETURN count(n)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
	require.NoError(t, db.Close())

	// The upgrade seals every current-format WAL frame; subsequent normal
	// opens must use the key rather than accepting plaintext opportunistically.
	db, err = Open(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, db.Close())
}

func mustReadUpgradeWAL(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return data
}
