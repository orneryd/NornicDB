package nornicdb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestReadHistoricalEncryptedUpgradeFixtures verifies the current binary's
// one-step upgrade of stores created by the matching historical writer test.
// The fixture root must contain each version/encryption/stop combination.
func TestReadHistoricalEncryptedUpgradeFixtures(t *testing.T) {
	root := os.Getenv("NORNIC_HISTORICAL_FIXTURE_ROOT")
	if root == "" {
		t.Skip("historical fixture root not set")
	}
	for _, version := range []string{"v1.5.0", "v1.5.1", "v1.5.2-hotfix"} {
		for _, encryption := range []string{"encrypted", "plain"} {
			stops := []string{"clean", "kill"}
			if encryption == "encrypted" {
				stops = append(stops, "snapshot-clean", "snapshot-kill")
			}
			for _, stop := range stops {
				t.Run(version+"/"+encryption+"/"+stop, func(t *testing.T) {
					dir := filepath.Join(root, version, encryption, stop)
					cfg := testEncryptionConfig("historical-upgrade-test-password")
					if encryption == "plain" {
						cfg.Database.EncryptionEnabled = false
						cfg.Database.EncryptionMode = "plaintext"
						cfg.Database.EncryptionPassword = ""
					}
					cfg.Database.AllowStorageUpgrade = true
					cfg.Memory.EmbeddingEnabled = false
					db, err := Open(dir, cfg)
					require.NoError(t, err)
					key := append([]byte(nil), db.isolatedStoreEncryptionKey...)
					result, err := db.ExecuteCypher(t.Context(), "MATCH (n:UpgradeProbe {name: 'retained'}) RETURN n.n", nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(17)}}, result.Rows)
					backupPath := filepath.Join(t.TempDir(), "upgrade-backup.ndb")
					require.NoError(t, db.Backup(t.Context(), backupPath))
					restored, err := Open(t.TempDir(), cfg)
					require.NoError(t, err)
					require.NoError(t, restored.Restore(t.Context(), backupPath))
					restoredResult, err := restored.ExecuteCypher(t.Context(), "MATCH (n:UpgradeProbe {name: 'retained'}) RETURN n.n", nil)
					require.NoError(t, err)
					require.Equal(t, result.Rows, restoredResult.Rows)
					require.NoError(t, restored.Close())
					if encryption == "encrypted" {
						require.NoError(t, storage.ValidateWALFormatWithKey(filepath.Join(dir, "wal"), storage.WALValidateCurrent, key))
						if strings.HasPrefix(stop, "snapshot") {
							snapshots, err := filepath.Glob(filepath.Join(dir, "snapshots", "snapshot-*.json"))
							require.NoError(t, err)
							require.NotEmpty(t, snapshots)
							snapshot, err := storage.LoadSnapshotWithKey(t.Context(), snapshots[0], key)
							require.NoError(t, err)
							require.NotEmpty(t, snapshot.Nodes)
						}
					}
					require.NoError(t, db.Close())
					db, err = Open(dir, cfg)
					require.NoError(t, err)
					result, err = db.ExecuteCypher(t.Context(), "MATCH (n:UpgradeProbe) RETURN count(n)", nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(1)}}, result.Rows)
					require.NoError(t, db.Close())
				})
			}
		}
	}
}
