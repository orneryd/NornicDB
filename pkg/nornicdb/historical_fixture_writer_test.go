package nornicdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestWriteHistoricalEncryptedUpgradeFixture is copied unchanged into each
// historical source tag for local release verification. Each invocation writes
// one source store; the process-kill mode intentionally exits without Close.
func TestWriteHistoricalEncryptedUpgradeFixture(t *testing.T) {
	dir := os.Getenv("NORNIC_HISTORICAL_FIXTURE_DIR")
	if dir == "" {
		t.Skip("fixture directory not set")
	}
	cfg := testEncryptionConfig("historical-upgrade-test-password")
	if os.Getenv("NORNIC_HISTORICAL_PLAIN") == "1" {
		cfg.Database.EncryptionEnabled = false
		cfg.Database.EncryptionPassword = ""
	}
	cfg.Memory.EmbeddingEnabled = false
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	_, err = db.ExecuteCypher(t.Context(), "CREATE (:UpgradeProbe {name: 'retained', n: 17})", nil)
	require.NoError(t, err)
	if os.Getenv("NORNIC_HISTORICAL_SNAPSHOT") == "1" {
		snapshot, err := db.wal.CreateSnapshot(db.storage)
		require.NoError(t, err)
		require.NoError(t, storage.SaveSnapshot(snapshot, filepath.Join(dir, "snapshots", fmt.Sprintf("snapshot-%d.json", snapshot.Sequence))))
	}
	if os.Getenv("NORNIC_HISTORICAL_KILL") == "1" {
		os.Exit(0)
	}
	require.NoError(t, db.Close())
}
