package nornicdb

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestNativeRestoreReopensAfterTargetHadWrites(t *testing.T) {
	ctx := context.Background()
	sourceDir := t.TempDir()
	source, err := Open(sourceDir, plaintextTestConfig())
	require.NoError(t, err)
	want, err := source.CreateNode(ctx, []string{"Restored"}, map[string]any{"name": "from-backup"})
	require.NoError(t, err)
	backupPath := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(ctx, backupPath))
	require.NoError(t, source.Close())

	targetDir := t.TempDir()
	target, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err)
	system := storage.NewNamespacedEngine(target.GetBaseStorageForManager(), "system")
	_, err = system.CreateNode(ctx, &storage.Node{ID: "system-before-restore", Labels: []string{"System"}, Properties: map[string]any{"name": "before-restore"}})
	require.NoError(t, err)
	_, err = target.CreateNode(ctx, []string{"Old"}, map[string]any{"name": "before-restore"})
	require.NoError(t, err)
	preRestoreSequence := target.wal.Sequence()
	require.NoError(t, target.Restore(ctx, backupPath))
	markerData, err := os.ReadFile(filepath.Join(targetDir, nativeRestoreMarker))
	require.NoError(t, err)
	var boundary nativeRestoreBoundary
	require.NoError(t, json.Unmarshal(markerData, &boundary))
	require.Equal(t, preRestoreSequence, boundary.WALSequence)
	restored, err := target.GetNode(ctx, want.ID)
	require.NoError(t, err)
	require.Equal(t, "from-backup", restored.Properties["name"])
	require.NoError(t, target.Close())

	reopened, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err, "a successful native restore must survive close and reopen")
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	restored, err = reopened.GetNode(ctx, want.ID)
	require.NoError(t, err)
	require.Equal(t, "from-backup", restored.Properties["name"])
}

func TestNativeRestoreReloadsChangeCaptureWithoutServer(t *testing.T) {
	ctx := t.Context()
	source, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	sourceManager, err := multidb.NewDatabaseManager(ctx, source.GetBaseStorageForManager(), nil)
	require.NoError(t, err)
	require.NoError(t, sourceManager.SetDatabaseOption(ctx, "nornic", multidb.OptionTxLogEnrichment, "FULL"))
	backup := filepath.Join(t.TempDir(), "capture.backup")
	require.NoError(t, source.Backup(ctx, backup))
	require.NoError(t, source.Close())
	// The manager shares source's engine; its Close releases manager state and
	// may report that source already closed the shared engine.
	_ = sourceManager.Close()

	target, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	capture, ok := storage.ChangeCaptureOf(target.GetBaseStorageForManager())
	require.True(t, ok)
	require.Equal(t, storage.ChangeCaptureOff, capture.ChangeCapture("nornic"))
	require.NoError(t, target.Restore(ctx, backup))
	require.Equal(t, storage.ChangeCaptureFull, capture.ChangeCapture("nornic"))
}

func TestNativeRestoreCloseRetiresOnlyReplacedBufferedCommits(t *testing.T) {
	for _, withPost := range []bool{false, true} {
		t.Run(map[bool]string{false: "close", true: "write-then-close"}[withPost], func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			cfg := testEncryptionConfig("restore-close-password-12345")
			cfg.Memory.EmbeddingEnabled = false
			cfg.Database.AsyncWritesEnabled = true
			cfg.Database.StrictDurability = false
			// Keep the replaced commit on disk for the seal check.
			cfg.Database.WALAutoCompactionEnabled = false
			db, err := Open(dir, cfg)
			require.NoError(t, err)
			_, err = db.ExecuteCypher(ctx, "CREATE (:Item {name: 'backup'})", nil)
			require.NoError(t, err)
			path := filepath.Join(t.TempDir(), "native.backup")
			require.NoError(t, db.Backup(ctx, path))
			require.NoError(t, db.Close())

			db, err = Open(dir, cfg)
			require.NoError(t, err)
			_, err = db.ExecuteCypher(ctx, "CREATE (:Item {name: 'discard'})", nil)
			require.NoError(t, err)
			require.NoError(t, db.Restore(ctx, path))
			want := [][]any{{"backup"}}
			if withPost {
				_, err = db.ExecuteCypher(ctx, "CREATE (:Item {name: 'after'})", nil)
				require.NoError(t, err)
				want = append(want, []any{"after"})
			}
			require.NoError(t, db.Close())

			reopened, err := Open(dir, cfg)
			require.NoError(t, err)
			rows, err := reopened.ExecuteCypher(ctx, "MATCH (n:Item) RETURN n.name", nil)
			require.NoError(t, err)
			require.ElementsMatch(t, want, rows.Rows)
			require.NoError(t, reopened.Close())
		})
	}
}
