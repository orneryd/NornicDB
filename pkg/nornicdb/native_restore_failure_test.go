package nornicdb

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type panicNativeRestoreEngine struct{ storage.Engine }

func (*panicNativeRestoreEngine) Restore(string) error { panic("synthetic native restore panic") }

func TestNativeRestorePanicReleasesDatabaseLock(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	db := &DB{storage: &panicNativeRestoreEngine{Engine: base}}
	path := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, os.WriteFile(path, []byte{1, 0, 0, 0, 0, 0, 0, 0, 0}, 0600))
	require.PanicsWithValue(t, "synthetic native restore panic", func() { _ = db.Restore(context.Background(), path) })
	if !db.mu.TryRLock() {
		// Release the leaked lock so the fixture can close after reporting the
		// original failure; this is test-only cleanup.
		db.mu.Unlock()
		t.Fatal("native restore left the database write lock held after panic")
	}
	db.mu.RUnlock()
}

func TestNativeRestoreRejectsTruncatedBackupWithoutChangingLiveData(t *testing.T) {
	ctx := context.Background()
	source, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	sourceNode, err := source.CreateNode(ctx, []string{"Source"}, map[string]any{"name": "from backup"})
	require.NoError(t, err)
	backupPath := filepath.Join(t.TempDir(), "source.backup")
	require.NoError(t, source.Backup(ctx, backupPath))
	require.NoError(t, source.Close())
	backup, err := os.ReadFile(backupPath)
	require.NoError(t, err)
	require.Greater(t, len(backup), 100)
	badPath := filepath.Join(t.TempDir(), "truncated.backup")
	require.NoError(t, os.WriteFile(badPath, backup[:len(backup)/2], 0600))

	targetDir := t.TempDir()
	target, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err)
	live, err := target.CreateNode(ctx, []string{"Live"}, map[string]any{"name": "must survive"})
	require.NoError(t, err)
	require.Error(t, target.Restore(ctx, badPath))
	node, err := target.GetNode(ctx, live.ID)
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
	require.NoError(t, target.Close())

	reopened, err := Open(targetDir, plaintextTestConfig())
	require.NoError(t, err)
	defer reopened.Close()
	node, err = reopened.GetNode(ctx, live.ID)
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
	require.NoError(t, reopened.Restore(ctx, backupPath))
	node, err = reopened.GetNode(ctx, sourceNode.ID)
	require.NoError(t, err)
	require.Equal(t, "from backup", node.Properties["name"])
}
