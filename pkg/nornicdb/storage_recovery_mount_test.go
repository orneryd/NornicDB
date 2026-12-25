package nornicdb

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func writeMountRecoveryFixture(t *testing.T, dataDir string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "MANIFEST"), []byte("corrupt"), 0600))
	require.NoError(t, os.Mkdir(filepath.Join(dataDir, "wal"), 0700))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "wal", "wal.log"), []byte("replayable"), 0600))
}

func TestPreserveCorruptedDataDir_OtherRenameFailureFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	writeMountRecoveryFixture(t, dataDir)
	siblingBackup := dataDir + ".corrupted-test"
	rename := func(oldPath, newPath string) error {
		if oldPath == dataDir {
			return &os.PathError{Op: "rename", Path: oldPath, Err: syscall.EIO}
		}
		return os.Rename(oldPath, newPath)
	}

	_, err := preserveCorruptedDataDir(dataDir, siblingBackup, rename)
	require.ErrorIs(t, err, syscall.EIO)
	require.NoFileExists(t, dataDir+".recovery-pending")
	require.NoDirExists(t, siblingBackup)
	require.FileExists(t, filepath.Join(dataDir, "MANIFEST"))
	require.FileExists(t, filepath.Join(dataDir, "wal", "wal.log"))
}

func TestPreserveCorruptedDataDir_MountFallbackCrashFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "a.txt"), []byte("a"), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "b.txt"), []byte("b"), 0600))
	siblingBackup := dataDir + ".corrupted-test"
	mountBackupDir := filepath.Join(dataDir, "."+filepath.Base(siblingBackup))

	rename := func(oldPath, newPath string) error {
		if oldPath == dataDir {
			return &os.PathError{Op: "rename", Path: oldPath, Err: syscall.EACCES}
		}
		if filepath.Base(oldPath) == "b.txt" {
			panic("interrupted")
		}
		return os.Rename(oldPath, newPath)
	}

	require.PanicsWithValue(t, "interrupted", func() {
		_, _ = preserveCorruptedDataDir(dataDir, siblingBackup, rename)
	})
	status, err := readRecoveryManifest(dataDir)
	require.NoError(t, err)
	require.Equal(t, RecoveryPhasePreserve, status.Phase)
	require.Equal(t, mountBackupDir, status.PreservedDataDir)
	require.FileExists(t, filepath.Join(mountBackupDir, "a.txt"))
	require.FileExists(t, filepath.Join(dataDir, "b.txt"))

	db, err := Open(dataDir, plaintextTestConfig())
	if db != nil {
		require.NoError(t, db.Close())
	}
	require.ErrorContains(t, err, "previous recovery did not complete")
	require.ErrorContains(t, err, mountBackupDir)
}

func TestPreserveCorruptedDataDir_MountFallbackSkipsSymlinkCollision(t *testing.T) {
	dataDir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "MANIFEST"), []byte("corrupt"), 0600))
	siblingBackup := dataDir + ".corrupted-test"
	collision := filepath.Join(dataDir, "."+filepath.Base(siblingBackup))
	staleTarget := filepath.Join(t.TempDir(), "absent")
	require.NoError(t, os.Symlink(staleTarget, collision))

	rename := func(oldPath, newPath string) error {
		if oldPath == dataDir {
			return &os.PathError{Op: "rename", Path: oldPath, Err: syscall.EACCES}
		}
		return os.Rename(oldPath, newPath)
	}

	backupDir, err := preserveCorruptedDataDir(dataDir, siblingBackup, rename)
	require.NoError(t, err)
	require.Equal(t, collision+"-1", backupDir)
	preservedLink := filepath.Join(backupDir, filepath.Base(collision))
	info, err := os.Lstat(preservedLink)
	require.NoError(t, err)
	require.Equal(t, os.ModeSymlink, info.Mode()&os.ModeSymlink)
	link, err := os.Readlink(preservedLink)
	require.NoError(t, err)
	require.Equal(t, staleTarget, link)
	_, err = os.Lstat(staleTarget)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.FileExists(t, filepath.Join(backupDir, "MANIFEST"))
}

func TestRecoverBadgerFromSnapshotAndWAL_UnwritableParentUsesMountPreservation(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	require.NoError(t, os.Mkdir(dataDir, 0700))
	walDir := filepath.Join(dataDir, "wal")
	snapshotDir := filepath.Join(dataDir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshotDir, 0755))

	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	mem := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	ns := storage.NewNamespacedEngine(mem, "test")
	_, err = ns.CreateNode(t.Context(), &storage.Node{
		ID:         "seed-1",
		Labels:     []string{"Doc"},
		Properties: map[string]any{"content": "from-snapshot"},
	})
	require.NoError(t, err)
	snapshot, err := wal.CreateSnapshot(mem)
	require.NoError(t, err)
	snapshotPath := filepath.Join(snapshotDir, "snapshot-current.json")
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), mem, snapshotPath, storage.SnapshotOptions{
		Sequence: snapshot.Sequence,
	}))
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{
		Node: &storage.Node{
			ID:         "after-1",
			Labels:     []string{"Doc"},
			Properties: map[string]any{"content": "from-wal"},
		},
	}, "test"))
	require.NoError(t, wal.Close())

	require.NoError(t, os.Chmod(root, 0500))
	t.Cleanup(func() { _ = os.Chmod(root, 0700) })
	probe, probeErr := os.CreateTemp(root, "probe")
	if probeErr == nil {
		require.NoError(t, probe.Close())
		t.Skip("this account can write through a read-only parent; permission errors covered by injected rename failures")
	}
	require.ErrorIs(t, probeErr, os.ErrPermission)

	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.NoError(t, err)
	require.NotNil(t, recovered)
	t.Cleanup(func() { _ = recovered.Close() })
	require.Equal(t, dataDir, filepath.Dir(backupDir))
	require.True(t, strings.HasPrefix(filepath.Base(backupDir), ".data.corrupted-"))
	require.NoFileExists(t, dataDir+".recovery-pending")
	require.NoFileExists(t, filepath.Join(dataDir, recoveryManifestName))
	require.NoError(t, checkRecoveryIntent(dataDir))

	snapNode, err := recovered.GetNode(t.Context(), storage.NodeID("test:seed-1"))
	require.NoError(t, err)
	require.Equal(t, "from-snapshot", snapNode.Properties["content"])
	walNode, err := recovered.GetNode(t.Context(), storage.NodeID("test:after-1"))
	require.NoError(t, err)
	require.Equal(t, "from-wal", walNode.Properties["content"])
	require.FileExists(t, filepath.Join(backupDir, "wal", "wal.log"))
	require.DirExists(t, filepath.Join(backupDir, "snapshots"))
}
