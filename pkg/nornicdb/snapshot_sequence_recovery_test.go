package nornicdb

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRecoveryUsesNewestSnapshotSequenceWhenFileTimesChange(t *testing.T) {
	dataDir := t.TempDir()
	snapshotDir := filepath.Join(dataDir, "snapshots")
	walDir := filepath.Join(dataDir, "wal")
	require.NoError(t, os.MkdirAll(snapshotDir, 0o755))

	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)
	for i := 0; i < 2; i++ {
		require.NoError(t, wal.Append(storage.OpCheckpoint, map[string]any{"cut": i + 1}))
	}
	older := filepath.Join(snapshotDir, "snapshot-older.json")
	newer := filepath.Join(snapshotDir, "snapshot-newer.json")
	require.NoError(t, storage.SaveSnapshot(&storage.Snapshot{Sequence: 1, Nodes: []*storage.Node{{ID: "test:a", Labels: []string{"Doc"}}}}, older))
	require.NoError(t, storage.SaveSnapshot(&storage.Snapshot{Sequence: 2, Nodes: []*storage.Node{{ID: "test:a", Labels: []string{"Doc"}}, {ID: "test:b", Labels: []string{"Doc"}}}}, newer))
	require.NoError(t, wal.ManageSnapshot(t.Context(), 2, storage.WALSnapshotTruncate))
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{Node: &storage.Node{ID: "c", Labels: []string{"Doc"}}}, "test"))
	require.NoError(t, wal.Close())

	now := time.Now()
	require.NoError(t, os.Chtimes(newer, now.Add(-time.Minute), now.Add(-time.Minute)))
	require.NoError(t, os.Chtimes(older, now, now))

	recovered, preserved, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = recovered.Close() })
	t.Cleanup(func() { _ = os.RemoveAll(preserved) })
	for _, id := range []storage.NodeID{"test:a", "test:b", "test:c"} {
		_, err := recovered.GetNode(t.Context(), id)
		require.NoError(t, err, "acknowledged node %s", id)
	}
	manifestBytes, err := os.ReadFile(filepath.Join(preserved, "recovery-manifest.json"))
	require.NoError(t, err)
	var manifest RecoveryStatus
	require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
	require.Equal(t, RecoveryPhaseComplete, manifest.Phase)
	require.Equal(t, filepath.Join(preserved, "snapshots", filepath.Base(newer)), manifest.SnapshotPath)
}

func TestOpenRebuildKeepsAcknowledgedWritesWhenSnapshotTimesInvert(t *testing.T) {
	for _, upgrade := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "upgrade"}[upgrade], func(t *testing.T) {
			testRecoverySnapshotRetry(t, upgrade)
		})
	}
}
func testRecoverySnapshotRetry(t *testing.T, upgrade bool) {
	dir := t.TempDir()
	cfg := DefaultConfig()
	cfg.Database.AllowStorageUpgrade = upgrade
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	key, err := ReadStorageEncryptionKey(dir, cfg)
	require.NoError(t, err)
	for _, value := range []string{"a", "b", "c"} {
		created, err := db.CreateNode(t.Context(), []string{"Doc"}, map[string]any{"value": value})
		require.NoError(t, err)
		if value == "a" || value == "b" {
			path := filepath.Join(dir, "snapshots", "snapshot-"+value+".json")
			require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), db.baseStorage, path, storage.SnapshotOptions{Sequence: db.wal.Sequence(), EncryptionKey: key}))
			if value == "b" {
				require.NoError(t, db.wal.ManageSnapshot(t.Context(), db.wal.Sequence(), storage.WALSnapshotTruncate))
			}
		}
		t.Logf("acknowledged %s as %s", value, created.ID)
	}
	require.NoError(t, db.Close())
	older := filepath.Join(dir, "snapshots", "snapshot-a.json")
	newer := filepath.Join(dir, "snapshots", "snapshot-b.json")
	now := time.Now()
	require.NoError(t, os.Chtimes(newer, now.Add(-time.Minute), now.Add(-time.Minute)))
	require.NoError(t, os.Chtimes(older, now, now))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "MANIFEST"), []byte("damaged manifest"), 0o600))

	// Neither a missing snapshot set nor a cut behind the retired WAL
	// may replace the original directory or permanently block a retry.
	for _, file := range []string{newer, older} {
		require.NoError(t, os.Rename(file, file+".saved"))
		failed, err := Open(dir, cfg)
		if failed != nil {
			_ = failed.Close()
		}
		require.Error(t, err)
		require.Nil(t, failed)
		require.NoFileExists(t, historicalRecoveryBaselinePath(dir))
		require.NoFileExists(t, filepath.Join(dir, "recovery-manifest.json"))
		original, err := os.ReadFile(filepath.Join(dir, "MANIFEST"))
		require.NoError(t, err)
		require.Equal(t, "damaged manifest", string(original))
	}
	for _, file := range []string{older, newer} {
		require.NoError(t, os.Rename(file+".saved", file))
	}
	reopened, err := Open(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reopened.Close() })
	for _, value := range []string{"a", "b", "c"} {
		result, err := reopened.ExecuteCypher(t.Context(), "MATCH (n:Doc {value: $value}) RETURN count(n)", map[string]any{"value": value})
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(1)}}, result.Rows, "acknowledged %s", value)
	}
}

func TestEncryptedRecoveryUsesNewestSequenceWhenFileTimesChange(t *testing.T) {
	dir := t.TempDir()
	snapshotDir := filepath.Join(dir, "snapshots")
	walDir := filepath.Join(dir, "wal")
	require.NoError(t, os.MkdirAll(snapshotDir, 0o755))
	key := bytes.Repeat([]byte{0x4e}, storage.SnapshotEncryptionKeySize)
	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate", EncryptionKey: key})
	require.NoError(t, err)
	source := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))

	require.NoError(t, wal.Append(storage.OpCheckpoint, map[string]any{"cut": 1}))
	_, err = source.CreateNode(t.Context(), &storage.Node{ID: "test:a", Labels: []string{"Doc"}})
	require.NoError(t, err)
	older := filepath.Join(snapshotDir, "snapshot-a.json")
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), source, older, storage.SnapshotOptions{Sequence: 1, EncryptionKey: key}))
	require.NoError(t, wal.Append(storage.OpCheckpoint, map[string]any{"cut": 2}))
	_, err = source.CreateNode(t.Context(), &storage.Node{ID: "test:b", Labels: []string{"Doc"}})
	require.NoError(t, err)
	newer := filepath.Join(snapshotDir, "snapshot-b.json")
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), source, newer, storage.SnapshotOptions{Sequence: 2, EncryptionKey: key}))
	require.NoError(t, wal.ManageSnapshot(t.Context(), 2, storage.WALSnapshotTruncate))
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{Node: &storage.Node{ID: "c", Labels: []string{"Doc"}}}, "test"))
	require.NoError(t, wal.Close())
	now := time.Now()
	require.NoError(t, os.Chtimes(newer, now.Add(-time.Minute), now.Add(-time.Minute)))
	require.NoError(t, os.Chtimes(older, now, now))

	recovered, preserved, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dir, storage.BadgerOptions{DataDir: dir, EncryptionKey: key})
	require.NoError(t, err)
	t.Cleanup(func() { _ = recovered.Close() })
	t.Cleanup(func() { _ = os.RemoveAll(preserved) })
	for _, id := range []storage.NodeID{"test:a", "test:b", "test:c"} {
		_, err := recovered.GetNode(t.Context(), id)
		require.NoError(t, err, "acknowledged node %s", id)
	}
}
