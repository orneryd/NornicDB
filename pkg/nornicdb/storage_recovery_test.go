package nornicdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRecoverBadgerFromSnapshotAndWAL_AllowsWALOnlyWhenNoSnapshots(t *testing.T) {
	// Create a fake "data dir" with ONLY a WAL (no snapshots directory/files).
	dataDir, err := os.MkdirTemp("", "nornicdb-auto-recover-*")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dataDir) })

	walDir := filepath.Join(dataDir, "wal")
	wal, err := storage.NewWAL(walDir, nil)
	require.NoError(t, err)

	// Write a simple WAL-only history.
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{
		Node: &storage.Node{
			ID:     storage.NodeID("node-1"), // unprefixed; database is carried in entry.Database
			Labels: []string{"Test"},
			Properties: map[string]any{
				"key": "value",
			},
		},
	}, "test"))
	require.NoError(t, wal.Close())

	storeID, storePath, err := storage.CreatePreparedDatabaseDirectory(dataDir, "dedicated")
	require.NoError(t, err)
	dedicated, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(storePath))
	require.NoError(t, err)
	_, err = dedicated.CreateNode(t.Context(), &storage.Node{ID: "dedicated:keep", Labels: []string{"Keep"}})
	require.NoError(t, err)
	require.NoError(t, dedicated.Close())
	require.NoError(t, storage.SealPreparedDatabase(storePath, storage.PreparedDatabase{Database: "dedicated", Nodes: 1}))

	// Invoke recovery. This will rename dataDir → dataDir.corrupted-* and rebuild.
	badgerOpts := storage.BadgerOptions{DataDir: dataDir}
	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, badgerOpts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = recovered.Close() })
	t.Cleanup(func() { _ = os.RemoveAll(backupDir) })

	// Verify the recovered Badger store contains the node.
	node, err := recovered.GetNode(t.Context(), storage.NodeID("test:node-1"))
	require.NoError(t, err)
	require.NotNil(t, node)
	require.Equal(t, "value", node.Properties["key"])
	storePath, _, err = storage.ReadPreparedDatabase(dataDir, storeID, "dedicated")
	require.NoError(t, err)
	reopened, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(storePath))
	require.NoError(t, err)
	_, err = reopened.GetNode(t.Context(), "dedicated:keep")
	require.NoError(t, err)

	// Sanity: run a small transactional read as well (exercise Badger reads).
	tx, err := recovered.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	require.NotNil(t, tx)
	require.NoError(t, tx.Rollback())
}

func TestStorageRecoveryHelpers_HeuristicsAndArtifacts(t *testing.T) {
	t.Run("autoRecoverOnCorruptionEnabled env variants", func(t *testing.T) {
		orig, had := os.LookupEnv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION")
		t.Cleanup(func() {
			if had {
				_ = os.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", orig)
			} else {
				_ = os.Unsetenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION")
			}
		})

		_ = os.Unsetenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION")
		require.True(t, autoRecoverOnCorruptionEnabled())

		cases := map[string]bool{
			"1":     true,
			"true":  true,
			"yes":   true,
			"on":    true,
			"0":     false,
			"false": false,
			"off":   false,
		}
		for val, expected := range cases {
			require.NoError(t, os.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", val))
			require.Equal(t, expected, autoRecoverOnCorruptionEnabled(), "env=%s", val)
		}
	})

	t.Run("looksLikeCorruption matches known signatures", func(t *testing.T) {
		require.False(t, looksLikeCorruption(nil))
		require.True(t, looksLikeCorruption(fmt.Errorf("manifest checksum mismatch")))
		require.True(t, looksLikeCorruption(fmt.Errorf("badger value log truncate required")))
		require.True(t, looksLikeCorruption(fmt.Errorf("schema: rebuild unique values: decode node: property key id 179 not in dictionary for namespace %q", "nornic")))
		require.False(t, looksLikeCorruption(fmt.Errorf("permission denied")))
	})

	t.Run("only published snapshot files count", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.Mkdir(filepath.Join(dir, "snapshot-dir.json"), 0755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "not-a-snapshot.json"), []byte("{}"), 0644))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "snapshot-ignore.txt"), []byte("{}"), 0644))
		old := filepath.Join(dir, "snapshot-old.json")
		newer := filepath.Join(dir, "snapshot-new.json")
		require.NoError(t, os.WriteFile(old, []byte("{}"), 0644))
		require.NoError(t, os.WriteFile(newer, []byte("{}"), 0644))

		past := time.Now().Add(-2 * time.Hour)
		require.NoError(t, os.Chtimes(old, past, past))
		files, err := storage.RecoverySnapshotFiles(dir)
		require.NoError(t, err)
		require.Len(t, files, 2)
		require.Equal(t, []string{newer, old}, []string{files[0].Path, files[1].Path})
	})

	t.Run("hasRecoverableArtifacts from snapshots and wal files", func(t *testing.T) {
		base := t.TempDir()
		require.False(t, hasRecoverableArtifacts(t.Context(), base, nil))

		snapDir := filepath.Join(base, "snapshots")
		require.NoError(t, os.MkdirAll(snapDir, 0755))
		require.NoError(t, os.WriteFile(filepath.Join(snapDir, "snapshot-1.json"), []byte("{}"), 0644))
		require.True(t, hasRecoverableArtifacts(t.Context(), base, nil))

		base2 := t.TempDir()
		require.NoError(t, os.MkdirAll(filepath.Join(base2, "wal"), 0755))
		require.NoError(t, os.WriteFile(filepath.Join(base2, "wal", "wal.log"), []byte("x"), 0644))
		require.True(t, hasRecoverableArtifacts(t.Context(), base2, nil))

		base3 := t.TempDir()
		segDir := filepath.Join(base3, "wal", "segments")
		require.NoError(t, os.MkdirAll(segDir, 0755))
		require.NoError(t, os.Mkdir(filepath.Join(segDir, "seg-dir-1.wal"), 0755))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "seg-1-2.wal"), []byte("x"), 0644))
		require.True(t, hasRecoverableArtifacts(t.Context(), base3, nil))
	})
}

func TestRecoverableArtifactsRequirePostRestoreSnapshot(t *testing.T) {
	dataDir := t.TempDir()
	snapshotDir := filepath.Join(dataDir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshotDir, 0o755))
	oldSnapshot := filepath.Join(snapshotDir, "snapshot-old.json")
	require.NoError(t, os.WriteFile(oldSnapshot, []byte("{}"), 0o600))
	past := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(oldSnapshot, past, past))
	require.NoError(t, os.MkdirAll(filepath.Join(dataDir, "wal"), 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "wal", "wal.log"), []byte("old wal"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "native-restore.marker"), []byte("restored"), 0o600))
	require.False(t, hasRecoverableArtifacts(t.Context(), dataDir, nil))
	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.ErrorContains(t, err, "refusing stale WAL recovery")
	require.Nil(t, recovered)
	require.Empty(t, backupDir)
	require.FileExists(t, oldSnapshot)

	newSnapshot := filepath.Join(snapshotDir, "snapshot-new.json")
	require.NoError(t, os.WriteFile(newSnapshot, []byte("{}"), 0o600))
	future := time.Now().Add(time.Second)
	require.NoError(t, os.Chtimes(newSnapshot, future, future))
	require.True(t, hasRecoverableArtifacts(t.Context(), dataDir, nil))
}

func TestReadNativeRestore(t *testing.T) {
	dataDir := t.TempDir()
	marker := filepath.Join(dataDir, nativeRestoreMarker)
	restore, err := readNativeRestore(dataDir)
	require.NoError(t, err)
	require.Nil(t, restore, "never restored")

	require.NoError(t, os.WriteFile(marker, []byte(time.Now().UTC().Format(time.RFC3339Nano)), 0o600))
	info, err := os.Stat(marker)
	require.NoError(t, err)
	restore, err = readNativeRestore(dataDir)
	require.NoError(t, err)
	require.Equal(t, &storage.NativeRestore{At: info.ModTime()}, restore, "an old marker has only its time")

	for _, sequence := range []uint64{0, 42} {
		data, err := json.Marshal(nativeRestoreBoundary{RestoredAt: time.Now().UTC(), WALSequence: sequence})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(marker, data, 0o600))
		restore, err = readNativeRestore(dataDir)
		require.NoError(t, err)
		require.Equal(t, &storage.NativeRestore{Through: sequence}, restore)
	}

	require.NoError(t, os.WriteFile(marker, []byte(`{"restored_at":"2026-11-24T00:00:00Z"}`), 0o600))
	restore, err = readNativeRestore(dataDir)
	require.ErrorContains(t, err, "no WAL sequence")
	require.NotNil(t, restore, "a damaged marker still says that the store was replaced")
}

func TestRecoverBadgerFromSnapshotAndWAL_HandlesEmptyRecoveryInputs(t *testing.T) {
	dataDir := t.TempDir()
	opts := storage.BadgerOptions{DataDir: dataDir}
	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, opts)
	require.NoError(t, err)
	require.NotNil(t, recovered)
	require.NotEmpty(t, backupDir)
	t.Cleanup(func() { _ = recovered.Close() })
	t.Cleanup(func() { _ = os.RemoveAll(backupDir) })

	nodes, err := recovered.AllNodes(context.Background())
	require.NoError(t, err)
	require.Empty(t, nodes)
}

func TestRecoverBadgerFromSnapshotAndWAL_RejectsEmptyReplayOfExistingStore(t *testing.T) {
	dataDir := t.TempDir()
	store, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(dataDir))
	if store != nil {
		fixtureowner.Own(t, store)
	}
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{
		ID: storage.NodeID("nornic:preserved"), Labels: []string{"Doc"},
		Properties: map[string]interface{}{"name": "preserved"},
	})
	require.NoError(t, err)
	require.NoError(t, store.Close())

	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	if recovered != nil {
		t.Cleanup(func() { _ = recovered.Close() })
	}
	if backupDir != "" {
		t.Cleanup(func() { _ = os.RemoveAll(backupDir) })
	}
	require.Error(t, err)
	require.Nil(t, recovered)
	require.NotEmpty(t, backupDir)
	require.FileExists(t, filepath.Join(backupDir, "MANIFEST"))
}

func TestRecoverBadgerFromSnapshotAndWAL_SnapshotAndWALReplay(t *testing.T) {
	dataDir := t.TempDir()
	walDir := filepath.Join(dataDir, "wal")
	snapshotDir := filepath.Join(dataDir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshotDir, 0755))

	wal, err := storage.NewWAL(walDir, &storage.WALConfig{Dir: walDir, SyncMode: "immediate"})
	require.NoError(t, err)

	mem := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	ns := storage.NewNamespacedEngine(mem, "test")
	_, err = ns.CreateNode(t.Context(), &storage.Node{
		ID:     "seed-1",
		Labels: []string{"Doc"},
		Properties: map[string]any{
			"content": "from-snapshot",
		},
	})
	require.NoError(t, err)
	_, err = ns.CreateNode(t.Context(), &storage.Node{
		ID:     "seed-2",
		Labels: []string{"Doc"},
		Properties: map[string]any{
			"content": "from-snapshot-2",
		},
	})
	require.NoError(t, err)
	require.NoError(t, ns.CreateEdge(t.Context(), &storage.Edge{
		ID:        "edge-1",
		StartNode: "seed-1",
		EndNode:   "seed-2",
		Type:      "LINK",
	}))

	snapshot, err := wal.CreateSnapshot(mem)
	require.NoError(t, err)
	snapshotPath := filepath.Join(snapshotDir, "snapshot-current.json")
	require.NoError(t, storage.SaveStreamingSnapshot(context.Background(), mem, snapshotPath, storage.SnapshotOptions{
		Sequence: snapshot.Sequence,
	}))

	// Post-snapshot write must be replayed from WAL.
	require.NoError(t, wal.AppendWithDatabase(storage.OpCreateNode, storage.WALNodeData{
		Node: &storage.Node{
			ID:     "after-1",
			Labels: []string{"Doc"},
			Properties: map[string]any{
				"content": "from-wal",
			},
		},
	}, "test"))
	require.NoError(t, wal.Close())

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	store, preserved, err := recoverBadgerFromSnapshotAndWAL(canceled, dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, store)
	require.Empty(t, preserved)
	require.FileExists(t, snapshotPath, "pre-accept cancellation leaves recovery inputs in place")

	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.NoError(t, err)
	require.NotNil(t, recovered)
	require.NotEmpty(t, backupDir)
	t.Cleanup(func() { _ = recovered.Close() })
	t.Cleanup(func() { _ = os.RemoveAll(backupDir) })

	snapNode, err := recovered.GetNode(t.Context(), storage.NodeID("test:seed-1"))
	require.NoError(t, err)
	require.Equal(t, "from-snapshot", snapNode.Properties["content"])

	walNode, err := recovered.GetNode(t.Context(), storage.NodeID("test:after-1"))
	require.NoError(t, err)
	require.Equal(t, "from-wal", walNode.Properties["content"])

	edge, err := recovered.GetEdge(t.Context(), storage.EdgeID("test:edge-1"))
	require.NoError(t, err)
	require.Equal(t, storage.NodeID("test:seed-1"), edge.StartNode)
	require.Equal(t, storage.NodeID("test:seed-2"), edge.EndNode)

	manifestBytes, err := os.ReadFile(filepath.Join(backupDir, "recovery-manifest.json"))
	require.NoError(t, err)
	var manifest RecoveryStatus
	require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
	require.Equal(t, RecoveryPhaseComplete, manifest.Phase)
	require.True(t, manifest.SnapshotStreaming)
	require.Equal(t, uint64(2), manifest.SnapshotNodes)
	require.Equal(t, uint64(1), manifest.SnapshotEdges)
	require.NotZero(t, manifest.CompletedAt)
}

func TestRecoverBadgerFromSnapshotAndWAL_ReplayFailureWritesUnavailableManifest(t *testing.T) {
	dataDir := t.TempDir()
	walDir := filepath.Join(dataDir, "wal")
	require.NoError(t, os.MkdirAll(walDir, 0755))
	wal, err := storage.NewWAL(walDir, nil)
	require.NoError(t, err)
	require.NoError(t, wal.Append(storage.OperationType("invalid-test-operation"), map[string]any{"value": true}))
	require.NoError(t, wal.Close())

	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{DataDir: dataDir})
	require.Error(t, err)
	require.Nil(t, recovered)
	var unavailable *StoreUnavailableError
	require.True(t, errors.As(err, &unavailable))
	require.Equal(t, RecoveryPhaseReplay, unavailable.Status.Phase)

	manifestBytes, readErr := os.ReadFile(filepath.Join(backupDir, "recovery-manifest.json"))
	require.NoError(t, readErr)
	var manifest RecoveryStatus
	require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
	require.Equal(t, RecoveryPhaseReplay, manifest.Phase)
	require.NotEmpty(t, manifest.Error)
	require.NotZero(t, manifest.CompletedAt)

	unavailableMarker, readErr := readRecoveryManifest(dataDir)
	require.NoError(t, readErr)
	require.Equal(t, RecoveryPhaseReplay, unavailableMarker.Phase)
	require.Equal(t, backupDir, unavailableMarker.PreservedDataDir)
}

// TestRecoverBadgerFromSnapshotAndWAL_RestoresLargeSetsInChunks covers chunked
// snapshot recovery for the node and edge populations. Both cases share the data
// dir, snapshot file, LowMemory recovery options and backup-dir cleanup.
func TestRecoverBadgerFromSnapshotAndWAL_RestoresLargeSetsInChunks(t *testing.T) {
	for _, tc := range []struct {
		name          string
		buildSnapshot func() *storage.Snapshot
		verify        func(t *testing.T, recovered *storage.BadgerEngine)
	}{
		{
			name: "TestRecoverBadgerFromSnapshotAndWAL_RestoresLargeNodeSetInChunks",
			buildSnapshot: func() *storage.Snapshot {
				const nodeCount = 12000
				nodes := make([]*storage.Node, 0, nodeCount)
				for i := 0; i < nodeCount; i++ {
					nodes = append(nodes, &storage.Node{
						ID:     storage.NodeID(fmt.Sprintf("test:node-%03d", i)),
						Labels: []string{"Recovered"},
						Properties: map[string]any{
							"payload": strings.Repeat("x", 128),
						},
					})
				}
				return &storage.Snapshot{
					Sequence:  1,
					Timestamp: time.Now(),
					Nodes:     nodes,
					Version:   "1.0",
				}
			},
			verify: func(t *testing.T, recovered *storage.BadgerEngine) {
				recoveredNodes, err := recovered.AllNodes(context.Background())
				require.NoError(t, err)
				require.Len(t, recoveredNodes, 12000)

				node, err := recovered.GetNode(t.Context(), storage.NodeID("test:node-047"))
				require.NoError(t, err)
				require.Equal(t, strings.Repeat("x", 128), node.Properties["payload"])
			},
		},
		{
			name: "TestRecoverBadgerFromSnapshotAndWAL_RestoresLargeEdgeSetInChunks",
			buildSnapshot: func() *storage.Snapshot {
				nodes := []*storage.Node{
					{ID: "test:start", Labels: []string{"Recovered"}},
					{ID: "test:end", Labels: []string{"Recovered"}},
				}
				const edgeCount = 12000
				edges := make([]*storage.Edge, 0, edgeCount)
				for i := 0; i < edgeCount; i++ {
					edges = append(edges, &storage.Edge{
						ID:        storage.EdgeID(fmt.Sprintf("test:edge-%05d", i)),
						StartNode: "test:start",
						EndNode:   "test:end",
						Type:      "RECOVERED",
						Properties: map[string]any{
							"payload": strings.Repeat("x", 128),
						},
					})
				}
				return &storage.Snapshot{
					Sequence:  1,
					Timestamp: time.Now(),
					Nodes:     nodes,
					Edges:     edges,
					Version:   "1.0",
				}
			},
			verify: func(t *testing.T, recovered *storage.BadgerEngine) {
				recoveredEdges, err := recovered.AllEdges(context.Background())
				require.NoError(t, err)
				require.Len(t, recoveredEdges, 12000)

				edge, err := recovered.GetEdge(t.Context(), storage.EdgeID("test:edge-00047"))
				require.NoError(t, err)
				require.Equal(t, storage.NodeID("test:start"), edge.StartNode)
				require.Equal(t, storage.NodeID("test:end"), edge.EndNode)
				require.Equal(t, strings.Repeat("x", 128), edge.Properties["payload"])
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataDir := t.TempDir()
			snapshotDir := filepath.Join(dataDir, "snapshots")
			require.NoError(t, os.MkdirAll(snapshotDir, 0755))

			require.NoError(t, storage.SaveSnapshot(tc.buildSnapshot(), filepath.Join(snapshotDir, "snapshot-current.json")))

			recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, storage.BadgerOptions{
				DataDir:   dataDir,
				LowMemory: true,
			})
			require.NoError(t, err)
			require.NotNil(t, recovered)
			require.NotEmpty(t, backupDir)
			t.Cleanup(func() { _ = recovered.Close() })
			t.Cleanup(func() { _ = os.RemoveAll(backupDir) })

			tc.verify(t, recovered)
		})
	}
}

func TestRecoverBadgerFromSnapshotAndWAL_WALReplayError(t *testing.T) {
	// Use a file path as dataDir so walDir cannot be opened as a proper directory.
	filePath := filepath.Join(t.TempDir(), "not-a-dir")
	require.NoError(t, os.WriteFile(filePath, []byte("x"), 0644))

	opts := storage.BadgerOptions{DataDir: filePath}
	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), filePath, opts)
	require.Error(t, err)
	var unavailable *StoreUnavailableError
	require.True(t, errors.As(err, &unavailable))
	require.Equal(t, RecoveryPhaseInspect, unavailable.Status.Phase)
	require.Contains(t, err.Error(), "recovery failed")
	require.Nil(t, recovered)
	require.Empty(t, backupDir)
}

func TestRecoverBadgerFromSnapshotAndWAL_PreserveDirRenameFailure(t *testing.T) {
	// Missing directories are rejected before any preservation or rebuild work begins.
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	opts := storage.BadgerOptions{DataDir: dataDir}
	recovered, backupDir, err := recoverBadgerFromSnapshotAndWAL(t.Context(), dataDir, opts)
	require.Error(t, err)
	var unavailable *StoreUnavailableError
	require.True(t, errors.As(err, &unavailable))
	require.Equal(t, RecoveryPhaseInspect, unavailable.Status.Phase)
	require.Nil(t, recovered)
	require.Empty(t, backupDir)
}

func TestPreserveCorruptedDataDir_FallsBackForMountRoot(t *testing.T) {
	for _, code := range []syscall.Errno{syscall.EBUSY, syscall.EACCES, syscall.EPERM, syscall.EROFS} {
		t.Run(code.Error(), func(t *testing.T) {
			dataDir := t.TempDir()
			writeMountRecoveryFixture(t, dataDir)
			siblingBackup := dataDir + ".corrupted-test"
			rename := func(oldPath, newPath string) error {
				if oldPath == dataDir {
					return &os.PathError{Op: "rename", Path: oldPath, Err: code}
				}
				return os.Rename(oldPath, newPath)
			}

			backupDir, err := preserveCorruptedDataDir(dataDir, siblingBackup, rename)
			require.NoError(t, err)
			require.Equal(t, filepath.Join(dataDir, "."+filepath.Base(siblingBackup)), backupDir)
			require.NoFileExists(t, dataDir+".recovery-pending")
			status, err := readRecoveryManifest(dataDir)
			require.NoError(t, err)
			require.Equal(t, RecoveryPhasePreserve, status.Phase)
			require.Equal(t, backupDir, status.PreservedDataDir)

			_, err = os.Stat(dataDir)
			require.NoError(t, err, "the mount root must remain in place")
			require.FileExists(t, filepath.Join(backupDir, "MANIFEST"))
			require.FileExists(t, filepath.Join(backupDir, "wal", "wal.log"))
			require.NoFileExists(t, filepath.Join(dataDir, "MANIFEST"))
		})
	}
}
