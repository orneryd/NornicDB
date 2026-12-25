package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testIDCounter int64

// A tiny online backup should not allocate a fleet of 32 MiB stream buffers
// before it writes its first record. Include the framing writer and leave
// room for unrelated runtime allocations; the default eight producers alone
// allocate 256 MiB.
func TestBackupSmallStoreBufferBudget(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:backup", Labels: []string{"Item"}})
	require.NoError(t, err)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	require.NoError(t, engine.BackupTo(t.Context(), io.Discard))
	runtime.ReadMemStats(&after)
	t.Logf("allocated %.1f MiB", float64(after.TotalAlloc-before.TotalAlloc)/(1<<20))
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(192<<20))
}

func TestBadgerEngine_Backup(t *testing.T) {
	t.Run("backup empty database", func(t *testing.T) {
		// Create temporary directory for database
		dbDir := t.TempDir()
		backupPath := filepath.Join(t.TempDir(), "backup.bin")

		// Create engine
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dbDir))
		require.NoError(t, err)
		defer engine.Close()

		// Create backup
		err = engine.Backup(backupPath)
		require.NoError(t, err)

		// Verify backup file exists
		info, err := os.Stat(backupPath)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, info.Size(), int64(0))
	})

	t.Run("backup with data", func(t *testing.T) {
		// Create temporary directory for database
		dbDir := t.TempDir()
		backupPath := filepath.Join(t.TempDir(), "backup.bin")

		// Create engine and add data
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dbDir))
		require.NoError(t, err)
		defer engine.Close()

		// Add test nodes
		for i := 0; i < 100; i++ {
			node := &Node{
				ID:         NodeID(generateUniqueTestID()),
				Labels:     []string{"TestNode"},
				Properties: map[string]interface{}{"index": i, "name": "test"},
			}
			_, err := engine.CreateNode(t.Context(), node)
			require.NoError(t, err)
		}

		// Add test edges
		nodes, _ := engine.GetNodesByLabel(context.Background(), "TestNode")
		for i := 0; i < len(nodes)-1; i++ {
			edge := &Edge{
				ID:         EdgeID(generateUniqueTestID()),
				StartNode:  nodes[i].ID,
				EndNode:    nodes[i+1].ID,
				Type:       "CONNECTS",
				Properties: map[string]interface{}{"weight": i},
			}
			require.NoError(t, engine.CreateEdge(t.Context(), edge))
		}

		// Create backup
		err = engine.Backup(backupPath)
		require.NoError(t, err)

		// Verify backup file exists and has content
		info, err := os.Stat(backupPath)
		require.NoError(t, err)
		assert.Greater(t, info.Size(), int64(1000)) // Should be substantial
	})

	t.Run("backup to invalid path", func(t *testing.T) {
		dbDir := t.TempDir()
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dbDir))
		require.NoError(t, err)
		defer engine.Close()

		// Try to backup to invalid path
		err = engine.Backup("/nonexistent/dir/backup.bin")
		assert.Error(t, err)
	})

	t.Run("backup closed engine", func(t *testing.T) {
		dbDir := t.TempDir()
		backupPath := filepath.Join(t.TempDir(), "backup.bin")

		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dbDir))
		if engine != nil {
			fixtureowner.Own(t, engine)
		}
		require.NoError(t, err)
		engine.Close()

		// Try to backup closed engine
		err = engine.Backup(backupPath)
		assert.ErrorIs(t, err, ErrStorageClosed)
	})
}

func TestBadgerEngine_RestoreNativeStream(t *testing.T) {
	sourceDir := t.TempDir()
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(sourceDir))
	require.NoError(t, err)
	defer source.Close()

	nodeID := NodeID("backup:n1")
	_, err = source.CreateNode(t.Context(), &Node{
		ID:         nodeID,
		Labels:     []string{"Backup"},
		Properties: map[string]interface{}{"name": "source"},
	})
	require.NoError(t, err)
	require.NoError(t, source.CreateEdge(t.Context(), &Edge{
		ID:        EdgeID("backup:e1"),
		StartNode: nodeID,
		EndNode:   nodeID,
		Type:      "SELF",
	}))

	backupPath := filepath.Join(t.TempDir(), "nornicdb.backup")
	require.NoError(t, source.Backup(backupPath))
	backupBytes, err := os.ReadFile(backupPath)
	require.NoError(t, err)
	require.NotEmpty(t, backupBytes)
	require.NotEqual(t, byte('{'), backupBytes[0])

	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer target.Close()
	require.NoError(t, target.Restore(backupPath))

	node, err := target.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, "source", node.Properties["name"])
	edges, err := target.ReadAdjacentEdges(context.Background(), AdjacentEdgeRead{Node: nodeID})
	require.NoError(t, err)
	require.Len(t, edges, 1)
}

func TestStageNativeBackupEncryptsTemporaryCopy(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	secret := "unique-restore-stage-secret-91b782b8"
	_, err = source.CreateNode(t.Context(), &Node{ID: NodeID("backup:secret"), Properties: map[string]interface{}{"secret": secret}})
	require.NoError(t, err)
	var backup bytes.Buffer
	require.NoError(t, source.BackupTo(t.Context(), &backup))
	stage, err := stageNativeBackup(t.Context(), bytes.NewReader(backup.Bytes()), false)
	require.NoError(t, err)
	defer stage.close()
	onDisk, err := os.ReadFile(stage.file.Name())
	require.NoError(t, err)
	require.False(t, bytes.Contains(onDisk, []byte(secret)))
	reader, err := stage.reader()
	require.NoError(t, err)
	decoded, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, backup.Bytes()[len(nativeBackupV2Prefix):len(backup.Bytes())-nativeBackupV2FooterSize], decoded)
}

func TestBadgerEngine_RestoreTruncatedBackupKeepsLiveData(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	for i := 0; i < 12; i++ {
		_, err = source.CreateNode(t.Context(), &Node{
			ID: NodeID(fmt.Sprintf("backup:source-%d", i)), Labels: []string{"Source"},
			Properties: map[string]interface{}{"name": fmt.Sprintf("source-%d", i)},
		})
		require.NoError(t, err)
	}
	backupPath := filepath.Join(t.TempDir(), "source.backup")
	require.NoError(t, source.Backup(backupPath))
	backup, err := os.ReadFile(backupPath)
	require.NoError(t, err)
	require.Greater(t, len(backup), 100)
	badPath := filepath.Join(t.TempDir(), "truncated.backup")
	require.NoError(t, os.WriteFile(badPath, backup[:len(backup)/2], 0600))

	targetDir := t.TempDir()
	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(targetDir))
	require.NoError(t, err)
	defer target.Close()
	_, err = target.CreateNode(t.Context(), &Node{
		ID: NodeID("backup:live"), Labels: []string{"Live"},
		Properties: map[string]interface{}{"name": "must survive"},
	})
	require.NoError(t, err)

	require.Error(t, target.Restore(badPath))
	node, err := target.GetNode(t.Context(), NodeID("backup:live"))
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
	require.Error(t, target.RestoreFrom(t.Context(), bytes.NewReader(backup[:len(backup)/2])))
	node, err = target.GetNode(t.Context(), NodeID("backup:live"))
	require.NoError(t, err)
	require.Equal(t, "must survive", node.Properties["name"])
}

func TestBadgerEngine_RestoreCompleteFramePrefixKeepsLiveData(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	for i := 0; i < 256; i++ {
		_, err := source.CreateNode(t.Context(), &Node{
			ID: NodeID(fmt.Sprintf("backup:source-%d", i)), Labels: []string{"Source"},
			Properties: map[string]interface{}{"name": fmt.Sprintf("source-%d", i)},
		})
		require.NoError(t, err)
	}
	var backup bytes.Buffer
	require.NoError(t, source.BackupTo(t.Context(), &backup))
	data := backup.Bytes()
	start := 0
	if bytes.HasPrefix(data, []byte(projectedNativeBackupPrefix)) {
		start += len(projectedNativeBackupPrefix)
	}
	if bytes.HasPrefix(data[start:], []byte("NDB-NATIVE-V2\n")) {
		start += len("NDB-NATIVE-V2\n")
	}
	require.GreaterOrEqual(t, len(data)-start, 8)
	firstSize := binary.LittleEndian.Uint64(data[start : start+8])
	require.Less(t, firstSize, uint64(len(data)-start-8))
	cut := start + 8 + int(firstSize)
	require.Less(t, cut, len(data), "backup must contain more than the first complete frame")

	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer target.Close()
	_, err = target.CreateNode(t.Context(), &Node{ID: NodeID("backup:live"), Labels: []string{"Live"}})
	require.NoError(t, err)
	require.Error(t, target.RestoreFrom(t.Context(), bytes.NewReader(data[:cut])))
	_, err = target.GetNode(t.Context(), NodeID("backup:live"))
	require.NoError(t, err)
}

func TestBadgerEngine_LegacyNativeBackupRequiresOfflineDestination(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	_, err = source.CreateNode(t.Context(), &Node{ID: NodeID("backup:historical"), Labels: []string{"Historical"}})
	require.NoError(t, err)
	var raw bytes.Buffer
	_, err = source.db.Backup(&raw, 0)
	require.NoError(t, err)
	require.NotEmpty(t, raw.Bytes())
	require.NotContains(t, raw.String(), nativeBackupV2Prefix)

	live, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer live.Close()
	_, err = live.CreateNode(t.Context(), &Node{ID: NodeID("backup:live"), Labels: []string{"Live"}})
	require.NoError(t, err)
	require.Error(t, live.RestoreFrom(t.Context(), bytes.NewReader(raw.Bytes())))
	require.Error(t, live.RestoreLegacyFrom(t.Context(), bytes.NewReader(raw.Bytes())))
	_, err = live.GetNode(t.Context(), NodeID("backup:live"))
	require.NoError(t, err)

	offline, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{
		DataDir: t.TempDir(), AllowLegacyRestore: true,
	}))
	require.NoError(t, err)
	defer offline.Close()
	require.NoError(t, offline.RestoreLegacyFrom(t.Context(), bytes.NewReader(raw.Bytes())))
	_, err = offline.GetNode(t.Context(), NodeID("backup:historical"))
	require.NoError(t, err)

	// An explicit legacy opt-in cannot be applied to an already-created store.
	// Its complete-frame prefix still cannot prove that the source was complete.
	existingDir := t.TempDir()
	existing, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(existingDir))
	require.NoError(t, err)
	_, err = existing.CreateNode(t.Context(), &Node{ID: NodeID("backup:existing"), Labels: []string{"Existing"}})
	require.NoError(t, err)
	require.NoError(t, existing.Close())
	require.NoError(t, os.WriteFile(filepath.Join(existingDir, BadgerEncryptionSuiteFile), []byte("staged-marker"), 0600))
	_, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: existingDir, AllowLegacyRestore: true}))
	require.ErrorContains(t, err, "destination is not new")
}

func TestBadgerEngine_RestoreRejectsChangedCompletionProof(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	_, err = source.CreateNode(t.Context(), &Node{ID: NodeID("backup:source"), Labels: []string{"Source"}})
	require.NoError(t, err)
	var backup bytes.Buffer
	require.NoError(t, source.BackupTo(t.Context(), &backup))

	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer target.Close()
	_, err = target.CreateNode(t.Context(), &Node{ID: NodeID("backup:live"), Labels: []string{"Live"}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name string
		make func([]byte) []byte
	}{
		{"digest", func(data []byte) []byte { data[len(data)-1] ^= 1; return data }},
		{"trailing-bytes", func(data []byte) []byte { return append(data, 1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := tc.make(bytes.Clone(backup.Bytes()))
			require.Error(t, target.RestoreFrom(t.Context(), bytes.NewReader(data)))
			_, err := target.GetNode(t.Context(), NodeID("backup:live"))
			require.NoError(t, err)
		})
	}
}

func TestBadgerEngine_RestoreMalformedLengthKeepsLiveData(t *testing.T) {
	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer target.Close()
	_, err = target.CreateNode(t.Context(), &Node{ID: NodeID("backup:live"), Labels: []string{"Live"}})
	require.NoError(t, err)
	badPath := filepath.Join(t.TempDir(), "invalid.backup")
	require.NoError(t, os.WriteFile(badPath, []byte{255, 255, 255, 255, 255, 255, 255, 255}, 0600))
	var restoreErr error
	require.NotPanics(t, func() { restoreErr = target.Restore(badPath) })
	require.Error(t, restoreErr)
	_, err = target.GetNode(t.Context(), NodeID("backup:live"))
	require.NoError(t, err)
}

func TestBadgerEngine_RestoreReloadsSchema(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()

	sourceSchema := source.GetSchemaForNamespace("nornic")
	require.NoError(t, sourceSchema.AddUniqueConstraint("doc_key", "Doc", "key"))
	_, err = source.CreateNode(t.Context(), &Node{
		ID: NodeID("nornic:doc1"), Labels: []string{"Doc"},
		Properties: map[string]interface{}{"key": "k1"},
	})
	require.NoError(t, err)

	backupPath := filepath.Join(t.TempDir(), "schema.backup")
	require.NoError(t, source.Backup(backupPath))

	targetDir := t.TempDir()
	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(targetDir))
	if target != nil {
		fixtureowner.Own(t, target)
	}
	require.NoError(t, err)
	require.NoError(t, target.Restore(backupPath))
	require.Len(t, schemaDefinitionForTest(t, target.GetSchemaForNamespace("nornic")).Constraints, 1)
	_, err = target.CreateNode(t.Context(), &Node{
		ID: NodeID("nornic:doc2"), Labels: []string{"Doc"},
		Properties: map[string]interface{}{"key": "k1"},
	})
	require.Error(t, err)
	require.NoError(t, target.Close())

	reopened, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(targetDir))
	require.NoError(t, err)
	defer reopened.Close()
	require.Len(t, schemaDefinitionForTest(t, reopened.GetSchemaForNamespace("nornic")).Constraints, 1)
}

func TestBadgerEngine_RestoreReplacesTargetSystemRecords(t *testing.T) {
	source, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	defer source.Close()
	_, err = source.CreateNode(t.Context(), &Node{
		ID: NodeID("system:source"), Properties: map[string]interface{}{"source_key": "source"},
	})
	require.NoError(t, err)
	backupPath := filepath.Join(t.TempDir(), "system.backup")
	require.NoError(t, source.Backup(backupPath))

	targetDir := t.TempDir()
	target, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(targetDir))
	if target != nil {
		fixtureowner.Own(t, target)
	}
	require.NoError(t, err)
	_, err = target.CreateNode(t.Context(), &Node{
		ID: NodeID("system:target"), Properties: map[string]interface{}{"target_key": "target"},
	})
	require.NoError(t, err)
	require.NoError(t, target.Restore(backupPath))
	_, err = target.GetNode(t.Context(), NodeID("system:target"))
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, target.Close())

	reopened, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(targetDir))
	require.NoError(t, err)
	defer reopened.Close()
	_, err = reopened.GetNode(t.Context(), NodeID("system:source"))
	require.NoError(t, err)
	_, err = reopened.GetNode(t.Context(), NodeID("system:target"))
	require.ErrorIs(t, err, ErrNotFound)
}

func generateUniqueTestID() string {
	id := atomic.AddInt64(&testIDCounter, 1)
	return prefixTestID(fmt.Sprintf("test-backup-%d-%d", os.Getpid(), id))
}
