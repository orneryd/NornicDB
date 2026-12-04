package nornicdb

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"

	nornicConfig "github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/inference"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type failingCloseEngine struct {
	storage.Engine
	closeErr error
}

func (f *failingCloseEngine) Close() error {
	return f.closeErr
}

type restoreFailEngine struct {
	storage.Engine
	createNodeErr error
	updateNodeErr error
	createEdgeErr error
	updateEdgeErr error
}

type allNodesErrorEngine struct {
	storage.Engine
	allNodesErr error
}

type temporalMaintenanceTestEngine struct {
	storage.Engine
	rebuildCalls      int
	pruneCalls        int
	rebuildErr        error
	pruneErr          error
	pruneResult       int64
	lastPrune         storage.TemporalPruneOptions
	mvccRebuildCalls  int
	mvccPruneCalls    int
	mvccRebuildErr    error
	mvccPruneErr      error
	mvccPruneResult   int64
	lastMVCCPrune     storage.MVCCPruneOptions
	lifecycleStatus   map[string]interface{}
	lifecycleErr      error
	lifecyclePruneCtx context.Context
	lifecyclePaused   int
	lifecycleResumed  int
}

func (e *allNodesErrorEngine) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	if e.allNodesErr != nil {
		return nil, e.allNodesErr
	}
	return e.Engine.AllNodes(ctx)
}

func (e *temporalMaintenanceTestEngine) RebuildTemporalIndexes(ctx context.Context) error {
	e.rebuildCalls++
	return e.rebuildErr
}

func (e *temporalMaintenanceTestEngine) PruneTemporalHistory(ctx context.Context, opts storage.TemporalPruneOptions) (int64, error) {
	e.pruneCalls++
	e.lastPrune = opts
	return e.pruneResult, e.pruneErr
}

func (e *temporalMaintenanceTestEngine) RebuildMVCCHeads(ctx context.Context) error {
	e.mvccRebuildCalls++
	return e.mvccRebuildErr
}

func (e *temporalMaintenanceTestEngine) PruneMVCCVersions(ctx context.Context, opts storage.MVCCPruneOptions) (int64, error) {
	e.mvccPruneCalls++
	e.lastMVCCPrune = opts
	return e.mvccPruneResult, e.mvccPruneErr
}

func (e *temporalMaintenanceTestEngine) RegisterSnapshotReader(info storage.SnapshotReaderInfo) func() {
	_ = info
	return func() {}
}

func (e *temporalMaintenanceTestEngine) LifecycleStatus() map[string]interface{} {
	if e.lifecycleStatus == nil {
		return map[string]interface{}{"enabled": false}
	}
	status := make(map[string]interface{}, len(e.lifecycleStatus))
	for key, value := range e.lifecycleStatus {
		status[key] = value
	}
	return status
}

func (e *temporalMaintenanceTestEngine) TriggerPruneNow(ctx context.Context) error {
	e.lifecyclePruneCtx = ctx
	return e.lifecycleErr
}

func (e *temporalMaintenanceTestEngine) PauseLifecycle() {
	e.lifecyclePaused++
}

func (e *temporalMaintenanceTestEngine) ResumeLifecycle() {
	e.lifecycleResumed++
}

type closeErrReplicator struct {
	shutdownErr error
}

func (r *closeErrReplicator) Start(ctx context.Context) error { return nil }
func (r *closeErrReplicator) Apply(ctx context.Context, cmd *replication.Command, timeout time.Duration) error {
	return nil
}
func (r *closeErrReplicator) ApplyBatch(ctx context.Context, cmds []*replication.Command, timeout time.Duration) error {
	return nil
}
func (r *closeErrReplicator) IsLeader() bool                          { return true }
func (r *closeErrReplicator) LeaderAddr() string                      { return "" }
func (r *closeErrReplicator) LeaderID() string                        { return "" }
func (r *closeErrReplicator) Health() *replication.HealthStatus       { return nil }
func (r *closeErrReplicator) WaitForLeader(ctx context.Context) error { return nil }
func (r *closeErrReplicator) LifetimeContext() context.Context        { return context.Background() }
func (r *closeErrReplicator) Shutdown() error                         { return r.shutdownErr }
func (r *closeErrReplicator) Mode() replication.ReplicationMode       { return replication.ModeStandalone }
func (r *closeErrReplicator) NodeID() string                          { return "n1" }

type closeErrTransport struct {
	closeErr error
}

func (t *closeErrTransport) Connect(ctx context.Context, addr string) (replication.PeerConnection, error) {
	return nil, nil
}
func (t *closeErrTransport) Listen(ctx context.Context, addr string, handler replication.ConnectionHandler) error {
	return nil
}
func (t *closeErrTransport) Close() error { return t.closeErr }

type nilSchemaEngine struct {
	storage.Engine
}

func (e *nilSchemaEngine) GetSchema() *storage.SchemaManager {
	return nil
}

func (e *restoreFailEngine) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	if e.createNodeErr != nil {
		return "", e.createNodeErr
	}
	return e.Engine.CreateNode(ctx, node)
}

func (e *restoreFailEngine) UpdateNode(ctx context.Context, updateRequest storage.NodeUpdateRequest) error {
	if e.updateNodeErr != nil {
		return e.updateNodeErr
	}
	return e.Engine.UpdateNode(ctx, updateRequest)
}

func (e *restoreFailEngine) CreateEdge(ctx context.Context, edge *storage.Edge) error {
	if e.createEdgeErr != nil {
		return e.createEdgeErr
	}
	return e.Engine.CreateEdge(ctx, edge)
}

func (e *restoreFailEngine) UpdateEdge(ctx context.Context, updateRequest storage.EdgeUpdateRequest) error {
	if e.updateEdgeErr != nil {
		return e.updateEdgeErr
	}
	return e.Engine.UpdateEdge(ctx, updateRequest)
}

func TestOpen(t *testing.T) {
	t.Run("with nil config uses defaults", func(t *testing.T) {
		tmpDir := t.TempDir() // Auto-cleanup after test
		db, err := Open(tmpDir, plaintextTestConfig())
		require.NoError(t, err)
		require.NotNil(t, db)
		defer db.Close()

		assert.Equal(t, tmpDir, db.config.Database.DataDir)
		assert.False(t, db.config.Memory.DecayEnabled)
		assert.True(t, db.config.Memory.AutoLinksEnabled)
		assert.NotNil(t, db.storage)
		inferEngine, err := db.GetOrCreateInferenceService(db.defaultDatabaseName(), db.storage)
		require.NoError(t, err)
		assert.NotNil(t, inferEngine)
	})

	t.Run("with custom config", func(t *testing.T) {
		tmpDir := t.TempDir() // Auto-cleanup after test
		config := &Config{
			Database: nornicConfig.DatabaseConfig{EncryptionPassword: externalTestPassword},
			Memory: nornicConfig.MemoryConfig{
				DecayEnabled:     false,
				AutoLinksEnabled: false,
			},
		}
		db, err := Open(tmpDir, config)
		require.NoError(t, err)
		require.NotNil(t, db)
		defer db.Close()

		assert.Equal(t, tmpDir, db.config.Database.DataDir)
		inferEngine, err := db.GetOrCreateInferenceService(db.defaultDatabaseName(), db.storage)
		require.NoError(t, err)
		assert.Nil(t, inferEngine)
	})

	t.Run("returns error when encryption enabled without password", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = ""
		_, err := Open(t.TempDir(), cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "encryption is enabled but no password was provided")
	})

	t.Run("creates and reuses encryption salt", func(t *testing.T) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "test-password-long"

		db, err := Open(dir, cfg)
		require.NoError(t, err)
		require.True(t, db.encryptionEnabled)
		require.NoError(t, db.Close())

		saltPath := filepath.Join(dir, "db.salt")
		firstSalt, err := os.ReadFile(saltPath)
		require.NoError(t, err)
		require.Len(t, firstSalt, 32)

		db2, err := Open(dir, cfg)
		require.NoError(t, err)
		require.True(t, db2.encryptionEnabled)
		require.NoError(t, db2.Close())

		secondSalt, err := os.ReadFile(saltPath)
		require.NoError(t, err)
		require.Equal(t, firstSalt, secondSalt)
	})

	t.Run("returns encryption error for wrong password on encrypted database", func(t *testing.T) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "correct-password"
		db, err := Open(dir, cfg)
		require.NoError(t, err)
		require.NoError(t, db.Close())

		wrong := DefaultConfig()
		wrong.Database.EncryptionEnabled = true
		wrong.Database.EncryptionPassword = "wrong-password"
		_, err = Open(dir, wrong)
		require.ErrorIs(t, err, storage.ErrInvalidData)
		require.ErrorContains(t, err, "cipher marker authentication failed")
	})

	t.Run("rejects malformed existing encryption salt without replacing it", func(t *testing.T) {
		dir := t.TempDir()
		saltPath := filepath.Join(dir, "db.salt")
		require.NoError(t, os.WriteFile(saltPath, []byte("short"), 0600))

		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "correct-password"
		db, err := Open(dir, cfg)
		require.ErrorIs(t, err, storage.ErrInvalidData)
		require.Nil(t, db)

		salt, err := os.ReadFile(saltPath)
		require.NoError(t, err)
		require.Equal(t, []byte("short"), salt)
	})

	t.Run("returns encryption-required error when encrypted database opened without encryption config", func(t *testing.T) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "correct-password"
		db, err := Open(dir, cfg)
		require.NoError(t, err)
		require.NoError(t, db.Close())

		_, err = Open(dir, DefaultConfig())
		require.ErrorContains(t, err, "no password was provided")
	})

	t.Run("explicit auto-recover env still skips when no recoverable artifacts", func(t *testing.T) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "correct-password"
		db, err := Open(dir, cfg)
		require.NoError(t, err)
		require.NoError(t, db.Close())

		t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "1")
		wrong := DefaultConfig()
		wrong.Database.EncryptionPassword = "wrong-password"
		_, err = Open(dir, wrong)
		require.ErrorContains(t, err, "cipher marker authentication failed")
		preserved, err := filepath.Glob(dir + ".corrupted-*")
		require.NoError(t, err)
		require.Empty(t, preserved, "wrong key must never trigger automatic recovery")
	})

	t.Run("corrupt encrypted WAL fails before auto-recovery mutates the store", func(t *testing.T) {
		dir := t.TempDir()
		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "correct-password"
		db, err := Open(dir, cfg)
		require.NoError(t, err)
		require.NoError(t, db.Close())

		// Make artifacts discoverable so auto-recover branch is eligible.
		walDir := filepath.Join(dir, "wal")
		require.NoError(t, os.MkdirAll(walDir, 0755))
		key, err := ReadStorageEncryptionKey(dir, cfg)
		require.NoError(t, err)
		wal, err := storage.NewWAL(walDir, &storage.WALConfig{EncryptionKey: key})
		require.NoError(t, err)
		require.NoError(t, wal.Append(storage.OpCreateNode, storage.WALNodeData{Node: &storage.Node{ID: "test:recovery"}}))
		require.NoError(t, wal.Close())
		walPath := filepath.Join(walDir, "wal.log")
		frame, err := os.ReadFile(walPath)
		require.NoError(t, err)
		require.Greater(t, len(frame), 9)
		frame[9] ^= 1 // Current frame header remains valid; payload CRC fails.
		require.NoError(t, os.WriteFile(walPath, frame, 0644))

		t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "1")
		_, err = Open(dir, cfg)
		require.Error(t, err)
		preserved, err := filepath.Glob(dir + ".corrupted-*")
		require.NoError(t, err)
		require.Empty(t, preserved, "untrusted WAL must fail before automatic recovery moves the store")
	})

	t.Run("returns persistent open error when dataDir is a file", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0600))

		_, err := Open(filePath, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not a directory")
	})

	t.Run("returns error when encryption cannot create data directory", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "blocked")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0600))

		cfg := DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "pw"
		_, err := Open(filePath, cfg)
		require.Error(t, err)
		require.Contains(t, err.Error(), "not a directory")
	})
}

func TestClose(t *testing.T) {
	t.Run("closes successfully", func(t *testing.T) {
		tmpDir := t.TempDir()
		db, err := Open(tmpDir, plaintextTestConfig())
		require.NoError(t, err)

		err = db.Close()
		assert.NoError(t, err)
		assert.True(t, db.work.Closing())
	})

	t.Run("close is idempotent", func(t *testing.T) {
		tmpDir := t.TempDir()
		db, err := Open(tmpDir, plaintextTestConfig())
		require.NoError(t, err)

		err = db.Close()
		assert.NoError(t, err)

		// Second close should also succeed
		err = db.Close()
		assert.NoError(t, err)
	})

	t.Run("Close aggregates close errors and cancels build context", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.Database.PersistSearchIndexes = true
		cfg.Database.DataDir = t.TempDir()

		searchEngine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
		svc := search.NewService(searchEngine, 3, nil)

		ctx, cancel := context.WithCancel(context.Background())
		db := &DB{
			config: cfg,
			baseStorage: &failingCloseEngine{
				Engine:   fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)),
				closeErr: errors.New("base close failed"),
			},
			searchServices: map[string]*dbSearchService{
				"test": {dbName: "test", svc: svc},
			},
			embedQueue: NewEmbedWorker(nil, searchEngine, &EmbedWorkerConfig{
				DeferWorkerStart: true,
			}),
			clusterTicker: time.NewTicker(time.Hour),
			buildCtx:      ctx,
			buildCancel:   cancel,
		}
		t.Cleanup(func() {
			// Close already calls Close() on this queue; this is just defensive.
			if db.embedQueue != nil {
				db.embedQueue.Close()
			}
		})

		err := db.Close()
		require.Error(t, err)
		require.Contains(t, err.Error(), "base close failed")

		select {
		case <-ctx.Done():
		default:
			t.Fatal("build context should be canceled by Close")
		}
		require.Nil(t, db.clusterTicker)
	})

	t.Run("Close aggregates replication shutdown errors", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		db := &DB{
			config: DefaultConfig(),
			replicator: &closeErrReplicator{
				shutdownErr: errors.New("replicator shutdown failed"),
			},
			replicationTrans: &closeErrTransport{
				closeErr: errors.New("transport close failed"),
			},
			buildCtx:    ctx,
			buildCancel: cancel,
		}

		err := db.Close()
		require.Error(t, err)
		require.Contains(t, err.Error(), "replicator shutdown failed")
		require.Contains(t, err.Error(), "transport close failed")
	})
}

func TestMaybeEnableReplication(t *testing.T) {
	t.Run("standalone mode returns base storage unchanged", func(t *testing.T) {
		t.Setenv("NORNICDB_CLUSTER_MODE", string(replication.ModeStandalone))
		base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = base.Close() })

		db := &DB{config: DefaultConfig()}
		got, err := db.maybeEnableReplication(base)
		require.NoError(t, err)
		require.Same(t, base, got)
	})

	t.Run("returns adapter creation error for invalid cluster data dir", func(t *testing.T) {
		t.Setenv("NORNICDB_CLUSTER_MODE", string(replication.ModeHAStandby))
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0600))
		t.Setenv("NORNICDB_CLUSTER_DATA_DIR", filePath)

		base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = base.Close() })

		db := &DB{config: DefaultConfig()}
		got, err := db.maybeEnableReplication(base)
		require.Error(t, err)
		require.Contains(t, err.Error(), "replication: create storage adapter")
		require.Nil(t, got)
	})
}

func TestCreateNode_WithEmbeddings(t *testing.T) {
	ctx := context.Background()

	t.Run("creates node with labels and properties", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		node, err := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{
			"content": "Test content",
			"title":   "Test Title",
			"tags":    []string{"tag1", "tag2"},
			"source":  "test-source",
			"custom":  "value",
		})
		require.NoError(t, err)
		require.NotNil(t, node)

		assert.NotEmpty(t, node.ID)
		assert.Equal(t, "Test content", node.Properties["content"])
		assert.Equal(t, "Test Title", node.Properties["title"])
		assert.False(t, node.CreatedAt.IsZero())
	})

	t.Run("stores node with embeddings via storage engine", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Embeddings must be set via storage engine directly (CreateNode does not support them)
		// db.storage is the namespaced engine; it accepts unprefixed IDs and returns them unprefixed.
		nodeID := storage.NodeID(generateID())
		n := &storage.Node{
			ID:              nodeID,
			Labels:          []string{"Concept"},
			Properties:      map[string]interface{}{"content": "Memory with embedding"},
			ChunkEmbeddings: [][]float32{{1.0, 0.0, 0.0}},
		}
		actualID, err := db.storage.CreateNode(t.Context(), n)
		require.NoError(t, err)

		// Retrieve and verify embeddings are stored (use the returned ID)
		retrieved, err := db.storage.GetNode(t.Context(), actualID)
		require.NoError(t, err)
		require.NotEmpty(t, retrieved.ChunkEmbeddings)
		assert.Equal(t, []float32{1.0, 0.0, 0.0}, retrieved.ChunkEmbeddings[0])
	})
}

func TestGetNode_Recall(t *testing.T) {
	ctx := context.Background()

	t.Run("retrieves stored node by ID", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		created, err := db.CreateNode(ctx, []string{"Memory"}, map[string]interface{}{
			"content": "Recallable content",
			"title":   "Recallable",
		})
		require.NoError(t, err)

		retrieved, err := db.GetNode(ctx, created.ID)
		require.NoError(t, err)
		require.NotNil(t, retrieved)

		assert.Equal(t, created.ID, retrieved.ID)
		assert.Equal(t, "Recallable content", retrieved.Properties["content"])
	})

	t.Run("returns error for non-existent ID", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.GetNode(ctx, "non-existent-id")
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetNode(ctx, "any-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestCreateEdge_BetweenNodes(t *testing.T) {
	ctx := context.Background()

	t.Run("creates edge and verifies source and target", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, err := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "Source"})
		require.NoError(t, err)
		n2, err := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "Target"})
		require.NoError(t, err)

		edge, err := db.CreateEdge(ctx, n1.ID, n2.ID, "KNOWS", map[string]interface{}{"confidence": 0.9})
		require.NoError(t, err)
		require.NotNil(t, edge)

		assert.NotEmpty(t, edge.ID)
		assert.Equal(t, n1.ID, edge.Source)
		assert.Equal(t, n2.ID, edge.Target)
		assert.Equal(t, "KNOWS", edge.Type)
	})

	t.Run("returns error for non-existent source", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n2, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "Target"})

		_, err = db.CreateEdge(ctx, "non-existent", n2.ID, "TEST", nil)
		assert.Error(t, err)
	})

	t.Run("returns error for non-existent target", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "Source"})

		_, err = db.CreateEdge(ctx, n1.ID, "non-existent", "TEST", nil)
		assert.Error(t, err)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.CreateEdge(ctx, "a", "b", "TEST", nil)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestGetEdgesForNode(t *testing.T) {
	ctx := context.Background()

	t.Run("returns outgoing and incoming edges", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		nA, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "A"})
		nB, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "B"})
		nC, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "C"})

		_, err = db.CreateEdge(ctx, nA.ID, nB.ID, "KNOWS", nil)
		require.NoError(t, err)
		_, err = db.CreateEdge(ctx, nA.ID, nC.ID, "KNOWS", nil)
		require.NoError(t, err)

		edges, err := db.GetEdgesForNode(ctx, nA.ID)
		require.NoError(t, err)
		require.Len(t, edges, 2)
	})

	t.Run("returns incoming edges for target node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		nA, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "A"})
		nB, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "B"})

		_, err = db.CreateEdge(ctx, nA.ID, nB.ID, "POINTS_TO", nil)
		require.NoError(t, err)

		edges, err := db.GetEdgesForNode(ctx, nB.ID)
		require.NoError(t, err)
		require.Len(t, edges, 1)
		assert.Equal(t, nA.ID, edges[0].Source)
	})

	t.Run("returns empty for isolated node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		nA, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "A"})

		edges, err := db.GetEdgesForNode(ctx, nA.ID)
		require.NoError(t, err)
		assert.Empty(t, edges)
	})

	t.Run("returns error for empty node ID", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.GetEdgesForNode(ctx, "")
		assert.ErrorIs(t, err, ErrInvalidID)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetEdgesForNode(ctx, "any-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestDeleteNode_AndEdgeCleanup(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes node and it is no longer retrievable", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		node, err := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "To delete"})
		require.NoError(t, err)

		err = db.DeleteNode(ctx, node.ID)
		require.NoError(t, err)

		_, err = db.GetNode(ctx, node.ID)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("deleted node cannot be retrieved after deletion", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		nA, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "A"})
		nB, _ := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "B"})
		_, _ = db.CreateEdge(ctx, nA.ID, nB.ID, "TEST", nil)

		err = db.DeleteNode(ctx, nA.ID)
		require.NoError(t, err)

		// nA should no longer be retrievable
		_, err = db.GetNode(ctx, nA.ID)
		assert.ErrorIs(t, err, ErrNotFound)

		// nB should still exist
		nBRetrieved, err := db.GetNode(ctx, nB.ID)
		require.NoError(t, err)
		assert.Equal(t, nB.ID, nBRetrieved.ID)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		err = db.DeleteNode(ctx, "any-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestCypher(t *testing.T) {
	ctx := context.Background()

	t.Run("returns empty results for now", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		results, err := db.Cypher(ctx, "MATCH (n) RETURN n", nil)
		require.NoError(t, err)
		assert.NotNil(t, results)
		assert.Empty(t, results)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.Cypher(ctx, "MATCH (n) RETURN n", nil)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestDefaultConfig(t *testing.T) {
	config := DefaultConfig()
	assert.Equal(t, "auto", config.Database.EncryptionMode)

	assert.Equal(t, "./data", config.Database.DataDir)
	assert.Equal(t, "local", config.Memory.EmbeddingProvider)
	assert.Equal(t, "http://localhost:11434", config.Memory.EmbeddingAPIURL)
	assert.Equal(t, "bge-m3", config.Memory.EmbeddingModel)
	assert.Equal(t, 1024, config.Memory.EmbeddingDimensions)
	assert.False(t, config.Memory.DecayEnabled)
	assert.Equal(t, 2*time.Second, config.Memory.DecayInterval)
	assert.Equal(t, 0.05, config.Memory.VisibilityThreshold)
	assert.True(t, config.Memory.AutoLinksEnabled)
	assert.Equal(t, 0.82, config.Memory.AutoLinksSimilarityThreshold)
	assert.Equal(t, 7687, config.Server.BoltPort)
	assert.Equal(t, 7474, config.Server.HTTPPort)
}

func TestGenerateID(t *testing.T) {
	// Test that IDs are unique
	ids := make(map[string]bool)
	for i := 0; i < 100; i++ {
		id := generateID()
		// IDs are now UUIDs (prefix parameter is ignored for backward compatibility)
		assert.False(t, ids[id], "ID should be unique")
		// Verify it's a valid UUID format (8-4-4-4-12 hex digits)
		assert.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`, id, "ID should be a valid UUID")
		ids[id] = true
	}
}

func TestCosineSimilarity(t *testing.T) {
	t.Run("identical vectors", func(t *testing.T) {
		a := []float32{1.0, 0.0, 0.0}
		b := []float32{1.0, 0.0, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.InDelta(t, 1.0, sim, 0.001)
	})

	t.Run("orthogonal vectors", func(t *testing.T) {
		a := []float32{1.0, 0.0, 0.0}
		b := []float32{0.0, 1.0, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.InDelta(t, 0.0, sim, 0.001)
	})

	t.Run("opposite vectors", func(t *testing.T) {
		a := []float32{1.0, 0.0, 0.0}
		b := []float32{-1.0, 0.0, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.InDelta(t, -1.0, sim, 0.001)
	})

	t.Run("similar vectors", func(t *testing.T) {
		a := []float32{1.0, 0.0, 0.0}
		b := []float32{0.9, 0.1, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.Greater(t, sim, 0.9)
	})

	t.Run("different lengths returns 0", func(t *testing.T) {
		a := []float32{1.0, 0.0}
		b := []float32{1.0, 0.0, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.Equal(t, 0.0, sim)
	})

	t.Run("empty vectors returns 0", func(t *testing.T) {
		sim := vector.CosineSimilarity([]float32{}, []float32{})
		assert.Equal(t, 0.0, sim)
	})

	t.Run("zero vectors returns 0", func(t *testing.T) {
		a := []float32{0.0, 0.0}
		b := []float32{0.0, 0.0}
		sim := vector.CosineSimilarity(a, b)
		assert.Equal(t, 0.0, sim)
	})
}

func TestSqrt(t *testing.T) {
	// Tests now use math.Sqrt (standard library) instead of custom implementation
	t.Run("positive values", func(t *testing.T) {
		assert.InDelta(t, 2.0, math.Sqrt(4.0), 0.001)
		assert.InDelta(t, 3.0, math.Sqrt(9.0), 0.001)
		assert.InDelta(t, 1.414, math.Sqrt(2.0), 0.01)
	})

	t.Run("zero", func(t *testing.T) {
		assert.Equal(t, 0.0, math.Sqrt(0.0))
	})

	t.Run("negative returns NaN", func(t *testing.T) {
		// math.Sqrt returns NaN for negative values (standard behavior)
		assert.True(t, math.IsNaN(math.Sqrt(-1.0)))
	})
}

func TestDecayIntegration(t *testing.T) {
	ctx := context.Background()

	t.Run("node created with decay-relevant properties remains retrievable", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		node, err := db.CreateNode(ctx, []string{"Memory"}, map[string]interface{}{
			"content": "Decaying memory",
		})
		require.NoError(t, err)
		assert.NotEmpty(t, node.ID)

		// Verify the node is still retrievable
		retrieved, err := db.GetNode(ctx, node.ID)
		require.NoError(t, err)
		assert.Equal(t, node.ID, retrieved.ID)
		assert.Equal(t, "Decaying memory", retrieved.Properties["content"])
	})
}

func TestWithoutDecay(t *testing.T) {
	ctx := context.Background()

	t.Run("works without decay manager", func(t *testing.T) {
		config := &Config{
			Database: nornicConfig.DatabaseConfig{EncryptionPassword: externalTestPassword},
			Memory: nornicConfig.MemoryConfig{
				DecayEnabled:     false,
				AutoLinksEnabled: false,
			},
		}
		db, err := Open(t.TempDir(), config)
		require.NoError(t, err)
		defer db.Close()

		node, err := db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "No decay"})
		require.NoError(t, err)

		retrieved, err := db.GetNode(ctx, node.ID)
		require.NoError(t, err)
		assert.Equal(t, node.Properties["content"], retrieved.Properties["content"])
	})
}

// =============================================================================
// HTTP Server Interface Tests (Stats, ExecuteCypher, Node/Edge CRUD)
// =============================================================================

func TestStats(t *testing.T) {
	ctx := context.Background()

	t.Run("returns initial stats", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		stats, err := db.Stats(t.Context())

		require.NoError(t, err)
		assert.GreaterOrEqual(t, stats.NodeCount, int64(0))
		assert.GreaterOrEqual(t, stats.EdgeCount, int64(0))
	})

	t.Run("updates after creating node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		initialStats, err := db.Stats(t.Context())

		require.NoError(t, err)

		_, err = db.CreateNode(ctx, []string{"Concept"}, map[string]interface{}{"content": "stats test"})
		require.NoError(t, err)

		stats, err := db.Stats(t.Context())

		require.NoError(t, err)
		assert.GreaterOrEqual(t, stats.NodeCount, initialStats.NodeCount)
	})
}

func TestStatsDoesNotReportCanceledReadsAsZeroSuccess(t *testing.T) {
	db, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	_, err = db.CreateNode(t.Context(), []string{"StatsCancellation"}, nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	stats, err := db.Stats(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, DBStats{}, stats)
	stats, err = db.Stats(t.Context())
	require.NoError(t, err)
	require.Positive(t, stats.NodeCount)
}

func TestExecuteCypher(t *testing.T) {
	ctx := context.Background()

	t.Run("executes match query", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		result, err := db.ExecuteCypher(ctx, "MATCH (n) RETURN n LIMIT 10", nil)
		require.NoError(t, err)
		assert.NotNil(t, result)
		assert.NotNil(t, result.Columns)
	})

	t.Run("executes with parameters", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		params := map[string]interface{}{"name": "test"}
		result, err := db.ExecuteCypher(ctx, "MATCH (n) WHERE n.name = $name RETURN n", params)
		require.NoError(t, err)
		assert.NotNil(t, result)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.ExecuteCypher(ctx, "MATCH (n) RETURN n", nil)
		assert.ErrorIs(t, err, ErrClosed)
	})

	t.Run("creates and queries nodes", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Create a node via Cypher
		_, err = db.ExecuteCypher(ctx, "CREATE (n:TestPerson {name: 'TestAlice'}) RETURN n", nil)
		require.NoError(t, err)

		// Query it back
		result, err := db.ExecuteCypher(ctx, "MATCH (n:TestPerson) RETURN n.name", nil)
		require.NoError(t, err)
		assert.NotNil(t, result)
	})
}

// =============================================================================
// Node CRUD Tests
// =============================================================================

func TestListNodes(t *testing.T) {
	ctx := context.Background()

	t.Run("lists all nodes", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Create some nodes
		db.CreateNode(ctx, []string{"TestListPerson"}, map[string]interface{}{"name": "Alice"})
		db.CreateNode(ctx, []string{"TestListPerson"}, map[string]interface{}{"name": "Bob"})

		nodes, err := db.ListNodes(ctx, "TestListPerson", 100, 0)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(nodes), 2)
	})

	t.Run("filters by label", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		db.CreateNode(ctx, []string{"FilterTestPerson"}, map[string]interface{}{"name": "Alice"})
		db.CreateNode(ctx, []string{"FilterTestItem"}, map[string]interface{}{"name": "Book"})

		nodes, err := db.ListNodes(ctx, "FilterTestPerson", 100, 0)
		require.NoError(t, err)
		// All returned nodes should have FilterTestPerson label
		for _, n := range nodes {
			found := false
			for _, l := range n.Labels {
				if l == "FilterTestPerson" {
					found = true
					break
				}
			}
			assert.True(t, found, "all nodes should have FilterTestPerson label")
		}
	})

	t.Run("respects limit", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		for i := 0; i < 10; i++ {
			db.CreateNode(ctx, []string{"LimitTest"}, map[string]interface{}{"i": i})
		}

		nodes, err := db.ListNodes(ctx, "LimitTest", 3, 0)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(nodes), 3)
	})

	t.Run("respects offset", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		for i := 0; i < 5; i++ {
			db.CreateNode(ctx, []string{"OffsetTest"}, map[string]interface{}{"i": i})
		}

		nodes, err := db.ListNodes(ctx, "OffsetTest", 100, 2)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(nodes), 0)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.ListNodes(ctx, "", 100, 0)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestGetNode(t *testing.T) {
	ctx := context.Background()

	t.Run("gets existing node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		created, err := db.CreateNode(ctx, []string{"GetNodeTest"}, map[string]interface{}{"name": "TestGetNode"})
		require.NoError(t, err)

		node, err := db.GetNode(ctx, created.ID)
		require.NoError(t, err)
		assert.Equal(t, created.ID, node.ID)
	})

	t.Run("returns error for non-existent node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.GetNode(ctx, "nonexistent-node-id-xyz")
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetNode(ctx, "test-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestCreateNode(t *testing.T) {
	ctx := context.Background()

	t.Run("creates node with labels", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		node, err := db.CreateNode(ctx, []string{"CreateTest", "Employee"}, map[string]interface{}{"name": "CreateAlice"})
		require.NoError(t, err)
		assert.NotEmpty(t, node.ID)
		assert.Len(t, node.Labels, 2)
	})

	t.Run("creates node with properties", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		props := map[string]interface{}{
			"name":  "PropAlice",
			"age":   30,
			"email": "alice@example.com",
		}
		node, err := db.CreateNode(ctx, []string{"PropTest"}, props)
		require.NoError(t, err)
		assert.Equal(t, "PropAlice", node.Properties["name"])
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.CreateNode(ctx, []string{"Test"}, nil)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestUpdateNode(t *testing.T) {
	ctx := context.Background()

	t.Run("updates existing node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		created, err := db.CreateNode(ctx, []string{"UpdateTest"}, map[string]interface{}{"name": "OriginalName"})
		require.NoError(t, err)

		updated, err := db.UpdateNode(ctx, created.ID, map[string]interface{}{"name": "UpdatedName", "age": 30})
		require.NoError(t, err)
		assert.Equal(t, "UpdatedName", updated.Properties["name"])
		assert.Equal(t, 30, updated.Properties["age"])
	})

	t.Run("returns error for non-existent node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.UpdateNode(ctx, "nonexistent-update-id", map[string]interface{}{"name": "test"})
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.UpdateNode(ctx, "test-id", nil)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestDeleteNode(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes existing node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		created, err := db.CreateNode(ctx, []string{"DeleteTest"}, map[string]interface{}{"name": "ToDelete"})
		require.NoError(t, err)

		err = db.DeleteNode(ctx, created.ID)
		require.NoError(t, err)

		// Verify it's deleted
		_, err = db.GetNode(ctx, created.ID)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		err = db.DeleteNode(ctx, "test-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

// =============================================================================
// Edge CRUD Tests
// =============================================================================

func TestListEdges(t *testing.T) {
	ctx := context.Background()

	t.Run("lists all edges", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"EdgeListTest"}, map[string]interface{}{"name": "EdgeAlice"})
		n2, _ := db.CreateNode(ctx, []string{"EdgeListTest"}, map[string]interface{}{"name": "EdgeBob"})

		db.CreateEdge(ctx, n1.ID, n2.ID, "TEST_KNOWS", nil)

		edges, err := db.ListEdges(ctx, "TEST_KNOWS", 100, 0)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(edges), 1)
	})

	t.Run("filters by type", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"EdgeFilterTest"}, nil)
		n2, _ := db.CreateNode(ctx, []string{"EdgeFilterTest"}, nil)

		db.CreateEdge(ctx, n1.ID, n2.ID, "FILTER_TYPE_A", nil)
		db.CreateEdge(ctx, n1.ID, n2.ID, "FILTER_TYPE_B", nil)

		edges, err := db.ListEdges(ctx, "FILTER_TYPE_A", 100, 0)
		require.NoError(t, err)
		for _, e := range edges {
			assert.Equal(t, "FILTER_TYPE_A", e.Type)
		}
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.ListEdges(ctx, "", 100, 0)
		assert.ErrorIs(t, err, ErrClosed)
	})

	t.Run("applies offset and limit", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"EdgePageTest"}, nil)
		n2, _ := db.CreateNode(ctx, []string{"EdgePageTest"}, nil)

		for i := 0; i < 4; i++ {
			_, _ = db.CreateEdge(ctx, n1.ID, n2.ID, "PAGE_TYPE", map[string]interface{}{"i": i})
		}

		edges, err := db.ListEdges(ctx, "PAGE_TYPE", 2, 1)
		require.NoError(t, err)
		require.Len(t, edges, 2)
	})
}

func TestGetEdge(t *testing.T) {
	ctx := context.Background()

	t.Run("gets existing edge", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"GetEdgeTest"}, nil)
		n2, _ := db.CreateNode(ctx, []string{"GetEdgeTest"}, nil)
		created, err := db.CreateEdge(ctx, n1.ID, n2.ID, "GET_EDGE_TEST", nil)
		require.NoError(t, err)

		edge, err := db.GetEdge(ctx, created.ID)
		require.NoError(t, err)
		assert.Equal(t, created.ID, edge.ID)
		assert.Equal(t, "GET_EDGE_TEST", edge.Type)
	})

	t.Run("returns error for non-existent edge", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.GetEdge(ctx, "nonexistent-edge-id")
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetEdge(ctx, "test-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestCreateEdge(t *testing.T) {
	ctx := context.Background()

	t.Run("creates edge between nodes", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"CreateEdgeTest"}, map[string]interface{}{"name": "EdgeAlice"})
		n2, _ := db.CreateNode(ctx, []string{"CreateEdgeTest"}, map[string]interface{}{"name": "EdgeBob"})

		edge, err := db.CreateEdge(ctx, n1.ID, n2.ID, "CREATE_EDGE_TEST", map[string]interface{}{"since": 2020})
		require.NoError(t, err)
		assert.NotEmpty(t, edge.ID)
		assert.Equal(t, n1.ID, edge.Source)
		assert.Equal(t, n2.ID, edge.Target)
	})

	t.Run("returns error for non-existent source", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n2, _ := db.CreateNode(ctx, []string{"EdgeSrcTest"}, nil)

		_, err = db.CreateEdge(ctx, "nonexistent-source", n2.ID, "TEST", nil)
		assert.Error(t, err)
	})

	t.Run("returns error for non-existent target", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"EdgeTgtTest"}, nil)

		_, err = db.CreateEdge(ctx, n1.ID, "nonexistent-target", "TEST", nil)
		assert.Error(t, err)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.CreateEdge(ctx, "a", "b", "KNOWS", nil)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestDeleteEdge(t *testing.T) {
	ctx := context.Background()

	t.Run("deletes existing edge", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"DeleteEdgeTest"}, nil)
		n2, _ := db.CreateNode(ctx, []string{"DeleteEdgeTest"}, nil)
		created, err := db.CreateEdge(ctx, n1.ID, n2.ID, "TO_DELETE", nil)
		require.NoError(t, err)

		err = db.DeleteEdge(ctx, created.ID)
		require.NoError(t, err)

		// Verify it's deleted
		_, err = db.GetEdge(ctx, created.ID)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		err = db.DeleteEdge(ctx, "test-id")
		assert.ErrorIs(t, err, ErrClosed)
	})
}

// =============================================================================
// Search Tests
// =============================================================================

func TestSearch(t *testing.T) {
	ctx := context.Background()

	t.Run("finds matching nodes", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		db.CreateNode(ctx, []string{"SearchTest"}, map[string]interface{}{"name": "SearchableAlice", "bio": "Software engineer"})
		db.CreateNode(ctx, []string{"SearchTest"}, map[string]interface{}{"name": "SearchableBob", "bio": "Product manager"})

		results, err := db.Search(ctx, "software", nil, 10)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(results), 1)
	})

	t.Run("filters by labels", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		db.CreateNode(ctx, []string{"SearchLabelPerson"}, map[string]interface{}{"desc": "labeltest expert"})
		db.CreateNode(ctx, []string{"SearchLabelCompany"}, map[string]interface{}{"desc": "labeltest company"})

		results, err := db.Search(ctx, "labeltest", []string{"SearchLabelPerson"}, 10)
		require.NoError(t, err)
		// Results should only contain SearchLabelPerson nodes
		for _, r := range results {
			found := false
			for _, l := range r.Node.Labels {
				if l == "SearchLabelPerson" {
					found = true
					break
				}
			}
			assert.True(t, found, "result should have SearchLabelPerson label")
		}
	})

	t.Run("case insensitive", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		db.CreateNode(ctx, []string{"CaseTest"}, map[string]interface{}{"text": "UniqueSearchTerm123"})

		results, err := db.Search(ctx, "uniquesearchterm123", nil, 10)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, len(results), 1)
	})

	t.Run("respects limit", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		for i := 0; i < 10; i++ {
			db.CreateNode(ctx, []string{"LimitSearchTest"}, map[string]interface{}{"text": "limitsearchcontent"})
		}

		results, err := db.Search(ctx, "limitsearchcontent", []string{"LimitSearchTest"}, 3)
		require.NoError(t, err)
		assert.LessOrEqual(t, len(results), 3)
	})

	t.Run("returns empty for no matches", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		results, err := db.Search(ctx, "xyznonexistent123456", nil, 10)
		require.NoError(t, err)
		assert.Empty(t, results)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.Search(ctx, "test", nil, 10)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

// storeNodeWithEmbedding creates a node directly in the storage engine with a chunk embedding.
// Used in tests that require embeddings, since CreateNode does not accept embeddings.
// eng must be the db.storage (namespaced) engine; IDs are returned in unprefixed form.
func storeNodeWithEmbedding(t *testing.T, eng storage.Engine, content string, embedding []float32) storage.NodeID {
	t.Helper()
	return storeNodeWithEmbeddingID(t, eng, storage.NodeID(generateID()), content, embedding)
}

// storeNodeWithEmbeddingID is storeNodeWithEmbedding with a chosen ID, for
// tests that depend on the order nodes are streamed in (node-ID order).
func storeNodeWithEmbeddingID(t *testing.T, eng storage.Engine, id storage.NodeID, content string, embedding []float32) storage.NodeID {
	t.Helper()
	n := &storage.Node{
		ID:              id,
		Labels:          []string{"Memory"},
		Properties:      map[string]interface{}{"content": content},
		ChunkEmbeddings: [][]float32{embedding},
	}
	actualID, err := eng.CreateNode(t.Context(), n)
	require.NoError(t, err)
	// NamespacedEngine.CreateNode returns the unprefixed ID
	return actualID
}

func TestFindSimilar(t *testing.T) {
	ctx := context.Background()

	t.Run("finds similar nodes by embedding", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		id1 := storeNodeWithEmbedding(t, db.storage, "similar test memory 1", []float32{1.0, 0.0, 0.0})
		storeNodeWithEmbedding(t, db.storage, "similar test memory 2", []float32{0.9, 0.1, 0.0})

		results, err := db.FindSimilar(ctx, string(id1), 10)
		require.NoError(t, err)
		assert.NotNil(t, results)
	})

	t.Run("maintains top-k order and replacement logic", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Streamed in ID order: the weaker candidate fills the list first and
		// the stronger one replaces it.
		rootID := storeNodeWithEmbeddingID(t, db.storage, "a-root", "root", []float32{1.0, 0.0})
		lowID := storeNodeWithEmbeddingID(t, db.storage, "b-low", "low", []float32{0.2, 0.8})
		highID := storeNodeWithEmbeddingID(t, db.storage, "c-high", "high", []float32{0.98, 0.02})

		_, err = db.CreateNode(ctx, []string{"NoEmbed"}, map[string]interface{}{"name": "ignored"})
		require.NoError(t, err)

		results, err := db.FindSimilar(ctx, string(rootID), 1)
		require.NoError(t, err)
		require.Len(t, results, 1)
		require.Equal(t, string(highID), results[0].Node.ID)
		require.NotEqual(t, string(lowID), results[0].Node.ID)
	})

	t.Run("returns error for non-existent node", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		_, err = db.FindSimilar(ctx, "nonexistent-similar-id", 10)
		assert.ErrorIs(t, err, ErrNotFound)
	})

	t.Run("returns error for node without embedding", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		node, _ := db.CreateNode(ctx, []string{"NoEmbedTest"}, map[string]interface{}{"name": "no embedding"})

		_, err = db.FindSimilar(ctx, node.ID, 10)
		assert.Error(t, err)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.FindSimilar(ctx, "test-id", 10)
		assert.ErrorIs(t, err, ErrClosed)
	})

	t.Run("returns error for non-positive limit", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		nodeID := storeNodeWithEmbedding(t, db.storage, "has embedding", []float32{1, 0})

		_, err = db.FindSimilar(ctx, string(nodeID), 0)
		require.Error(t, err)
		require.Contains(t, err.Error(), "limit must be greater than 0")
	})

	t.Run("propagates context cancellation from streaming", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		rootID := storeNodeWithEmbedding(t, db.storage, "cancel stream root", []float32{1.0, 0.0, 0.0})
		for i := 0; i < 32; i++ {
			storeNodeWithEmbedding(t, db.storage, "cancel stream candidate", []float32{0.9, 0.1, 0.0})
		}

		cancelCtx, cancel := context.WithCancel(ctx)
		cancel()
		_, err = db.FindSimilar(cancelCtx, string(rootID), 5)
		require.Error(t, err)
		require.Contains(t, err.Error(), "context canceled")
	})

	t.Run("propagates streaming storage errors", func(t *testing.T) {
		base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = base.Close() })
		ns := storage.NewNamespacedEngine(base, "test")
		_, err := ns.CreateNode(t.Context(), &storage.Node{
			ID:              "root",
			Labels:          []string{"Doc"},
			ChunkEmbeddings: [][]float32{{1.0, 0.0}},
			Properties:      map[string]interface{}{"content": "root"},
		})
		require.NoError(t, err)

		db := &DB{
			config:  DefaultConfig(),
			storage: &allNodesErrorEngine{Engine: ns, allNodesErr: errors.New("all nodes boom")},
		}

		_, err = db.FindSimilar(context.Background(), "root", 5)
		require.Error(t, err)
		require.Contains(t, err.Error(), "all nodes boom")
	})
}

func TestSearchAndHybridSearch_RetryWhileIndexBuilding(t *testing.T) {
	ctx := context.Background()
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { _ = base.Close() })
	ns := storage.NewNamespacedEngine(base, "nornic")
	svc := search.NewService(ns, search.DefaultVectorDimensions, nil) // Intentionally not pre-built.

	db := &DB{
		config:            DefaultConfig(),
		storage:           ns,
		baseStorage:       base,
		searchServices:    map[string]*dbSearchService{},
		inferenceServices: map[string]*inference.Engine{},
		buildCtx:          context.Background(),
	}
	db.searchServices["nornic"] = &dbSearchService{
		dbName: "nornic",
		engine: ns,
		svc:    svc,
	}

	results, err := db.Search(ctx, "missing", nil, 10)
	require.NoError(t, err)
	require.NotNil(t, results)

	hybrid, err := db.HybridSearch(ctx, "missing", nil, nil, 10)
	require.NoError(t, err)
	require.NotNil(t, hybrid)
}

func TestRemoveNodeFromSearchIndexes_WaitsForBuildCompletion(t *testing.T) {
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { _ = base.Close() })
	ns := storage.NewNamespacedEngine(base, "nornic")
	svc := search.NewService(ns, 3, nil)
	require.NoError(t, svc.IndexNode(&storage.Node{
		ID:              storage.NodeID("wait-delete"),
		Labels:          []string{"Doc"},
		Properties:      map[string]any{"content": "wait for build removal"},
		ChunkEmbeddings: [][]float32{{1, 2, 3}},
	}))

	entry := &dbSearchService{
		dbName: "nornic",
		engine: ns,
		svc:    svc,
	}
	finishBuild := holdInitialBuild(entry)

	db := &DB{
		config:            DefaultConfig(),
		storage:           ns,
		baseStorage:       base,
		searchServices:    map[string]*dbSearchService{"nornic": entry},
		inferenceServices: map[string]*inference.Engine{},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- search.RefreshIndexes(context.Background(), dbRefreshScope{db: db, dbName: "nornic", storage: ns}, search.RefreshRequest{Node: "wait-delete"})
	}()

	select {
	case err := <-errCh:
		t.Fatalf("search refresh returned before build completion: %v", err)
	case <-time.After(25 * time.Millisecond):
	}

	finishBuild()
	require.NoError(t, <-errCh)
	require.Equal(t, 0, svc.EmbeddingCount())
}

func TestHybridSearch_InvalidUnnamespacedStoragePanics(t *testing.T) {
	db := &DB{
		config:            DefaultConfig(),
		searchServices:    map[string]*dbSearchService{},
		inferenceServices: map[string]*inference.Engine{},
	}

	require.Panics(t, func() {
		_, _ = db.HybridSearch(context.Background(), "query", []float32{0.1, 0.2}, nil, 5)
	})
}

func TestHybridSearch_ErrorBranches(t *testing.T) {
	t.Run("returns explicit error when cached service is nil", func(t *testing.T) {
		db, err := Open("", DefaultConfig())
		require.NoError(t, err)
		defer db.Close()

		dbName := db.defaultDatabaseName()
		db.searchServicesMu.Lock()
		db.searchServices[dbName] = &dbSearchService{dbName: dbName, svc: nil}
		db.searchServicesMu.Unlock()

		_, err = db.HybridSearch(context.Background(), "query", []float32{0.1, 0.2}, nil, 5)
		require.Error(t, err)
		require.Contains(t, err.Error(), "search service not initialized")
	})

	t.Run("propagates canceled context without panic", func(t *testing.T) {
		db, err := Open("", DefaultConfig())
		require.NoError(t, err)
		defer db.Close()

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()
		results, err := db.HybridSearch(canceledCtx, "missing", make([]float32, 1024), nil, 10)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, results)
	})
}

// =============================================================================
// Schema Tests
// =============================================================================

func TestGetLabels(t *testing.T) {
	ctx := context.Background()

	t.Run("returns labels", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		db.CreateNode(ctx, []string{"LabelTestA"}, nil)
		db.CreateNode(ctx, []string{"LabelTestB"}, nil)

		labels, err := db.GetLabels(ctx)
		require.NoError(t, err)
		assert.NotNil(t, labels)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetLabels(ctx)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestGetRelationshipTypes(t *testing.T) {
	ctx := context.Background()

	t.Run("returns relationship types", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		n1, _ := db.CreateNode(ctx, []string{"RelTypeTest"}, nil)
		n2, _ := db.CreateNode(ctx, []string{"RelTypeTest"}, nil)

		db.CreateEdge(ctx, n1.ID, n2.ID, "REL_TYPE_A", nil)
		db.CreateEdge(ctx, n1.ID, n2.ID, "REL_TYPE_B", nil)

		types, err := db.GetRelationshipTypes(ctx)
		require.NoError(t, err)
		assert.NotNil(t, types)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		_, err = db.GetRelationshipTypes(ctx)
		assert.ErrorIs(t, err, ErrClosed)
	})
}

func TestGetIndexes(t *testing.T) {
	ctx := context.Background()

	t.Run("returns indexes", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		indexes, err := db.GetIndexes(ctx)
		require.NoError(t, err)
		assert.NotNil(t, indexes)
	})
}

func TestCreateIndex(t *testing.T) {
	ctx := context.Background()

	t.Run("creates index without error", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		err = db.CreateIndex(ctx, "Person", "name", "btree")
		require.NoError(t, err)
	})
}

// =============================================================================
// Backup Tests
// =============================================================================

func TestBackup(t *testing.T) {
	ctx := context.Background()

	t.Run("backup succeeds", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Use a temp directory for backup output
		backupPath := filepath.Join(t.TempDir(), "backup-test")
		err = db.Backup(ctx, backupPath)
		require.NoError(t, err)
	})
}

func TestRestore(t *testing.T) {
	ctx := context.Background()

	t.Run("restore from backup", func(t *testing.T) {
		// Create source database with data
		sourceDB, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)

		// Create some nodes
		node1, err := sourceDB.CreateNode(ctx, []string{"Person"}, map[string]interface{}{
			"name": "Alice",
			"age":  30,
		})
		require.NoError(t, err)

		node2, err := sourceDB.CreateNode(ctx, []string{"Person"}, map[string]interface{}{
			"name": "Bob",
			"age":  25,
		})
		require.NoError(t, err)

		// Create edge
		_, err = sourceDB.CreateEdge(ctx, node1.ID, node2.ID, "KNOWS", map[string]interface{}{
			"since": "2024",
		})
		require.NoError(t, err)

		// Backup
		backupPath := filepath.Join(t.TempDir(), "backup.json")
		err = sourceDB.Backup(ctx, backupPath)
		require.NoError(t, err)
		sourceDB.Close()

		// Create new database and restore
		targetDB, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer targetDB.Close()

		err = targetDB.Restore(ctx, backupPath)
		require.NoError(t, err)

		// Verify nodes were restored
		restored1, err := targetDB.GetNode(ctx, node1.ID)
		require.NoError(t, err)
		assert.Equal(t, "Alice", restored1.Properties["name"])

		restored2, err := targetDB.GetNode(ctx, node2.ID)
		require.NoError(t, err)
		assert.Equal(t, "Bob", restored2.Properties["name"])
	})

	t.Run("holds the embedding worker for the restore", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()
		_, err = db.CreateNode(ctx, []string{"Doc"}, map[string]interface{}{"name": "kept"})
		require.NoError(t, err)
		backupPath := filepath.Join(t.TempDir(), "backup.bin")
		require.NoError(t, db.Backup(ctx, backupPath))

		worker := NewEmbedWorker(nil, db.baseStorage, &EmbedWorkerConfig{NumWorkers: 0, EmbedBatchSize: 1, ChunkSize: 512, MaxRetries: 1, DeferWorkerStart: true})
		defer worker.Close()
		db.mu.Lock()
		db.embedQueue = worker
		db.mu.Unlock()
		defer func() {
			db.mu.Lock()
			db.embedQueue = nil
			db.mu.Unlock()
		}()

		require.NoError(t, db.Restore(ctx, backupPath))
		require.Zero(t, worker.restoreHolds.Load(), "the hold is released")
		require.Len(t, worker.trigger, 1, "the worker scans the restored store")
	})

	t.Run("restore with empty backup", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		// Create empty backup
		backupPath := filepath.Join(t.TempDir(), "empty-backup.json")
		err = db.Backup(ctx, backupPath)
		require.NoError(t, err)

		// Restore should succeed with empty data
		err = db.Restore(ctx, backupPath)
		require.NoError(t, err)
	})

	t.Run("returns error when file not found", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		defer db.Close()

		err = db.Restore(ctx, "/nonexistent/backup.json")
		assert.Error(t, err)
	})

	t.Run("returns error when closed", func(t *testing.T) {
		db, err := Open(t.TempDir(), plaintextTestConfig())
		require.NoError(t, err)
		db.Close()

		err = db.Restore(ctx, "/any/path.json")
		assert.ErrorIs(t, err, ErrClosed)
	})

	t.Run("returns parse error for invalid backup json", func(t *testing.T) {
		base := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
		t.Cleanup(func() { _ = base.Close() })
		db := &DB{storage: base, config: DefaultConfig()}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "bad.json")
		require.NoError(t, os.WriteFile(p, []byte("{not-json"), 0644))
		err := db.Restore(ctx, p)
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to parse backup")
	})

	t.Run("returns node restore error when create and update fail", func(t *testing.T) {
		base := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
		t.Cleanup(func() { _ = base.Close() })
		db := &DB{
			storage: &restoreFailEngine{
				Engine:        base,
				createNodeErr: errors.New("create node failed"),
				updateNodeErr: errors.New("update node failed"),
			},
			config: DefaultConfig(),
		}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "backup-node-fail.json")
		require.NoError(t, os.WriteFile(p, []byte(`{"version":"1.0","created_at":"2026-03-10T00:00:00Z","nodes":[{"id":"n1","labels":["L"],"properties":{}}],"edges":[]}`), 0644))

		err := db.Restore(ctx, p)
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to restore node n1")
	})

	t.Run("returns edge restore error when create and update fail", func(t *testing.T) {
		base := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
		t.Cleanup(func() { _ = base.Close() })
		db := &DB{
			storage: &restoreFailEngine{
				Engine:        base,
				createEdgeErr: errors.New("create edge failed"),
				updateEdgeErr: errors.New("update edge failed"),
			},
			config: DefaultConfig(),
		}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "backup-edge-fail.json")
		require.NoError(t, os.WriteFile(p, []byte(`{"version":"1.0","created_at":"2026-03-10T00:00:00Z","nodes":[],"edges":[{"id":"e1","source":"n1","target":"n2","type":"REL","properties":{}}]}`), 0644))

		err := db.Restore(ctx, p)
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to restore edge e1")
	})

	t.Run("updates existing nodes and edges when ids already exist", func(t *testing.T) {
		base := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "nornic")
		t.Cleanup(func() { _ = base.Close() })
		db := &DB{
			storage:        base,
			config:         DefaultConfig(),
			searchServices: make(map[string]*dbSearchService),
		}
		closeTestDBOnCleanup(t, db)

		_, err := base.CreateNode(t.Context(), &storage.Node{
			ID:     "n1",
			Labels: []string{"Person"},
			Properties: map[string]any{
				"name": "OldAlice",
			},
		})
		require.NoError(t, err)
		_, err = base.CreateNode(t.Context(), &storage.Node{
			ID:     "n2",
			Labels: []string{"Person"},
			Properties: map[string]any{
				"name": "Bob",
			},
		})
		require.NoError(t, err)
		require.NoError(t, base.CreateEdge(t.Context(), &storage.Edge{
			ID:        "e1",
			StartNode: "n1",
			EndNode:   "n2",
			Type:      "KNOWS",
			Properties: map[string]any{
				"since": "2020",
			},
		}))

		p := filepath.Join(t.TempDir(), "backup-update-existing.json")
		require.NoError(t, os.WriteFile(p, []byte(`{
			"version":"1.0",
			"created_at":"2026-03-10T00:00:00Z",
			"nodes":[
				{"id":"n1","labels":["Person"],"properties":{"name":"NewAlice"}},
				{"id":"n2","labels":["Person"],"properties":{"name":"Bob"}}
			],
			"edges":[
				{"id":"e1","startNode":"n1","endNode":"n2","type":"KNOWS","properties":{"since":"2026"}}
			]
		}`), 0644))

		require.NoError(t, db.Restore(ctx, p))

		n1, err := base.GetNode(t.Context(), "n1")
		require.NoError(t, err)
		require.Equal(t, "NewAlice", n1.Properties["name"])

		e1, err := base.GetEdge(t.Context(), "e1")
		require.NoError(t, err)
		require.Equal(t, "2026", e1.Properties["since"])
	})

	t.Run("rebuilds mvcc heads after restore", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{Engine: baseEngine}
		db := &DB{
			storage:        storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage:    maint,
			config:         DefaultConfig(),
			searchServices: make(map[string]*dbSearchService),
		}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "backup-mvcc-restore.json")
		require.NoError(t, os.WriteFile(p, []byte(`{
			"version":"1.0",
			"created_at":"2026-03-10T00:00:00Z",
			"nodes":[{"id":"n1","labels":["Person"],"properties":{"name":"Alice"}}],
			"edges":[]
		}`), 0644))

		require.NoError(t, db.Restore(ctx, p))
		require.Equal(t, 1, maint.mvccRebuildCalls)
	})

	t.Run("returns temporal rebuild error after restore", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{Engine: baseEngine, rebuildErr: errors.New("temporal rebuild failed")}
		db := &DB{
			storage:        storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage:    maint,
			config:         DefaultConfig(),
			searchServices: make(map[string]*dbSearchService),
		}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "backup-temporal-rebuild-fail.json")
		require.NoError(t, os.WriteFile(p, []byte(`{
			"version":"1.0",
			"created_at":"2026-03-10T00:00:00Z",
			"nodes":[{"id":"n1","labels":["Person"],"properties":{"name":"Alice"}}],
			"edges":[]
		}`), 0644))

		err := db.Restore(ctx, p)
		require.ErrorContains(t, err, "failed to rebuild temporal indexes after restore")
		require.Equal(t, 1, maint.rebuildCalls)
	})

	t.Run("returns mvcc rebuild error after restore", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{Engine: baseEngine, mvccRebuildErr: errors.New("mvcc rebuild failed")}
		db := &DB{
			storage:        storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage:    maint,
			config:         DefaultConfig(),
			searchServices: make(map[string]*dbSearchService),
		}
		closeTestDBOnCleanup(t, db)

		p := filepath.Join(t.TempDir(), "backup-mvcc-rebuild-fail.json")
		require.NoError(t, os.WriteFile(p, []byte(`{
			"version":"1.0",
			"created_at":"2026-03-10T00:00:00Z",
			"nodes":[{"id":"n1","labels":["Person"],"properties":{"name":"Alice"}}],
			"edges":[]
		}`), 0644))

		err := db.Restore(ctx, p)
		require.ErrorContains(t, err, "failed to rebuild mvcc heads after restore")
		require.Equal(t, 1, maint.mvccRebuildCalls)
	})
}

func TestRestoreNativeRebuildsLiveSchemaAndSearch(t *testing.T) {
	config := DefaultConfig()
	config.Database.EncryptionPassword = externalTestPassword
	config.Database.AsyncWritesEnabled = false
	config.Memory.EmbeddingDimensions = 3
	source, err := Open(t.TempDir(), config)
	require.NoError(t, err)
	require.NoError(t, source.storage.GetSchema().AddUniqueConstraint("doc_key", "Doc", "key"))
	// An index of its own on another property: the constraint owns the key's (#884).
	require.NoError(t, source.storage.GetSchema().AddPropertyIndex("doc_content_index", "Doc", []string{"content"}))
	_, err = source.storage.CreateNode(t.Context(), &storage.Node{
		ID: "doc", Labels: []string{"Doc"},
		Properties:      map[string]interface{}{"key": "k1", "content": "restored"},
		ChunkEmbeddings: [][]float32{{1, 0, 0}},
	})
	require.NoError(t, err)
	backupPath := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(context.Background(), backupPath))
	require.NoError(t, source.Close())

	targetDir := t.TempDir()
	target, err := Open(targetDir, config)
	require.NoError(t, err)
	requestCtx, cancelRequest := context.WithCancel(context.Background())
	require.NoError(t, target.Restore(requestCtx, backupPath))
	cancelRequest()
	require.FileExists(t, filepath.Join(targetDir, nativeRestoreMarker))
	require.Len(t, schemaDefinitionForTest(t, target.storage.GetSchema()).Constraints, 1)
	require.Len(t, schemaDefinitionForTest(t, target.storage.GetSchema()).PropertyIndexes, 1)
	_, err = target.storage.CreateNode(t.Context(), &storage.Node{
		ID: "duplicate", Labels: []string{"Doc"}, Properties: map[string]interface{}{"key": "k1"},
	})
	require.Error(t, err)
	buildCtx, cancelBuild := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelBuild()
	require.NoError(t, target.ensureSearchIndexesBuilt(buildCtx, target.defaultDatabaseName()))
	service, err := target.GetOrCreateSearchService(target.defaultDatabaseName(), target.storage)
	require.NoError(t, err)
	require.True(t, service.GetBuildProgress().Ready)
	require.Equal(t, 1, service.EmbeddingCount())
	require.NoError(t, target.Close())

	reopened, err := Open(targetDir, config)
	require.NoError(t, err)
	defer reopened.Close()
	require.Len(t, schemaDefinitionForTest(t, reopened.storage.GetSchema()).Constraints, 1)
	require.Len(t, schemaDefinitionForTest(t, reopened.storage.GetSchema()).PropertyIndexes, 1)
}

func TestDB_TemporalMaintenance(t *testing.T) {
	ctx := context.Background()

	t.Run("delegates rebuild and prune to base storage", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{
			Engine:      baseEngine,
			pruneResult: 3,
		}
		db := &DB{
			storage:     storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage: maint,
			config:      DefaultConfig(),
		}

		require.NoError(t, db.RebuildTemporalIndexes(ctx))
		deleted, err := db.PruneTemporalHistory(ctx, storage.TemporalPruneOptions{
			MaxVersionsPerKey: 2,
			MinRetentionAge:   24 * time.Hour,
		})
		require.NoError(t, err)
		require.Equal(t, 1, maint.rebuildCalls)
		require.Equal(t, 1, maint.pruneCalls)
		require.Equal(t, int64(3), deleted)
		require.Equal(t, 2, maint.lastPrune.MaxVersionsPerKey)
		require.Equal(t, 24*time.Hour, maint.lastPrune.MinRetentionAge)
	})

	t.Run("returns zero when maintenance is unsupported", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		db := &DB{
			storage:     storage.NewNamespacedEngine(baseEngine, "nornic"),
			baseStorage: baseEngine,
			config:      DefaultConfig(),
		}

		require.NoError(t, db.RebuildTemporalIndexes(ctx))
		deleted, err := db.PruneTemporalHistory(ctx, storage.TemporalPruneOptions{MaxVersionsPerKey: 1})
		require.NoError(t, err)
		require.Zero(t, deleted)
	})

	t.Run("returns ErrClosed", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{Engine: baseEngine}
		db := &DB{
			storage:     storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage: maint,
			config:      DefaultConfig(),
		}
		db.work.CloseAdmission()

		require.ErrorIs(t, db.RebuildTemporalIndexes(ctx), ErrClosed)
		_, err := db.PruneTemporalHistory(ctx, storage.TemporalPruneOptions{MaxVersionsPerKey: 1})
		require.ErrorIs(t, err, ErrClosed)
	})

	t.Run("lifecycle admin methods delegate to base storage", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{
			Engine:          baseEngine,
			lifecycleStatus: map[string]interface{}{"enabled": true, "paused": false, "pressure_band": storage.PressureNormal},
		}
		db := &DB{
			storage:     storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage: maint,
			config:      DefaultConfig(),
		}

		status, err := db.LifecycleStatus()
		require.NoError(t, err)
		require.Equal(t, true, status["enabled"])
		require.Equal(t, storage.PressureNormal, status["pressure_band"])

		require.NoError(t, db.TriggerLifecyclePrune(ctx))
		require.Equal(t, ctx, maint.lifecyclePruneCtx)
		require.NoError(t, db.PauseLifecycle())
		require.NoError(t, db.ResumeLifecycle())
		require.Equal(t, 1, maint.lifecyclePaused)
		require.Equal(t, 1, maint.lifecycleResumed)
	})

	t.Run("lifecycle admin methods fallback and closed handling", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		db := &DB{
			storage:     storage.NewNamespacedEngine(baseEngine, "nornic"),
			baseStorage: baseEngine,
			config:      DefaultConfig(),
		}

		status, err := db.LifecycleStatus()
		require.NoError(t, err)
		require.Equal(t, false, status["enabled"])
		require.NoError(t, db.TriggerLifecyclePrune(ctx))
		require.NoError(t, db.PauseLifecycle())
		require.NoError(t, db.ResumeLifecycle())

		db.work.CloseAdmission()
		_, err = db.LifecycleStatus()
		require.ErrorIs(t, err, ErrClosed)
		require.ErrorIs(t, db.TriggerLifecyclePrune(ctx), ErrClosed)
		require.ErrorIs(t, db.PauseLifecycle(), ErrClosed)
		require.ErrorIs(t, db.ResumeLifecycle(), ErrClosed)
	})
}

func TestDB_MVCCMaintenance(t *testing.T) {
	ctx := context.Background()

	t.Run("delegates rebuild and prune to base storage", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{
			Engine:          baseEngine,
			mvccPruneResult: 4,
		}
		db := &DB{
			storage:     storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage: maint,
			config:      DefaultConfig(),
		}

		require.NoError(t, db.RebuildMVCCHeads(ctx))
		deleted, err := db.PruneMVCCVersions(ctx, storage.MVCCPruneOptions{
			MaxVersionsPerKey: 2,
			MinRetentionAge:   12 * time.Hour,
		})
		require.NoError(t, err)
		require.Equal(t, 1, maint.mvccRebuildCalls)
		require.Equal(t, 1, maint.mvccPruneCalls)
		require.Equal(t, int64(4), deleted)
		require.Equal(t, 2, maint.lastMVCCPrune.MaxVersionsPerKey)
		require.Equal(t, 12*time.Hour, maint.lastMVCCPrune.MinRetentionAge)
	})

	t.Run("returns zero when maintenance is unsupported", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		db := &DB{
			storage:     storage.NewNamespacedEngine(baseEngine, "nornic"),
			baseStorage: baseEngine,
			config:      DefaultConfig(),
		}

		require.NoError(t, db.RebuildMVCCHeads(ctx))
		deleted, err := db.PruneMVCCVersions(ctx, storage.MVCCPruneOptions{MaxVersionsPerKey: 1})
		require.NoError(t, err)
		require.Zero(t, deleted)
	})

	t.Run("returns ErrClosed", func(t *testing.T) {
		baseEngine := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = baseEngine.Close() })
		maint := &temporalMaintenanceTestEngine{Engine: baseEngine}
		db := &DB{
			storage:     storage.NewNamespacedEngine(maint, "nornic"),
			baseStorage: maint,
			config:      DefaultConfig(),
		}
		db.work.CloseAdmission()

		require.ErrorIs(t, db.RebuildMVCCHeads(ctx), ErrClosed)
		_, err := db.PruneMVCCVersions(ctx, storage.MVCCPruneOptions{MaxVersionsPerKey: 1})
		require.ErrorIs(t, err, ErrClosed)
	})
}

// =============================================================================
// GDPR Compliance Tests
// =============================================================================
