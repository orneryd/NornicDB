package nornicdb

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// NOR-412: resolveClusterStartup for eight settings of NORNICDB_CLUSTER_MODE
// and the data directories. The unset and the standalone mode get the large
// journal record policy and no replication configuration; ha_standby, raft,
// multi_region and an unknown mode get the standard policy and a replication
// configuration with that mode and directory.

func TestClusterStartupResolution(t *testing.T) {
	for _, tc := range []struct {
		mode, clusterDir, dataDir string
		wantPolicy                storage.WALRecordPolicy
		wantReplication           bool
		wantWALDir                string
	}{
		{mode: "", dataDir: "data", wantPolicy: storage.WALRecordsLarge, wantWALDir: filepath.Join("data", "replication", "wal")},
		{mode: "standalone", dataDir: "data", wantPolicy: storage.WALRecordsLarge, wantWALDir: filepath.Join("data", "replication", "wal")},
		{mode: "standalone", dataDir: "", wantPolicy: storage.WALRecordsLarge, wantWALDir: ""},
		{mode: "standalone", clusterDir: "elsewhere", dataDir: "", wantPolicy: storage.WALRecordsLarge, wantWALDir: filepath.Join("elsewhere", "wal")},
		{mode: "ha_standby", dataDir: "data", wantReplication: true, wantWALDir: filepath.Join("data", "replication", "wal")},
		{mode: "raft", dataDir: "", wantReplication: true, wantWALDir: filepath.Join("data", "replication", "wal")},
		{mode: "multi_region", clusterDir: "elsewhere", dataDir: "data", wantReplication: true, wantWALDir: filepath.Join("elsewhere", "wal")},
		// An unknown mode gets the standard policy and a replication configuration.
		{mode: "not-a-mode", dataDir: "data", wantReplication: true, wantWALDir: filepath.Join("data", "replication", "wal")},
	} {
		t.Run(tc.mode+"/"+tc.clusterDir+"/"+tc.dataDir, func(t *testing.T) {
			t.Setenv("NORNICDB_CLUSTER_MODE", tc.mode)
			t.Setenv("NORNICDB_CLUSTER_DATA_DIR", tc.clusterDir)
			startup := resolveClusterStartup(tc.dataDir, nil)
			require.Equal(t, tc.wantPolicy, startup.walRecordPolicy())
			require.Equal(t, tc.wantWALDir, startup.replicationWALDir)
			require.Equal(t, tc.wantReplication, startup.replication != nil)
			if startup.replication != nil {
				require.Equal(t, replication.ReplicationMode(tc.mode), startup.replication.Mode)
				require.Equal(t, filepath.Dir(tc.wantWALDir), startup.replication.DataDir)
			}
		})
	}
}

func TestOpenWithReplicationUsesCallerAcknowledgementPolicy(t *testing.T) {
	t.Setenv("NORNICDB_CLUSTER_MODE", "standalone")
	envDir := filepath.Join(t.TempDir(), "env-replication")
	t.Setenv("NORNICDB_CLUSTER_DATA_DIR", envDir)

	for _, mode := range []replication.SyncMode{replication.SyncAsync, replication.SyncQuorum} {
		t.Run(string(mode), func(t *testing.T) {
			envMode := replication.SyncQuorum
			if mode == replication.SyncQuorum {
				envMode = replication.SyncAsync
			}
			t.Setenv("NORNICDB_CLUSTER_HA_SYNC_MODE", string(envMode))

			clusterConfig := replication.DefaultConfig()
			clusterConfig.Mode = replication.ModeHAStandby
			clusterConfig.NodeID = "typed-primary"
			clusterConfig.BindAddr = "127.0.0.1:0"
			clusterConfig.DataDir = ""
			clusterConfig.HAStandby.Role = "primary"
			clusterConfig.HAStandby.PeerAddr = "127.0.0.1:0"
			clusterConfig.HAStandby.SyncMode = mode

			dir := t.TempDir()
			db, err := OpenWithReplication(dir, startupConfig(), *clusterConfig)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			require.IsType(t, &replication.HAStandbyReplicator{}, db.GetReplicator())
			require.DirExists(t, filepath.Join(dir, "replication", "wal"))
			require.NoDirExists(t, envDir)

			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err = db.CreateNode(ctx, []string{"ConfigProbe"}, nil)
			if mode == replication.SyncAsync {
				require.NoError(t, err)
				return
			}
			var accepted *storage.AcceptedCommitError
			require.ErrorAs(t, err, &accepted)
			require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		})
	}
}

// startupFrameVersions counts, by version byte, the frames of the files under dir whose names end in
// .log or .wal; a file is read from its start for as long as a frame begins with the WAL magic.
func startupFrameVersions(t *testing.T, dir string) map[uint8]int {
	t.Helper()
	versions := map[uint8]int{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".log") && !strings.HasSuffix(path, ".wal") {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for offset := 0; offset+9 <= len(raw) && string(raw[offset:offset+4]) == "WALE"; {
			versions[raw[offset+4]]++
			size := int(binary.LittleEndian.Uint32(raw[offset+5:]))
			offset += (9 + size + 4 + 8 + 7) &^ 7
		}
		return nil
	}))
	return versions
}

// startupUpdateRecord returns the semantic version of the journal record of
// the last node update in the server's journal, and how many chunk vectors
// its node image carries.
func startupUpdateRecord(t *testing.T, dir string) (version uint16, vectors int) {
	t.Helper()
	entries, err := storage.ReadWALEntriesFromDir(context.Background(), filepath.Join(dir, "wal"))
	require.NoError(t, err)
	for _, entry := range entries {
		if entry.Operation != storage.OpEntityCommit {
			continue
		}
		rendered, err := storage.EntryPayloadJSON(entry)
		require.NoError(t, err)
		var data struct {
			Payload []byte `json:"payload"`
		}
		require.NoError(t, json.Unmarshal([]byte(rendered), &data))
		envelope, ops, err := storage.DecodeEntityTransaction(data.Payload)
		require.NoError(t, err)
		for _, op := range ops {
			if op.Type == storage.OpUpdateNode && op.Node != nil {
				version, vectors = envelope.Version, len(op.Node.ChunkEmbeddings)
				require.NotEqual(t, storage.ManagedVectorReferences{}, envelope.VectorReferences, "local unchanged-vector updates retain an explicit durable reference")
			}
		}
	}
	return version, vectors
}

// startupReplicatedUpdate returns the same for the node update a cluster
// member replicated: the command its replication journal holds.
func startupReplicatedUpdate(t *testing.T, dir string) (version uint16, vectors int) {
	t.Helper()
	entries, err := storage.ReadWALEntriesFromDir(context.Background(), filepath.Join(dir, "replication", "wal"))
	require.NoError(t, err)
	for _, entry := range entries {
		var record struct {
			Command *replication.Command `json:"cmd"`
		}
		if json.Unmarshal(entry.Data, &record) != nil || record.Command == nil {
			continue
		}
		envelope, ops, err := storage.DecodeEntityTransaction(record.Command.Data)
		if err != nil {
			continue // not a transaction command
		}
		for _, op := range ops {
			if op.Type == storage.OpUpdateNode && op.Node != nil {
				version, vectors = envelope.Version, len(op.Node.ChunkEmbeddings)
			}
		}
	}
	return version, vectors
}

func startupClusterEnv(t *testing.T, mode, dir string) {
	t.Helper()
	env := map[string]string{
		"NORNICDB_CLUSTER_MODE": mode, "NORNICDB_CLUSTER_DATA_DIR": filepath.Join(dir, "replication"),
		"NORNICDB_CLUSTER_NODE_ID": "startup-node", "NORNICDB_CLUSTER_BIND_ADDR": "127.0.0.1:0", "NORNICDB_CLUSTER_ADVERTISE_ADDR": "127.0.0.1:0",
		"NORNICDB_CLUSTER_REPLICATION_SECRET": "", "NORNICDB_CLUSTER_TLS_ENABLED": "false",
		"NORNICDB_CLUSTER_HA_ROLE": "primary", "NORNICDB_CLUSTER_HA_PEER_ADDR": "127.0.0.1:1", "NORNICDB_CLUSTER_HA_SYNC_MODE": "async",
		"NORNICDB_CLUSTER_HA_AUTO_FAILOVER": "false", "NORNICDB_CLUSTER_RAFT_BOOTSTRAP": "true", "NORNICDB_CLUSTER_RAFT_PEERS": "",
		"NORNICDB_CLUSTER_REGION_ID": "startup-region",
	}
	for key, value := range env {
		t.Setenv(key, value)
	}
}

const startupDims = 64

func startupConfig() *Config {
	c := plaintextTestConfig()
	c.Database.AsyncWritesEnabled = false
	c.Database.StrictDurability = true
	c.Database.WALSyncMode = "immediate"
	c.Database.WALAutoCompactionEnabled = false
	c.Memory.DecayEnabled = false
	c.Memory.AutoLinksEnabled = false
	c.Memory.EmbeddingEnabled = false
	c.Memory.EmbeddingDimensions = startupDims
	c.EmbeddingWorker.PropertiesInclude = []string{"text"}
	c.EmbeddingWorker.IncludeLabels = false
	return c
}

// startupWorkload waits for a leader when the server has a replicator. It then
// creates one node with 4 chunk vectors, updates its flag in an explicit
// transaction that does not touch the vectors (submitted through the engine's
// EntityCommitSubmitter), and creates 900 nodes of 20 KB in one BulkCreateNodes
// call, whose result it returns.
func startupWorkload(t *testing.T, db *DB) error {
	t.Helper()
	ctx := context.Background()
	if replicator := db.GetReplicator(); replicator != nil {
		waitCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
		require.NoError(t, replicator.WaitForLeader(waitCtx))
		cancel()
	}
	store := db.GetStorage()
	vectors := make([][]float32, 4)
	for i := range vectors {
		vectors[i] = make([]float32, startupDims)
		for j := range vectors[i] {
			vectors[i][j] = float32(i*startupDims+j) / 7
		}
	}
	_, err := store.CreateNode(ctx, &storage.Node{
		ID: "startup-emb", Labels: []string{"Emb"}, Properties: map[string]any{"text": "kept", "flag": false},
		ChunkEmbeddings: vectors,
		EmbedMeta:       map[string]any{"has_embedding": true, "chunk_count": 4, "embedding_dimensions": startupDims, "embedding_model": "synthetic"},
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		stored, err := store.GetNode(ctx, "startup-emb")
		return err == nil && len(stored.ChunkEmbeddings) == 4
	}, 30*time.Second, 20*time.Millisecond, "the seeded node holds its vectors")

	base := db.GetBaseStorageForManager()
	tx, err := storage.BeginEntityTransaction(ctx, unwrapToBadgerEngine(base), storage.CommitModeExplicit)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("nornic"))
	node, err := tx.GetNode(ctx, "nornic:startup-emb")
	require.NoError(t, err)
	node = storage.CopyNode(node)
	node.Properties["flag"] = true
	require.NoError(t, tx.UpdateGraphNode(ctx, storage.NodeUpdateRequest{After: node}))
	prepared, err := tx.PrepareEntityCommit(ctx, storage.EntityCommitRequest{LogicalID: "startup-update"})
	require.NoError(t, err)
	t.Cleanup(prepared.Abort)
	receipt, err := base.(storage.EntityCommitSubmitter).SubmitEntityCommit(ctx, prepared, nil)
	require.NoError(t, err)
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	if err := receipt.Wait(waitCtx); err != nil {
		t.Logf("update receipt: %v", err) // a Raft receipt can report pending although it applies
	}
	cancel()
	require.Eventually(t, func() bool {
		stored, err := store.GetNode(ctx, "startup-emb")
		return err == nil && stored.Properties["flag"] == true
	}, 30*time.Second, 20*time.Millisecond, "the update applied")

	large, text := make([]*storage.Node, 900), strings.Repeat("p", 20<<10)
	for i := range large {
		large[i] = &storage.Node{ID: storage.NodeID("startup-large-" + strconv.Itoa(i)), Labels: []string{"Large"}, Properties: map[string]any{"text": text}}
	}
	return store.BulkCreateNodes(ctx, large)
}

// What a server opened with nornicdb.Open journals in five modes. In each, the
// local update journal uses version 7 with a durable vector reference and no
// inline coordinates. The peer command remains a complete version-3 image. In the unset and the standalone mode there
// is no replicator, the 900-node transaction commits and the WAL files under
// the data directory hold part frames (frame version 7). In ha_standby, raft
// and multi_region there is a replicator, the replicated update command is
// version 3 with 4 vectors, and the WAL files under the data directory hold
// frames of version 6 and none of version 7; the outcome of the 900-node
// transaction is logged there, not asserted.
func TestOpenJournalRecordsByClusterMode(t *testing.T) {
	for _, mode := range []string{"", "standalone", "ha_standby", "raft", "multi_region"} {
		t.Run("mode="+mode, func(t *testing.T) {
			dir := t.TempDir()
			startupClusterEnv(t, mode, dir)
			db, err := Open(dir, startupConfig())
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			largeErr := startupWorkload(t, db)
			version, vectors := startupUpdateRecord(t, dir)
			frames := startupFrameVersions(t, dir)
			t.Logf("mode=%q: update record version %d with %d vectors; frame versions %v; large transaction: %v", mode, version, vectors, frames, largeErr)

			require.Equal(t, uint16(7), version)
			require.Zero(t, vectors, "the local update references its exact anchored coordinates")
			if mode == "" || mode == "standalone" {
				require.Nil(t, db.GetReplicator())
				require.NoError(t, largeErr, "a single node commits a transaction larger than one frame")
				require.Positive(t, frames[7], "as a spanned record")
				return
			}
			require.NotNil(t, db.GetReplicator())
			version, vectors = startupReplicatedUpdate(t, dir)
			require.Equal(t, uint16(3), version, "and so does the command it replicates")
			require.Equal(t, 4, vectors)
			require.Zero(t, frames[7], "the cluster member's WAL files hold no part frame")
			require.Positive(t, frames[6])
		})
	}
}

// startupEnvFlip changes the cluster environment the first time the server's
// logger is given attributes. The test asserts that this happened while Open
// ran, not where in Open.
type startupEnvFlip struct {
	slog.Handler
	flip    func()
	flipped *atomic.Bool
}

func (h startupEnvFlip) WithAttrs(attrs []slog.Attr) slog.Handler {
	if h.flipped.CompareAndSwap(false, true) {
		h.flip()
	}
	return startupEnvFlip{Handler: h.Handler.WithAttrs(attrs), flip: h.flip, flipped: h.flipped}
}

// A change of the cluster environment made while Open runs (startupEnvFlip), in
// two cases. A server opened as standalone and switched to ha_standby has no
// replicator, commits the 900-node transaction and writes part frames. A server
// opened as ha_standby and switched to standalone has a replicator, its
// replication WAL is in the directory of the first environment, and it writes
// no part frame. In both, nothing is created in the directory the changed
// environment names.
func TestOpenKeepsItsClusterConfigurationWhenTheEnvironmentChanges(t *testing.T) {
	for _, tc := range []struct{ name, start, flipTo string }{
		{"standalone stays standalone", "standalone", "ha_standby"},
		{"cluster member stays a member", "ha_standby", "standalone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, other := t.TempDir(), t.TempDir()
			startupClusterEnv(t, tc.start, dir)
			var flipped atomic.Bool
			config := startupConfig()
			config.Logger = slog.New(startupEnvFlip{Handler: slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}), flipped: &flipped, flip: func() {
				_ = os.Setenv("NORNICDB_CLUSTER_MODE", tc.flipTo)
				_ = os.Setenv("NORNICDB_CLUSTER_DATA_DIR", filepath.Join(other, "replication"))
			}})
			db, err := Open(dir, config)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			require.True(t, flipped.Load(), "the environment changed while Open ran")
			_, statErr := os.Stat(filepath.Join(other, "replication"))
			require.True(t, os.IsNotExist(statErr), "nothing was created in the directory the changed environment names")

			largeErr := startupWorkload(t, db)
			version, vectors := startupUpdateRecord(t, dir)
			frames := startupFrameVersions(t, dir)
			require.Equal(t, uint16(7), version)
			require.Zero(t, vectors, "the local journal references exact managed coordinates")
			if tc.start == "standalone" {
				require.Nil(t, db.GetReplicator())
				require.NoError(t, largeErr)
				require.Positive(t, frames[7])
				return
			}
			require.NotNil(t, db.GetReplicator(), "the server has a replicator")
			_, statErr = os.Stat(filepath.Join(dir, "replication", "wal"))
			require.NoError(t, statErr, "its replication WAL is in the directory of the first environment")
			require.Zero(t, frames[7])
		})
	}
}

func TestOpenRefusesFencedGraphAfterRestart(t *testing.T) {
	dir := t.TempDir()
	config := replication.DefaultConfig()
	config.Mode = replication.ModeHAStandby
	config.NodeID = "old-primary"
	config.HAStandby.Role = "primary"
	config.HAStandby.PeerAddr = "127.0.0.1:0"
	config.DataDir = t.TempDir() // The fence is independent of the journal path.
	config.ReplicationSecret = strings.Repeat("x", 32)

	db, err := OpenWithReplication(dir, startupConfig(), *config)
	require.NoError(t, err)
	repl := db.GetReplicator().(*replication.HAStandbyReplicator)
	_, err = db.CreateNode(t.Context(), []string{"BeforeFence"}, nil)
	require.NoError(t, err)
	response, err := repl.HandleFence(&replication.FenceRequest{Reason: "fixture"})
	require.NoError(t, err)
	require.True(t, response.Fenced)
	require.False(t, repl.IsLeader())
	require.NoError(t, db.Close())

	_, err = OpenWithReplication(dir, startupConfig(), *config)
	require.ErrorContains(t, err, "durably fenced")
	config.Mode = replication.ModeStandalone
	_, err = OpenWithReplication(dir, startupConfig(), *config)
	require.ErrorContains(t, err, "durably fenced")
}
