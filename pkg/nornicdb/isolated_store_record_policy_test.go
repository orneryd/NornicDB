package nornicdb

import (
	"fmt"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const (
	isolatedRecordNodeCount = 512
	isolatedRecordNodeSize  = 32 << 10
)

// isolatedRecordBatch returns a batch whose single journal record exceeds one
// 16 MiB WAL frame. Every node shares one payload string to keep test memory
// bounded; the serialized record still carries the full property per node.
func isolatedRecordBatch(prefix string) []*storage.Node {
	payload := strings.Repeat("p", isolatedRecordNodeSize)
	nodes := make([]*storage.Node, isolatedRecordNodeCount)
	for i := range nodes {
		nodes[i] = &storage.Node{
			ID:         storage.NodeID(fmt.Sprintf("%s-%d", prefix, i)),
			Labels:     []string{"Large"},
			Properties: map[string]any{"text": payload},
		}
	}
	return nodes
}

// isolatedRecordWAL walks an engine's wrapper chain to the journal that writes
// its records.
func isolatedRecordWAL(t *testing.T, eng storage.Engine) *storage.WAL {
	t.Helper()
	for {
		if owner, ok := eng.(interface{ GetWAL() *storage.WAL }); ok {
			wal := owner.GetWAL()
			require.NotNil(t, wal, "missing journal in %T", eng)
			return wal
		}
		next, ok := eng.(storage.EngineUnwrapper)
		require.True(t, ok, "missing journal in %T", eng)
		eng = next.GetInnerEngine()
	}
}

// openIsolatedServer opens a persistent server and the catalog owner the
// server builds for it.
func openIsolatedServer(t *testing.T, dir string) (*DB, *multidb.DatabaseManager) {
	t.Helper()
	db, err := Open(dir, startupConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	mc := multidb.DefaultConfig()
	mc.IsolatedStores = db.IsolatedStoreConfig()
	require.NotNil(t, mc.IsolatedStores, "a persistent standalone server supplies isolated stores")
	manager, err := multidb.NewDatabaseManager(db.LifetimeContext(), db.GetBaseStorageForManager(), mc)
	require.NoError(t, err)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	return db, manager
}

// On a persistent standalone server the default database and every created
// database journal the same large-record policy: a batch whose record exceeds
// one WAL frame commits.
func TestIsolatedStoreJournalRecordPolicy(t *testing.T) {
	t.Run("default database", func(t *testing.T) {
		dir := t.TempDir()
		startupClusterEnv(t, "standalone", dir)
		db, _ := openIsolatedServer(t, dir)
		store := db.GetStorage()
		require.NoError(t, store.BulkCreateNodes(t.Context(), isolatedRecordBatch("default")))
		count, err := store.NodeCount(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, isolatedRecordNodeCount, count)
		require.Equal(t, storage.WALRecordsLarge, isolatedRecordWAL(t, store).Config().RecordPolicy)
	})

	for _, tc := range []struct {
		name    string
		options map[string]string
	}{
		{name: "plain created database"},
		{name: "experimental layout database", options: map[string]string{multidb.OptionPhysicalLayout: multidb.LayoutExperimental}},
		{name: "shared storage database", options: map[string]string{multidb.OptionStorageLayout: multidb.StorageShared}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			startupClusterEnv(t, "standalone", dir)
			db, manager := openIsolatedServer(t, dir)
			require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "db1", Options: tc.options}))
			store, err := manager.GetStorage("db1")
			require.NoError(t, err)
			require.NoError(t, store.BulkCreateNodes(t.Context(), isolatedRecordBatch("tenant")),
				"the created database commits a record larger than one frame")
			count, err := store.NodeCount(t.Context())
			require.NoError(t, err)
			require.EqualValues(t, isolatedRecordNodeCount, count)
			require.Equal(t, db.wal.Config().RecordPolicy, isolatedRecordWAL(t, store).Config().RecordPolicy,
				"the created database journal uses the deployment record policy")
		})
	}

	t.Run("existing isolated database on reopen", func(t *testing.T) {
		dir := t.TempDir()
		startupClusterEnv(t, "standalone", dir)
		db, manager := openIsolatedServer(t, dir)
		require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "db1"}))
		store, err := manager.GetStorage("db1")
		require.NoError(t, err)
		const marker = "kept across reopen"
		_, err = store.CreateNode(t.Context(), &storage.Node{ID: "kept", Labels: []string{"Note"}, Properties: map[string]any{"name": marker}})
		require.NoError(t, err)
		require.NoError(t, db.Close())

		reopened, reopenedManager := openIsolatedServer(t, dir)
		store, err = reopenedManager.GetStorage("db1")
		require.NoError(t, err)
		require.NoError(t, store.BulkCreateNodes(t.Context(), isolatedRecordBatch("reopened")),
			"the reopened database commits a record larger than one frame")
		count, err := store.NodeCount(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, isolatedRecordNodeCount+1, count)
		kept, err := store.GetNode(t.Context(), "kept")
		require.NoError(t, err)
		require.Equal(t, marker, kept.Properties["name"])
		require.Equal(t, reopened.wal.Config().RecordPolicy, isolatedRecordWAL(t, store).Config().RecordPolicy,
			"the reopened database journal uses the deployment record policy")
	})
}

// A clustered server keeps the standard record policy on the isolated journal
// owner too, so isolated storage never expands clustered limits.
func TestIsolatedStoreJournalKeepsClusterRecordPolicy(t *testing.T) {
	dir := t.TempDir()
	startupClusterEnv(t, "ha_standby", dir)
	db, err := Open(dir, startupConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.Nil(t, db.IsolatedStoreConfig(), "isolated stores are standalone-only")
	require.Equal(t, storage.WALRecordsStandard, db.wal.Config().RecordPolicy)

	isolatedRoot := t.TempDir()
	_, isoDir, err := storage.CreatePreparedDatabaseDirectory(isolatedRoot, "cluster-iso")
	require.NoError(t, err)
	engine, err := db.openIsolatedStore(t.Context(), isoDir, "cluster-iso", nil, nil, false, true)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	require.Equal(t, storage.WALRecordsStandard, isolatedRecordWAL(t, engine).Config().RecordPolicy,
		"a cluster member's isolated journal keeps the standard policy")
	scoped := storage.NewNamespacedEngine(engine, "cluster-iso")
	err = scoped.BulkCreateNodes(t.Context(), isolatedRecordBatch("cluster"))
	require.ErrorContains(t, err, "exceeds maximum WAL frame size",
		"a cluster member's isolated journal refuses a record larger than one frame")
}
