package storage

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestBadgerProcessReadCacheSharesBudget(t *testing.T) {
	const blockBudget = 4 << 20
	const indexBudget = 2 << 20
	t.Setenv("NORNICDB_BADGER_READ_CACHE_BYTES", fmt.Sprint(blockBudget+indexBudget))
	const totalKeys = 1536
	for _, count := range []int{1, 3} {
		t.Run(fmt.Sprintf("stores_%d", count), func(t *testing.T) {
			keys := totalKeys / count
			rng := rand.New(rand.NewSource(1))
			stores := make([]*BadgerEngine, count)
			expected := make([]map[NodeID]string, count)
			for i := range stores {
				opts := BadgerOptions{DataDir: t.TempDir(), HighPerformance: true}
				writer, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
				require.NoError(t, err)
				expected[i] = make(map[NodeID]string)
				for n := 0; n < keys; n += 32 {
					nodes := make([]*Node, 0, 32)
					for j := n; j < n+32; j++ {
						id := NodeID(fmt.Sprintf("db:n%d", j))
						payload := make([]byte, 16<<10)
						_, _ = rng.Read(payload)
						expected[i][id] = string(payload)
						nodes = append(nodes, &Node{ID: id, Properties: map[string]any{"text": expected[i][id]}})
					}
					require.NoError(t, writer.BulkCreateNodes(t.Context(), nodes))
				}
				require.NoError(t, writer.Close())
				stores[i], err = fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
				require.NoError(t, err)
			}
			blocks := stores[0].db.BlockCacheMetrics()
			indexes := stores[0].db.IndexCacheMetrics()
			for i, store := range stores {
				require.Same(t, blocks, store.db.BlockCacheMetrics())
				require.Same(t, indexes, store.db.IndexCacheMetrics())
				limit, err := store.db.CacheMaxCost(badger.BlockCache, -1)
				require.NoError(t, err)
				require.EqualValues(t, blockBudget, limit)
				limit, err = store.db.CacheMaxCost(badger.IndexCache, -1)
				require.NoError(t, err)
				require.EqualValues(t, indexBudget, limit)
				for id, payload := range expected[i] {
					node, err := store.GetNode(t.Context(), id)
					require.NoError(t, err)
					require.Equal(t, payload, node.Properties["text"])
				}
			}
			var retained uint64
			require.Eventually(t, func() bool {
				added, evicted := blocks.CostAdded(), blocks.CostEvicted()
				if added <= blockBudget || evicted > added {
					return false
				}
				retained = added - evicted
				return retained <= blockBudget
			}, 3*time.Second, 20*time.Millisecond)
			t.Logf("%d stores served %d nodes with %d of %d aggregate block cache bytes retained", count, totalKeys, retained, blockBudget)
			require.NoError(t, stores[0].Close())
			if count == 1 {
				return
			}
			require.Same(t, blocks, stores[1].db.BlockCacheMetrics())
			for id, payload := range expected[1] {
				node, err := stores[1].GetNode(t.Context(), id)
				require.NoError(t, err)
				require.Equal(t, payload, node.Properties["text"])
			}
		})
	}
}

func TestBadgerProcessReadCacheRejectsInvalidSetting(t *testing.T) {
	for _, raw := range []string{"0", "2", "-1", "128m", "9223372036854775808"} {
		t.Run(raw, func(t *testing.T) {
			t.Setenv("NORNICDB_BADGER_READ_CACHE_BYTES", raw)
			dir := filepath.Join(t.TempDir(), "not-yet-created")
			_, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir}))
			require.ErrorIs(t, err, ErrInvalidData)
			require.NoDirExists(t, dir)
		})
	}
}

func TestBadgerProcessReadCacheThroughNativeReopenAndRestore(t *testing.T) {
	t.Setenv("NORNICDB_BADGER_READ_CACHE_BYTES", "")
	// The serializer migration opens this way. The unprofiled Badger options
	// have no index cache by default and must share a complete process pool.
	peerOptions := badger.DefaultOptions(t.TempDir()).WithLogger(nil)
	require.Zero(t, peerOptions.IndexCacheSize)
	peer, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(peerOptions))
	require.NoError(t, err)
	blocks, indexes := peer.BlockCacheMetrics(), peer.IndexCacheMetrics()
	require.NotNil(t, blocks)
	require.NotNil(t, indexes)
	indexCapacity, err := peer.CacheMaxCost(badger.IndexCache, -1)
	require.NoError(t, err)
	require.Positive(t, indexCapacity)

	opts := BadgerOptions{DataDir: t.TempDir(), LowMemory: true}
	engine, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
	require.NoError(t, err)
	nodeID := NodeID("shared-cache:kept")
	_, err = engine.CreateNode(t.Context(), &Node{ID: nodeID, Properties: map[string]any{"name": "kept"}})
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "store.backup")
	require.NoError(t, engine.Backup(path))
	err = engine.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: nodeID, Properties: map[string]any{"name": "changed"}}})
	require.NoError(t, err)
	require.NoError(t, engine.Restore(path))
	require.Same(t, blocks, engine.db.BlockCacheMetrics())
	require.Same(t, indexes, engine.db.IndexCacheMetrics())

	native, err := engine.reopenForPostMigrationCompaction(engine.db.Opts().WithSharedReadCache(nil))
	require.NoError(t, err)
	require.Same(t, blocks, native.BlockCacheMetrics())
	require.Same(t, indexes, native.IndexCacheMetrics())
	kept, err := engine.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, "kept", kept.Properties["name"])
}
