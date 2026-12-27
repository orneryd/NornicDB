package nornicdb

import (
	"fmt"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/qdrantgrpc"
	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
	"github.com/stretchr/testify/require"
)

func TestBadgerReadCacheAcrossRootsAndIsolatedStores(t *testing.T) {
	const blockBudget = 4 << 20
	const indexBudget = 2 << 20
	t.Setenv("NORNICDB_BADGER_READ_CACHE_BYTES", fmt.Sprint(blockBudget+indexBudget))
	dir := t.TempDir()
	startupClusterEnv(t, "standalone", dir)
	root, catalog := openIsolatedServer(t, dir)
	secondRoot, _ := openIsolatedServer(t, t.TempDir())
	ctx := t.Context()
	const tenant = "tenant"
	require.NoError(t, catalog.CreateDatabase(ctx, multidb.DatabaseCreateRequest{
		Name: tenant, Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated},
	}))
	isolated, err := catalog.GetStorage(tenant)
	require.NoError(t, err)
	engines := []storage.Engine{root.GetStorage(), secondRoot.GetStorage(), isolated}
	collections, err := qdrantgrpc.NewDatabaseCollectionStore(catalog, nil)
	require.NoError(t, err)
	for _, name := range []string{"collection_a", "collection_b"} {
		_, err := qdrantgrpc.NewCollectionsService(collections, nil).Create(ctx, &qpb.CreateCollection{
			CollectionName: name,
			VectorsConfig: &qpb.VectorsConfig{Config: &qpb.VectorsConfig_Params{
				Params: &qpb.VectorParams{Size: 4, Distance: qpb.Distance_Cosine},
			}},
		})
		require.NoError(t, err)
		engine, _, err := collections.Open(ctx, name)
		require.NoError(t, err)
		engines = append(engines, engine)
	}

	main := unwrapToBadgerEngine(root.GetStorage())
	require.NotNil(t, main)
	blocks, indexes := main.DB().BlockCacheMetrics(), main.DB().IndexCacheMetrics()
	handles := make(map[*badger.DB]struct{}, len(engines))
	for i, engine := range engines {
		owner := unwrapToBadgerEngine(engine)
		require.NotNil(t, owner)
		db := owner.DB()
		require.NotContains(t, handles, db, "each fixture must own a distinct Badger store")
		handles[db] = struct{}{}
		require.Same(t, blocks, db.BlockCacheMetrics())
		require.Same(t, indexes, db.IndexCacheMetrics())
		capacity, err := db.CacheMaxCost(badger.BlockCache, -1)
		require.NoError(t, err)
		require.EqualValues(t, blockBudget, capacity)
		_, err = engine.CreateNode(ctx, &storage.Node{ID: "same", Properties: map[string]any{"owner": i}})
		require.NoError(t, err)
	}
	for i, engine := range engines {
		node, err := engine.GetNode(ctx, "same")
		require.NoError(t, err)
		require.EqualValues(t, i, node.Properties["owner"])
	}
	require.NoError(t, root.Close())
	peer := unwrapToBadgerEngine(secondRoot.GetStorage())
	require.NotNil(t, peer)
	require.Same(t, blocks, peer.DB().BlockCacheMetrics())
	_, err = secondRoot.GetStorage().GetNode(ctx, "same")
	require.NoError(t, err)
}
