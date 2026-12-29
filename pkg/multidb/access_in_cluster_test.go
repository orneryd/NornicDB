package multidb_test

import (
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// countedAccess is the store beneath a cluster, which notes the entities of results.
type countedAccess struct {
	*storage.WALEngine
	entities []string
}

func (c *countedAccess) RecordMaterializedAccess(entity string) {
	c.entities = append(c.entities, entity)
}

// The ON ACCESS rules of a promotion policy read how often results returned an entity. A server in
// a cluster tells the store so, as one alone does.
func TestResultAccessReachesTheStoreInACluster(t *testing.T) {
	raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	_, err = storage.NewNamespacedEngine(raw, "a").CreateNode(t.Context(), &storage.Node{ID: "n", Labels: []string{"Doc"}})
	require.NoError(t, err)
	store := &countedAccess{WALEngine: serverStore(t, raw)}
	for name, beneath := range map[string]storage.Engine{"alone": store, "cluster": replication.NewReplicatedEngine(store, nil, time.Second)} {
		store.entities = nil
		executor := cypher.NewStorageExecutor(storage.NewNamespacedEngine(beneath, "a"), cypher.QueryCachePolicy{})
		_, err := executor.Execute(t.Context(), "MATCH (n:Doc) RETURN n", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"a:n"}, store.entities, name)
	}
}
