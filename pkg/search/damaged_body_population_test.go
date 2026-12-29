package search

import (
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// damageStoredNode empties the stored record of node id in the closed graph at path, so
// that nobody can decode it.
func damageStoredNode(t *testing.T, path, id string) {
	t.Helper()
	raw, err := fixtureowner.OwnResult[*badger.DB](t, badger.ErrDBClosed)(badger.OpenManaged(badger.DefaultOptions(path).WithLogger(nil)))
	require.NoError(t, err)
	version := raw.MaxVersion()
	txn := raw.NewTransactionAt(version, true)
	key := append([]byte{1}, id...)
	_, err = txn.Get(key)
	require.NoError(t, err)
	require.NoError(t, txn.Set(key, nil))
	require.NoError(t, txn.CommitAt(version+1, nil))
	require.NoError(t, raw.Close())
}

func TestSearchBuildKeepsHealthyNodesWhenOneBodyIsUnreadable(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		name := "intact"
		if damaged {
			name = "damaged"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			graph := filepath.Join(dir, "graph")
			base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
			require.NoError(t, err)
			for _, id := range []storage.NodeID{"nornic:a", "nornic:b", "nornic:c"} {
				_, err := base.CreateNode(t.Context(), &storage.Node{
					ID: id, Labels: []string{"Item"}, Properties: map[string]any{"text": "zebrafind"},
				})
				require.NoError(t, err)
			}
			require.NoError(t, base.MarkCleanShutdown(t.Context()))
			require.NoError(t, base.Close())

			if damaged {
				damageStoredNode(t, graph, "nornic:b")
			}

			base, err = fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
			require.NoError(t, err)
			engine := storage.NewNamespacedEngine(base, "nornic")
			svc := compatStoreService(engine, dir)
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			require.NoError(t, svc.BuildIndexes(t.Context()))
			progress := svc.GetBuildProgress()
			require.True(t, progress.Ready)
			response, err := svc.Search(t.Context(), "zebrafind", nil, &SearchOptions{Limit: 10})
			require.NoError(t, err)
			if damaged {
				require.Equal(t, int64(1), progress.UnreadableNodes)
				require.Len(t, response.Results, 2)
				_, found := indexedWords(svc.fulltext(), "b")
				require.False(t, found)
				snapshot, err := storage.OpenReadSnapshot(t.Context(), engine)
				require.NoError(t, err)
				defer snapshot.Close()
				require.Error(t, snapshot.IterateNodes(func(*storage.Node) bool { return true }),
					"normal iteration must report the unreadable record")
				record, exists, err := readPopulationRecord(populationRecordPath([3]string{svc.fulltextIndexPath, svc.vectorIndexPath, svc.hnswIndexPath}), nil)
				require.NoError(t, err)
				require.True(t, exists)
				require.Empty(t, record.SourceStamp, "partial population must not be reused as a certified checkpoint")
			} else {
				require.Zero(t, progress.UnreadableNodes)
				require.Len(t, response.Results, 3)
			}
			for _, id := range []string{"a", "c"} {
				_, found := indexedWords(svc.fulltext(), id)
				require.True(t, found, id)
			}
		})
	}
}
