package search

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type countingCheckpointNamespace struct {
	*storage.NamespacedEngine
	scanCount int
}

func (s *countingCheckpointNamespace) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	view, err := s.NamespacedEngine.OpenReadSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &hookedReadSnapshot{ReadSnapshotView: view, beforeNodes: func() error {
		s.scanCount++
		return nil
	}}, nil
}

func ordinaryCheckpointFixture(t *testing.T, async bool) (*Service, *storage.NamespacedEngine, *storage.BadgerEngine, string) {
	t.Helper()
	t.Setenv("NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC", "900")
	dir := t.TempDir()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(
		storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: filepath.Join(dir, "graph"), WriteBehind: async, WriteBehindInterval: time.Hour}))
	require.NoError(t, err)
	store := storage.NewNamespacedEngine(base, "docs")
	svc := ordinaryCheckpointService(t, store, dir)

	_, err = store.CreateNode(t.Context(), &storage.Node{
		ID: "first", Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha"},
		ChunkEmbeddings: [][]float32{{1, 0, 0}},
	})
	require.NoError(t, err)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NotNil(t, svc.population.live)
	record, err := svc.savedPopulationSource()
	require.NoError(t, err)
	require.NotEmpty(t, record.SourceStamp)
	return svc, store, base, dir
}

func ordinaryCheckpointService(t *testing.T, engine storage.Engine, dir string) *Service {
	t.Helper()
	svc := compatStoreService(engine, dir)
	svc.SetFulltextProperties([]string{"text"})
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	return svc
}

func requireOrdinaryCheckpoint(t *testing.T, svc *Service, store *storage.NamespacedEngine, want bool) {
	t.Helper()
	record, err := svc.savedPopulationSource()
	require.NoError(t, err)
	stamp, err := storage.ReadNodeIndexSourceStamp(t.Context(), store, true)
	require.NoError(t, err)
	require.Equal(t, want, record.admits(stamp))
}

func ordinaryCheckpointNode(id, text string) *storage.Node {
	return &storage.Node{
		ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": text},
		ChunkEmbeddings: [][]float32{{0, 1, 0}},
	}
}

func TestOrdinarySearchCheckpointFollowsNativePublications(t *testing.T) {
	svc, store, base, dir := ordinaryCheckpointFixture(t, false)
	neighbor := storage.NewNamespacedEngine(base, "neighbor")
	_, err := neighbor.CreateNode(t.Context(), ordinaryCheckpointNode("foreign", "hidden"))
	require.NoError(t, err)
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "unindexed", Properties: map[string]any{"text": "...", "counter": int64(1)}})
	require.NoError(t, err)
	pending := RefreshRetry{Node: svc.ReserveNodeMutation("first")}
	t.Cleanup(pending.Discard)
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, false)
	pending.Discard()
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, true)

	node := ordinaryCheckpointNode("new", "pineapple")
	_, err = store.CreateNode(t.Context(), node)
	require.NoError(t, err)
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, false)
	t.Setenv("NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC", "1")
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	stamp, err := storage.ReadNodeIndexSourceStamp(t.Context(), store, true)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		record, err := svc.savedPopulationSource()
		return err == nil && record.admits(stamp)
	}, 20*time.Second, 20*time.Millisecond, "the normal debounced save must certify the settled refresh")
	require.NoError(t, svc.Close()) // Exercise the ordinary checkpoint, without a final save.

	counted := &countingCheckpointNamespace{NamespacedEngine: store}
	reopened := ordinaryCheckpointService(t, counted, dir)
	require.NoError(t, reopened.BuildIndexes(t.Context()))
	require.Zero(t, counted.scanCount)
	for _, query := range []struct {
		text   string
		vector []float32
	}{{text: "pineapple"}, {vector: []float32{0, 1, 0}}} {
		resp, err := reopened.Search(t.Context(), query.text, query.vector, &SearchOptions{Limit: 1, Types: []string{"Doc"}})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		require.Equal(t, "new", resp.Results[0].ID)
	}
}

func TestOrdinarySearchCheckpointRejectsIndexOnlyAndConcurrentWrites(t *testing.T) {
	svc, store, _, _ := ordinaryCheckpointFixture(t, false)
	ghost := ordinaryCheckpointNode("ghost", "absent from storage")
	require.NoError(t, svc.IndexNode(ghost))
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, false)
	require.NoError(t, svc.RemoveNode(ghost.ID))
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, true)

	seed := ordinaryCheckpointNode("second", "peach")
	_, err := store.CreateNode(t.Context(), seed)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), seed.ID))
	var crossed bool
	savedFileHook = func(step string) {
		if crossed || step != "saved bm25" {
			return
		}
		crossed = true
		late := ordinaryCheckpointNode("late", "mixed cut")
		_, err := store.CreateNode(t.Context(), late)
		require.NoError(t, err)
		require.NoError(t, svc.RefreshNode(t.Context(), late.ID))
	}
	t.Cleanup(func() { savedFileHook = nil })
	svc.PersistIndexesToDisk()
	savedFileHook = nil
	require.True(t, crossed)
	requireOrdinaryCheckpoint(t, svc, store, false)
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, true)
}

func TestOrdinarySearchCheckpointWaitsForBufferedPublication(t *testing.T) {
	svc, store, base, _ := ordinaryCheckpointFixture(t, true)
	tx, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("docs"))
	require.NoError(t, tx.SetImplicit(true))
	_, err = tx.CreateNode(t.Context(), ordinaryCheckpointNode("docs:buffered", "watermelon"))
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	require.NoError(t, svc.RefreshNode(t.Context(), "buffered"))

	_, err = storage.ReadNodeIndexSourceStamp(t.Context(), store, true)
	require.ErrorIs(t, err, storage.ErrReadSnapshotUnsupported)
	svc.PersistIndexesToDisk()
	record, err := svc.savedPopulationSource()
	require.NoError(t, err)
	require.Empty(t, record.SourceStamp)

	require.NoError(t, base.FlushWriteBehind(t.Context()))
	svc.PersistIndexesToDisk()
	requireOrdinaryCheckpoint(t, svc, store, true)
}
