package search

import (
	"os"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestSearchCheckpointRestartsWithEmptyOrDisabledBM25(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "0")
	for _, test := range []struct {
		name    string
		bm25    bool
		corrupt bool
	}{
		{name: "empty BM25", bm25: true},
		{name: "disabled BM25"},
		{name: "damaged BM25", bm25: true, corrupt: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			graph := filepath.Join(dir, "graph")
			open := func() *countingStoreEngine {
				base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
				require.NoError(t, err)
				return &countingStoreEngine{BadgerEngine: base}
			}
			newService := func(engine storage.Engine) *Service {
				svc := compatStoreService(engine, dir)
				svc.SetFulltextProperties([]string{"content"})
				svc.SetIndexFlags(test.bm25, true)
				t.Cleanup(func() { require.NoError(t, svc.Close()) })
				return svc
			}

			initial := open()
			_, err := initial.CreateNode(t.Context(), storage.CopyNode(compatStoreNodes[0]))
			require.NoError(t, err)
			writer := newService(initial)
			require.NoError(t, writer.BuildIndexes(t.Context()))
			require.Zero(t, writer.fulltext().Count())
			require.Equal(t, 1, writer.EmbeddingCount())
			require.NoError(t, writer.Close())
			require.NoError(t, initial.Close())

			if test.corrupt {
				require.NoError(t, os.WriteFile(filepath.Join(dir, "search", "bm25"), []byte("damaged"), 0o600))
			}
			for restart := range 2 {
				engine := open()
				svc := newService(engine)
				require.NoError(t, svc.BuildIndexes(t.Context()))
				wantIterations := int32(0)
				if test.corrupt && restart == 0 {
					wantIterations = 1
				}
				require.Equal(t, wantIterations, engine.iterations.Load())
				require.Zero(t, svc.fulltext().Count())
				require.Equal(t, 1, svc.EmbeddingCount())
				resp, err := svc.Search(t.Context(), "", []float32{1, 0, 0}, &SearchOptions{Limit: 1})
				require.NoError(t, err)
				require.Len(t, resp.Results, 1)
				require.Equal(t, "nornic:a", resp.Results[0].ID)
				require.NoError(t, svc.Close())
				require.NoError(t, engine.Close())
			}
		})
	}
}

func TestSearchCheckpointRestartsWithNoTextOrVectors(t *testing.T) {
	t.Run("node only", func(t *testing.T) { checkEmptySearchCheckpoint(t, false) })
	t.Run("ordinary relationship", func(t *testing.T) { checkEmptySearchCheckpoint(t, true) })
}

func checkEmptySearchCheckpoint(t *testing.T, relationship bool) {
	t.Helper()
	dir := t.TempDir()
	graph := filepath.Join(dir, "graph")
	open := func() (*countingStoreEngine, *Service) {
		base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(graph))
		require.NoError(t, err)
		engine := &countingStoreEngine{BadgerEngine: base}
		svc := NewService(engine, 3, nil) // The first actual embedding may choose another width.
		svc.SetFulltextIndexPath(filepath.Join(dir, "search", "bm25"))
		svc.SetVectorIndexPath(filepath.Join(dir, "search", "vectors"))
		svc.SetPersistenceEnabled(true)
		svc.SetFulltextProperties([]string{"content"})
		t.Cleanup(func() { require.NoError(t, svc.Close()) })
		return engine, svc
	}

	engine, svc := open()
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "nornic:a", Labels: []string{"Doc"}})
	require.NoError(t, err)
	if relationship {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{
			ID: "nornic:loop", Type: "RELATED", StartNode: "nornic:a", EndNode: "nornic:a",
			Properties: map[string]any{"note": "This relationship has no vectors"},
		}))
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NoError(t, svc.Close())
	require.NoError(t, engine.Close())

	for range 2 {
		engine, svc = open()
		require.NoError(t, svc.BuildIndexes(t.Context()))
		require.Zero(t, engine.iterations.Load(), "a complete empty projection needs no source walk")
		require.Zero(t, svc.fulltext().Count())
		require.Zero(t, svc.EmbeddingCount())
		require.NoError(t, svc.Close())
		require.NoError(t, engine.Close())
	}

	engine, svc = open()
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Zero(t, engine.iterations.Load())
	node := &storage.Node{ID: "nornic:b", Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{{1, 0}}}
	_, err = engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, svc.RefreshNode(t.Context(), node.ID))
	require.Equal(t, 2, svc.VectorIndexDimensions())
	require.Equal(t, 1, svc.EmbeddingCount())
}
