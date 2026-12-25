package search

import (
	"context"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestCompressedIndexHoldsWritesOfItsBuild: a vector committed while the
// compressed index is built is not in the codes, so the index must carry it as
// a later change, as it does for a live write. It is found, a node deleted then
// is not, and both hold for the saved index too.
func TestCompressedIndexHoldsWritesOfItsBuild(t *testing.T) {
	const count, dims = 1500, 16
	t.Setenv(EnvSearchResultCacheEnabled, "false")
	t.Setenv("NORNICDB_VECTOR_ANN_QUALITY", "compressed")
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	node := func(id string, axis int) *storage.Node {
		v := make([]float32, dims)
		v[0], v[axis] = 0.1, 1
		return &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"text": id}, NamedEmbeddings: map[string][]float32{"v": v}}
	}
	engine := newInstallHookEngine(t)
	for i := range count {
		engine.commit(t, node(fmt.Sprintf("nornic:doc-%04d", i), 1+i%8))
	}
	dir := t.TempDir()
	open := func(during func(*Service)) *Service {
		svc := ownVectorService(t, engine, dims)
		svc.FixVectorDimensions()
		svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
		svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
		svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
		svc.SetPersistenceEnabled(true)
		svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
			if during != nil && strings.Contains(r.Message, "Vector search pipeline ready") {
				write := during
				during = nil
				write(svc)
			}
			return nil
		})))
		require.NoError(t, svc.BuildIndexes(context.Background()))
		return svc
	}
	query := make([]float32, dims)
	query[0], query[12] = 0.1, 1
	requireAnswer := func(svc *Service) {
		pipeline, err := svc.getOrCreateVectorPipeline(context.Background())
		require.NoError(t, err)
		require.IsType(t, &IVFPQCandidateGen{}, pipeline.candidateGen, "this test must search the compressed index")
		// Every vector passes the threshold, as for db.index.vector.queryNodes: a
		// search that gets fewer hits than it asked for is completed exactly, which
		// would hide what the compressed index lacks.
		opts, everything := DefaultSearchOptions(), -1.0
		opts.Limit, opts.MinSimilarity = 5, &everything
		found, err := svc.VectorSearchCandidates(context.Background(), query, opts)
		require.NoError(t, err)
		require.NotEmpty(t, found)
		require.Len(t, found, 5)
		require.Equal(t, "nornic:late", found[0].ID, "a vector committed while the index was built is not found")
		require.Equal(t, count, pipeline.candidateGen.(*IVFPQCandidateGen).candidatePopulation(t.Context()),
			"one node was added and one deleted while the index was built")
	}
	svc := open(func(svc *Service) {
		engine.store(t, svc, node("nornic:late", 12))
		require.NoError(t, engine.DeleteNode(t.Context(), "nornic:doc-0000"))
		require.NoError(t, svc.RefreshNode(t.Context(), "nornic:doc-0000"))
	})
	requireAnswer(svc)
	svc.BeginShutdownSaving()
	require.NoError(t, svc.Close())
	engine.commit(t, node("nornic:later", 11))
	require.NoError(t, engine.DeleteNode(t.Context(), "nornic:doc-0001"))
	next := open(nil)
	requireAnswer(next)
	require.Positive(t, next.ivfpqOverlay.changes(), "the saved index was not used")

	// Past an eighth of changed vectors the index is trained anew, also when its
	// file, saved with all these changes, fits the vectors.
	for i := 100; i < 400; i++ {
		engine.store(t, next, node(fmt.Sprintf("nornic:doc-%04d", i), 10))
	}
	next.BeginShutdownSaving()
	require.NoError(t, next.Close())
	engine.commit(t, node("nornic:doc-0099", 10)) // so that the files are compared
	trained := open(nil)
	require.NotNil(t, trained.servingIVFPQ())
	require.Zero(t, trained.ivfpqOverlay.changes(), "the index given up was taken from its file again")
	trained.BeginShutdownSaving()
	require.NoError(t, trained.Close())

	// The database is emptied after the save.
	_, _, err := engine.DeleteByPrefix("nornic:")
	require.NoError(t, err)
	engine.lastWrite = time.Now().Add(time.Hour)
	emptied := open(nil)
	require.Zero(t, emptied.EmbeddingCount())
	require.Zero(t, emptied.fulltext().Count())
	require.Nil(t, emptied.servingIVFPQ())
}
