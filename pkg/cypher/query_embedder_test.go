package cypher

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestQueryEmbedderSharedBeforeReadiness(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "ready")
	base := NewStorageExecutor(store)
	scoped := NewStorageExecutor(store)
	scoped.ShareEmbedderFrom(base)
	clones := []*StorageExecutor{scoped, scoped.cloneWithStorage(store, selectedDatabaseStorage), scoped.cloneWithStorage(store)}
	for _, exec := range clones {
		require.Nil(t, exec.GetEmbedder())
		_, err := exec.Execute(context.Background(), "RETURN 1", nil)
		require.NoError(t, err)
	}
	before := base.newStatementExecutionContext(context.Background(), time.Now(), nil)
	require.Nil(t, before.embedders)
	embedder := &stubVectorEmbedder{vec: []float32{1, 0}}
	base.SetEmbedder(embedder)
	nested := scoped.newStatementExecutionContext(before, time.Now(), nil)
	require.Nil(t, scoped.queryEmbeddingState(nested))
	require.Empty(t, nested.embedders.used())
	for _, exec := range clones {
		require.Same(t, embedder, exec.GetEmbedder())
		result, err := exec.Execute(context.Background(), "CALL db.index.vector.embed('alpha')", nil)
		require.NoError(t, err)
		require.Equal(t, []float32{1, 0}, result.Rows[0][0])
	}
	base.SetEmbedder(nil)
	for _, exec := range clones {
		require.Nil(t, exec.GetEmbedder())
	}
}

func TestQueryEmbedderReplacementIsolatesInflightCache(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "replace")
	base := NewStorageExecutor(store)
	scoped := NewStorageExecutor(store)
	scoped.ShareEmbedderFrom(base)
	old := &blockingEmbedder{started: make(chan struct{}, 1), release: make(chan struct{}), result: []float32{1, 0}}
	base.SetEmbedder(old)
	oldResult := make(chan []float32, 1)
	oldError := make(chan error, 1)
	go func() {
		vec, err := scoped.embedVectorQueryText(context.Background(), "alpha")
		oldResult <- vec
		oldError <- err
	}()
	<-old.started
	replacement := &stubVectorEmbedder{vec: []float32{0, 1}}
	base.SetEmbedder(replacement)
	vec, err := scoped.embedVectorQueryText(context.Background(), "alpha")
	require.NoError(t, err)
	require.Equal(t, replacement.vec, vec)
	close(old.release)
	require.Equal(t, []float32{1, 0}, <-oldResult)
	require.NoError(t, <-oldError)
	vec, err = scoped.embedVectorQueryText(context.Background(), "alpha")
	require.NoError(t, err)
	require.Equal(t, replacement.vec, vec, "old request must not populate the replacement's cache")
}

// valueEmbedder can't be a map key.
type valueEmbedder struct{ vector []float32 }

func (e valueEmbedder) Embed(context.Context, string) ([]float32, error) { return e.vector, nil }
func (valueEmbedder) ChunkText(text string, _, _ int) ([]string, error)  { return []string{text}, nil }

// A database has one state. Another provider replaces it, with its cache and
// with every cached result that depends on it.
func TestDatabaseEmbedderStateFollowsTheProvider(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant"))
	exec.SetEmbedder(&stubVectorEmbedder{vec: []float32{0, 0, 1}})
	var number uint64
	exec.QueryEmbedderBinding().SetDatabaseEmbedder(func(database string) (uint64, QueryEmbedder) {
		require.Equal(t, "tenant", database)
		return number, valueEmbedder{map[uint64][]float32{1: {1, 0, 0}, 2: {0, 1, 0}}[number]}
	})
	for _, step := range []struct {
		number uint64
		vector []float32
		states int
	}{
		{0, []float32{0, 0, 1}, 0},
		{1, []float32{1, 0, 0}, 1},
		{2, []float32{0, 1, 0}, 1},
		{1, []float32{1, 0, 0}, 1},
		{0, []float32{0, 0, 1}, 0},
	} {
		number = step.number
		for range 2 {
			result, err := exec.Execute(context.Background(), "CALL db.index.vector.embed('alpha') YIELD embedding RETURN embedding", nil)
			require.NoError(t, err)
			require.Equal(t, step.vector, result.Rows[0][0], "provider %d", step.number)
			vector, err := exec.embedVectorQueryText(context.Background(), "alpha")
			require.NoError(t, err)
			require.Equal(t, step.vector, vector, "provider %d", step.number)
		}
		require.Len(t, exec.queryEmbedder.own, step.states, "provider %d", step.number)
	}

	number = 1
	require.NotNil(t, exec.queryEmbedder.LoadForDatabase("tenant"))
	exec.queryEmbedder.ForgetDatabases(func(database string) bool { return database == "other" })
	require.Len(t, exec.queryEmbedder.own, 1)
	exec.queryEmbedder.ForgetDatabases(func(database string) bool { return database == "tenant" })
	require.Empty(t, exec.queryEmbedder.own)
}

func TestQueryEmbedderConcurrentPublication(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "concurrent")
	base := NewStorageExecutor(store)
	scoped := NewStorageExecutor(store)
	scoped.ShareEmbedderFrom(base)
	first := &stubVectorEmbedder{vec: []float32{1, 0}}
	second := &stubVectorEmbedder{vec: []float32{0, 1}}
	var workers sync.WaitGroup
	for range 4 {
		workers.Go(func() {
			for range 100 {
				if emb := scoped.GetEmbedder(); emb != nil {
					_, _ = emb.Embed(context.Background(), "alpha")
				}
				_, _ = scoped.embedVectorQueryText(context.Background(), "alpha")
			}
		})
	}
	for range 50 {
		base.SetEmbedder(first)
		base.SetEmbedder(second)
	}
	workers.Wait()
	require.Same(t, second, scoped.GetEmbedder())
}
