package nornicdb

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestClearDatabaseEmbeddingsPreservesOtherNamespaces(t *testing.T) {
	config := plaintextTestConfig()
	config.Memory.DecayEnabled = false
	config.Memory.AutoLinksEnabled = false
	config.Database.AsyncWritesEnabled = false
	db, err := Open(t.TempDir(), config)
	require.NoError(t, err)
	defer db.Close()
	first := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "scope_first")
	second := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), "scope_second")
	for _, engine := range []storage.Engine{first, second} {
		_, err = engine.CreateNode(t.Context(), &storage.Node{ID: "shared", Labels: []string{"Doc"}, Properties: map[string]any{"content": "same body"}, ChunkEmbeddings: [][]float32{{1, 2, 3}}, NamedEmbeddings: map[string][]float32{"user": {4, 5, 6}}, EmbedMeta: map[string]any{"chunk_count": 1, "has_embedding": true, "embedding_model": "old", "__nornic_embedding_source": "source", "unrelated": "keep"}})
		require.NoError(t, err)
	}
	count, err := db.ClearDatabaseEmbeddings("scope_first", first)
	require.NoError(t, err)
	require.Equal(t, 1, count)
	one, err := first.GetNode(t.Context(), "shared")
	require.NoError(t, err)
	two, err := second.GetNode(t.Context(), "shared")
	require.NoError(t, err)
	require.Empty(t, one.ChunkEmbeddings)
	require.NotContains(t, one.EmbedMeta, "chunk_count")
	require.NotContains(t, one.EmbedMeta, "has_embedding")
	require.NotContains(t, one.EmbedMeta, "embedding_model")
	require.Equal(t, "source", one.EmbedMeta["__nornic_embedding_source"])
	require.Equal(t, "keep", one.EmbedMeta["unrelated"])
	require.Equal(t, [][]float32{{1, 2, 3}}, two.ChunkEmbeddings)
	require.Equal(t, "old", two.EmbedMeta["embedding_model"])
	require.Equal(t, []float32{4, 5, 6}, one.NamedEmbeddings["user"])
	_, err = db.ClearDatabaseEmbeddings("scope_second", first)
	require.Error(t, err)
	two, err = second.GetNode(t.Context(), "shared")
	require.NoError(t, err)
	require.NotEmpty(t, two.ChunkEmbeddings)
}
