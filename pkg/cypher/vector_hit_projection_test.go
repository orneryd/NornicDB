package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestVectorHitProjectionPreservesIndexedScore(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(ctx, "CREATE VECTOR INDEX item_emb FOR (n:Item) ON (n.emb) OPTIONS {indexConfig: {`vector.dimensions`:3,`vector.similarity_function`:'cosine'}}", nil)
	require.NoError(t, err)
	for key, emb := range map[string][]float64{"best": {1, 0, 0}, "other": {0, 0, 1}} {
		_, err := store.CreateNode(ctx, &storage.Node{
			ID: storage.NodeID(key), Labels: []string{"Item"},
			Properties:      map[string]any{"key": key, "body": "text", "emb": emb},
			ChunkEmbeddings: [][]float32{{1, 2, 3}},
		})
		require.NoError(t, err)
	}
	service := search.NewService(store, 3, nil)
	defer service.Close()
	exec.SetSearchService(service)
	require.NoError(t, service.BuildIndexes(ctx))
	require.True(t, service.IsReady())
	_, err = store.GetNode(ctx, "best")
	require.NoError(t, err)

	const score = "vector.similarity.cosine(n.emb,[1.0,0.0,0.0]) AS score ORDER BY score DESC LIMIT 1"
	for _, transaction := range []string{"auto", "explicit"} {
		t.Run(transaction, func(t *testing.T) {
			if transaction == "explicit" {
				_, err := exec.Execute(ctx, "BEGIN", nil)
				require.NoError(t, err)
				defer func() {
					_, err := exec.Execute(ctx, "ROLLBACK", nil)
					require.NoError(t, err)
				}()
			}
			filtered, err := exec.Execute(ctx, "MATCH (n:Item {key:'best'}) RETURN n.has_embedding", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{true}}, filtered.Rows)
			for _, tc := range []struct {
				expression string
				want       any
			}{
				{"n.key", "best"},
				{"n.has_embedding", true},
				{"size(n.emb)", int64(3)},
				{"{node:n}.node.key", "best"},
				{"head([n]).body", "text"},
				{"coalesce(n, null).body", "text"},
				{"size(keys({node:n}.node))", int64(3)},
			} {
				t.Run(tc.expression, func(t *testing.T) {
					result, err := exec.Execute(ctx, "MATCH (n:Item) RETURN "+tc.expression+" AS v, "+score, nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{tc.want, float64(1)}}, result.Rows)
				})
			}
		})
	}
}
