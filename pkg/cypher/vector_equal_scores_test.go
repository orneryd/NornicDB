package cypher

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Relationships with equal scores come in the order of their IDs, and a limit keeps the
// lowest: in the procedure within a transaction and without a search service, and in the
// ranking behind ORDER BY in both directions. These read the store themselves.
func TestRelationshipsWithEqualScoresComeInTheOrderOfTheirIDs(t *testing.T) {
	ctx := context.Background()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(ctx, "CREATE VECTOR INDEX equal_idx FOR ()-[e:EQUAL]-() ON (e.emb) OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}", nil)
	require.NoError(t, err)
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := store.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"End"}})
		require.NoError(t, err)
	}
	var ids []string
	for i := range 40 {
		id := fmt.Sprintf("r%02d", (i*17+5)%40)
		ids = append(ids, id)
		require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(id), StartNode: "a", EndNode: "b", Type: "EQUAL", Properties: map[string]any{"name": id, "emb": []float32{1, 2, 3}}}))
	}
	slices.Sort(ids)
	names := func(limit int) (got []string) {
		result, err := exec.Execute(ctx, fmt.Sprintf("CALL db.index.vector.queryRelationships('equal_idx', %d, [1.0, 1.0, 0.0]) YIELD relationship RETURN relationship.name", limit), nil)
		require.NoError(t, err)
		for _, row := range result.Rows {
			got = append(got, row[0].(string))
		}
		return got
	}
	for _, limit := range []int{1, 7, 40} {
		for range 5 {
			require.Equal(t, ids[:limit], names(limit), "without a transaction")
		}
		_, err := exec.Execute(ctx, "BEGIN", nil)
		require.NoError(t, err)
		require.Equal(t, ids[:limit], names(limit), "in a transaction")
		_, err = exec.Execute(ctx, "ROLLBACK", nil)
		require.NoError(t, err)
		for _, descending := range []bool{true, false} {
			scored, ok, err := exec.fetchCosineRelationshipScores(ctx, "equal_idx", limit, "[1.0, 1.0, 0.0]", descending)
			require.NoError(t, err)
			require.True(t, ok)
			var got []string
			for _, hit := range scored {
				got = append(got, string(hit.edge.ID))
			}
			require.Equal(t, ids[:limit], got, "descending %v", descending)
		}
	}
}

func TestVectorScoreBetter(t *testing.T) {
	require.True(t, vectorScoreBetter(2, "b", 1, "a", true))
	require.False(t, vectorScoreBetter(2, "b", 1, "a", false))
	require.True(t, vectorScoreBetter(1, "b", 2, "a", false))
	for _, descending := range []bool{true, false} {
		require.True(t, vectorScoreBetter(1, "a", 1, "b", descending))
		require.False(t, vectorScoreBetter(1, "b", 1, "a", descending))
		require.False(t, vectorScoreBetter(1, "a", 1, "a", descending))
	}
}
