package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointShortestSearch(t *testing.T) {
	const size = 32
	store := &queryMemoryEdgeScanEngine{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t), "db")}
	exec := NewStorageExecutor(store)
	ctx := t.Context()
	for i := 0; i < size; i++ {
		_, err := exec.Execute(ctx, fmt.Sprintf("CREATE (x:X)-[a:A {n:%d}]->(y:Y), (x)-[b:B {n:%d}]->(y) CREATE [a]-[:C]->[b]", i, i), nil)
		require.NoError(t, err)
	}
	for _, q := range []struct {
		query string
		want  int64
		scans int
	}{
		{"MATCH p=shortestPath([a]-[:C*1..2]->[b]) RETURN count(*)", size, size},
		{"MATCH ()-[b:B {n:7}]->() MATCH p=shortestPath([a]-[:C*1..2]->[b]) RETURN a.n", 7, 0},
		{"MATCH p=allShortestPaths([a]-[:C*1..2]->[b]) WHERE a.n=5 AND length(p)=1 RETURN b.n", 5, size},
	} {
		t.Run(q.query, func(t *testing.T) {
			store.visited = 0
			res, err := exec.Execute(ctx, q.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{q.want}}, res.Rows)
			t.Logf("streamed %d relationships", store.visited)
			require.LessOrEqual(t, store.visited, q.scans)
		})
	}
}
