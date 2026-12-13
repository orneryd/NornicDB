package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestPatternPredicateBoundRelationship(t *testing.T) {
	ctx := t.Context()
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "patterns"))
	_, err := exec.Execute(ctx, "CREATE (a:A)-[:R {id:1}]->(b:B), (a)-[:R {id:2}]->(b), (:C)-[:R]->(b), (:B)-[:S]->(a)", nil)
	require.NoError(t, err)

	const match = "MATCH (a:A)-[r:R {id:1}]->(b:B), (c:C) "
	for _, tc := range []struct {
		query string
		want  any
	}{
		{match + "WHERE (c)-[r]->(b) RETURN count(*)", int64(0)},
		{match + "WHERE NOT (c)-[r]->(b) RETURN count(*)", int64(1)},
		{match + "RETURN exists((c)-[r]->(b))", false},
		{match + "RETURN exists((a)-[r]->(b))", true},
		{match + "WHERE (a)-[r {id:2}]->(b) RETURN count(*)", int64(0)},
		{match + "WHERE (b)<-[r]-(a) RETURN count(*)", int64(1)},
		{"MATCH (:A)-[r:R]->(:B) WITH r WHERE ()-[r]->(:B) RETURN count(*)", int64(2)},
		{"MATCH (:A)-[r:R]->(:B) WITH r WHERE ()-[r]->(:C) RETURN count(*)", int64(0)},
		{"MATCH (a:A) OPTIONAL MATCH (a)-[r:Missing]->() WITH a,r WHERE (a)-[r]->() RETURN count(*)", int64(0)},
		{match + "WHERE (:B)-[:S]->(a)-[r {id:2}]->(b) RETURN count(*)", int64(0)},
	} {
		t.Run(tc.query, func(t *testing.T) {
			result, err := exec.Execute(ctx, tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.want}}, result.Rows)
		})
	}
}
