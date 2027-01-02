package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEdgeEndpointClauseSemantics(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "links"))
		_, err := exec.Execute(t.Context(), "CREATE (x:X)-[a:A]->(y:Y), (u:U)-[b:B]->(v:V) CREATE [a]-[:C]->[b], (x)-[:N]->[b], [a]-[:F]->(x)", nil)
		require.NoError(t, err)
		check := func(query string, expected ...any) {
			t.Run(query, func(t *testing.T) {
				res, err := exec.Execute(t.Context(), query, nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{expected}, res.Rows)
			})
		}
		check("MATCH [a]-[r:C]->[b], [a]-[s:C]->[b] RETURN count(*)", int64(0))
		check("MATCH [a]-->[b], [a]-->[b] RETURN count(*)", int64(0))
		check("MATCH (x)-->[b], (x)-->[b] RETURN count(*)", int64(0))
		check("MATCH [a]-->(x), [a]-->(x) RETURN count(*)", int64(0))
		check("MATCH [a]-[r:C]->[b] MATCH [a]-[s:C]->[b] RETURN r=s", true)
		check("MATCH REPEATABLE ELEMENTS [a]-[r:C]->[b], [a]-[s:C]->[b] RETURN count(*)", int64(1))
		check("MATCH (x:X)-[:A]->(y), (x)-[:A]->(y), [a]-[:C]->[b] RETURN count(*)", int64(0))
		check("OPTIONAL MATCH [a]-[r:C]->[b], [a]-[s:C]->[b] RETURN a,b,r,s", nil, nil, nil, nil)
		check("MATCH (x:X) RETURN COUNT {(x)-->()}, COUNT {(x)-[:N]->()}, COUNT {(x)<--()}, COUNT {(x)-->(m)}, COUNT {(x)--()}, size([(x)-->() | 1])", int64(1), int64(0), int64(0), int64(1), int64(1), int64(1))
		check("MATCH (x:X) RETURN EXISTS {(x)-[:N]->()}", false)
		check("MATCH (x:X) WHERE EXISTS {(x)-[:N]->()} RETURN count(*)", int64(0))
		check("MATCH (x:X) RETURN apoc.node.degree(x), apoc.node.degree(x,'N>'), apoc.node.degree(x,'<F')", int64(1), int64(0), int64(0))
		_, err = exec.Execute(t.Context(), "MATCH [a]-[:C]->[b] CREATE [a]-[:C]->[b]", nil)
		require.NoError(t, err)
		check("MATCH [a]-[r:C]->[b], [a]-[s:C]->[b] RETURN count(*)", int64(2))
		check("MATCH p=[a]-[:C]->[b], q=[b]<-[:C]-[a] RETURN count(*)", int64(2))
	})
}

func TestEdgeEndpointLimitStopsScan(t *testing.T) {
	store := &queryMemoryEdgeScanEngine{NamespacedEngine: storage.NewNamespacedEngine(newTestMemoryEngine(t), "links")}
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(t.Context(), "CREATE (x:X)-[a:A]->(y:Y), (u:U)-[b:B]->(v:V) CREATE [a]-[:C {n:1}]->[b], [a]-[:C {n:2}]->[b], [a]-[:C {n:3}]->[b]", nil)
	require.NoError(t, err)
	store.visited = 0
	res, err := exec.Execute(t.Context(), "MATCH [a]-[:C]->[b] RETURN type(a), type(b) LIMIT 1", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"A", "B"}}, res.Rows)
	require.LessOrEqual(t, store.visited, 1)
	for _, query := range []string{
		"MATCH [a]-[r:C]->[b] WHERE r.n=3 RETURN r.n LIMIT 1",
		"MATCH [a]-[r:C]->[b] RETURN r.n ORDER BY r.n DESC LIMIT 1",
		"MATCH [a]-[r:C]->[b] RETURN count(*) LIMIT 1",
	} {
		res, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(3)}}, res.Rows, query)
	}
}
