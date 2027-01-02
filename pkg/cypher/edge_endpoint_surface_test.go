package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEdgeEndpointQuerySurface(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "links"))
		run := func(query string, expected ...any) *ExecuteResult {
			t.Helper()
			result, err := exec.Execute(t.Context(), query, nil)
			require.NoError(t, err, query)
			if expected != nil {
				require.Equal(t, [][]any{expected}, result.Rows, query)
			}
			return result
		}
		run("CREATE (x:X {n:1})-[a:A {n:2}]->(y:Y {n:3}), (x)-[b:B {n:4}]->(y), (x)-[c:D {n:6}]->(y) CREATE [a]-[:C {n:5}]->[b], (x)-[:E]->[a], [b]-[:F]->(y)")
		const seed = "MATCH ()-[a:A]->(), ()-[b:B]->(), ()-[c:D]->() "
		const step = "MATCH [a]-[r:C]->[b] "
		run(seed+"WHERE [a]-[:C]->[b] AND NOT [b]-[:C]->[a] RETURN a.n", int64(2))
		run(step+"WHERE [a]-[r:C]->[b] RETURN type(a),type(b),type(r)", "A", "B", "C")
		run(seed+"RETURN exists([a]-->[b]), EXISTS { [b]-->[a] }, COUNT { [a]-->[t] }", true, false, int64(1))
		run(seed+"RETURN [a.n,b.n], [[a]-->[t] | t.n], [p=[a]-[r:C]->[b] WHERE r.n=5 | length(p)]", []any{int64(2), int64(4)}, []any{int64(4)}, []any{int64(1)})
		run(step+"RETURN COLLECT { MATCH [a]-[s:C]->[b] RETURN s.n }", []any{int64(5)})
		run("MATCH (x:X)-[:E]->[a] WHERE [a]<-[:E]-(x) RETURN x.n", int64(1))
		run("MATCH p=SHORTEST 1 [a]-->[b] RETURN length(p),a.n,b.n", int64(1), int64(2), int64(4))
		run("MATCH p=ANY SHORTEST [a]<--[b] WHERE a.n=4 RETURN length(p),a.n,b.n", int64(1), int64(4), int64(2))
		run("MATCH p=ALL SHORTEST (x:X)-[:E]->[a] RETURN length(p),x.n,a.n", int64(1), int64(1), int64(2))
		run("MATCH p=SHORTEST 1 [a]-[:C]->[b]-[:F]->(y) RETURN length(p),a.n,b.n,y.n", int64(2), int64(2), int64(4), int64(3))
		run(seed+"MATCH p=shortestPath([a]-[:C*1..3]->[b]) RETURN length(p)", int64(1))
		run(seed+"MATCH p=SHORTEST 1 [a]--[b] RETURN length(p)", int64(1))
		run(seed+"RETURN length(shortestPath([a]-[:C*1..3]->[b])),size(allShortestPaths([a]-[:C*1..3]->[b]))", int64(1), int64(1))
		run(seed+"SET a.dist=length(shortestPath([a] - [:C*1..3] -> [b])) RETURN a.dist", int64(1))
		run(seed+"WHERE [a] - [:C] -> [b] RETURN a.n", int64(2))
		const projection = "[[a] - [:C] -> [t] | t.n]"
		result := run(seed+"RETURN "+projection, []any{int64(4)})
		require.Equal(t, []string{projection}, result.Columns)
		run(seed+"RETURN [[a] - [:C] -> (t) | t.n]", []any{})
		run(seed+"RETURN exists([a] - [:C] -> [b]), COUNT { [a] - [:C] -> [b] }", true, int64(1))
		run("MATCH (x:X)-[:E]->[a] RETURN length(shortestPath((x)-[:E*1..3]->[a]))", int64(1))
		run("MATCH p=SHORTEST 1 (x:X)-[:E]->[a]-[:C]->[b]-[:F]->(y:Y) WHERE a.n=2 RETURN length(p),a.n,b.n", int64(3), int64(2), int64(4))
		run("OPTIONAL MATCH p=SHORTEST 1 [a]-[:MISSING]->[b] RETURN a,b,p", nil, nil, nil)
		run("RETURN [1,2,3][0] - [2,3][1], 1 - - 1", int64(-2), int64(2))
		for _, query := range []string{seed + "RETURN [a]-[:C]->[b]", seed + "WHERE [a]-[r:C]->[b] RETURN a.n"} {
			_, err := exec.Execute(t.Context(), query, nil)
			require.Error(t, err, query)
		}
		run(seed+"SET a.flag=CASE WHEN [a]-[:C]->[b] THEN true ELSE false END RETURN a.flag", true)
		run(step+"SET b.total = COUNT { [a]-[:C]->[b] } REMOVE a.flag RETURN b.total,a.flag", int64(1), nil)
		run(seed+"CALL (a,b) { CREATE [a]-[r:NEW]->[b] RETURN r } RETURN type(r)", "NEW")
		run(seed+"MERGE [a]-[r:NEW]->[b] ON MATCH SET r.n=8 RETURN r.n", int64(8))
		run(seed + "FOREACH (i IN [1,2] | CREATE [a]-[:OTHER {v:i}]->[b])")
		run("MATCH [a]-[r:OTHER]->[b] RETURN count(r)", int64(2))
		run(seed+"UNWIND [1,2] AS i MERGE [a]-[r:OTHER {v:i}]->[b] RETURN count(r)", int64(2))
		run(step + "WHERE [b]-[:C]->[a] DELETE r")
		run(step+"RETURN count(*)", int64(1))
		run(step + "WHERE [a]-[:C]->[b] DELETE r")
		run(step+"RETURN count(*)", int64(0))
		run("MATCH [a]-[r:OTHER]->[b] RETURN count(r)", int64(2))
	})
}

func TestEdgeEndpointQuantifiedPaths(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "steps"))
		_, err := exec.Execute(t.Context(), "CREATE (x)-[a:A {n:2}]->(y), (x)-[b:B {n:4}]->(y), (x)-[c:D {n:6}]->(y) CREATE [a]-[:STEP]->[b]-[:STEP]->[c]", nil)
		require.NoError(t, err)
		for _, query := range []string{
			"MATCH p=[s] ([a]-[:STEP]->[b]){2} [f] RETURN s.n,f.n,length(p)",
			"MATCH p=([a]-[:STEP]->[b]){2} RETURN a[0].n,b[1].n,length(p)",
			"MATCH p=SHORTEST 1 [s] ([a]-[:STEP]->[b]){2} [f] RETURN s.n,f.n,length(p)",
			"MATCH p=SHORTEST 1 ([a]-[:STEP]->[b]){2} RETURN a[0].n,b[1].n,length(p)",
			"MATCH p=([s]-[:STEP]->[m]-[:STEP]->[f]) RETURN s.n,f.n,length(p)",
		} {
			result, err := exec.Execute(t.Context(), query, nil)
			require.NoError(t, err, query)
			require.Equal(t, [][]any{{int64(2), int64(6), int64(2)}}, result.Rows, query)
		}
	})
}

func TestEdgeEndpointReadClassification(t *testing.T) {
	const seed = "CREATE (x)-[a:A]->(y), (x)-[b:B]->(y) "
	for _, tc := range []struct {
		clause string
		read   bool
	}{
		{"CREATE [a]-[:T]->[b]", false},
		{"SET a.x = [b.n]", false},
		{"SET a.x = CASE WHEN [a]-->[b] THEN 1 ELSE 0 END", true},
		{"SET a.x = CASE WHEN [a] - [:T] -> [b] THEN 1 ELSE 0 END", true},
		{"SET a.x = size([[a]-->[t] | t.n])", true},
		{"SET a.x = length(shortestPath([a]-[:T*1..3]->[b]))", true},
	} {
		access := QueryPermissionRequirements(t.Context(), seed+tc.clause, RawSource)
		require.Equal(t, tc.read, access.Read, tc.clause)
		require.True(t, access.Write, tc.clause)
	}
}
