package cypher

import (
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestExplicitEdgeEndpoints(t *testing.T) {
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			previous := config.GetParserType()
			config.SetParserType(parser)
			t.Cleanup(func() { config.SetParserType(previous) })
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newHistoricalQueryStore(t), "links"))
			run := func(query string, expected ...any) *ExecuteResult {
				t.Helper()
				result, err := exec.Execute(t.Context(), query, nil)
				require.NoError(t, err, query)
				if expected != nil {
					require.Equal(t, [][]any{expected}, result.Rows, query)
				}
				return result
			}
			invalid := func(query string) {
				t.Helper()
				_, err := exec.Execute(t.Context(), query, nil)
				require.Error(t, err, query)
			}
			run("CREATE (a:Item {id:1})-[:START {at:1}]->(b:State), (c:Item {id:2})-[:FINISH {at:2}]->(d:State)")
			const seed = "MATCH ()-[s:START]->() MATCH ()-[f:FINISH]->() "
			const step = "MATCH [s]-[p:NEXT]->[f] "
			created := run(seed+"CREATE [s]-[p:NEXT {n:3}]->[f] RETURN p.n", int64(3))
			require.EqualValues(t, 1, created.Stats.RelationshipsCreated)
			require.Zero(t, created.Stats.NodesCreated)
			run(step+"RETURN s.at,p.n,f.at", int64(1), int64(3), int64(2))
			run("MATCH [f]<-[p:NEXT]-[s] RETURN p.n", int64(3))
			run(step+"WHERE f.at=2 RETURN type(s),type(f)", "START", "FINISH")
			run("MATCH ()-[s:START]->() OPTIONAL MATCH [s]-[:MISSING]->[f] RETURN s.at,f.at", int64(1), nil)
			run("MATCH ()-[s:START]->() OPTIONAL MATCH p=[s]-[:MISSING]->[f] RETURN p,s.at,f", nil, int64(1), nil)
			run("MATCH ()-[s:START]->() OPTIONAL MATCH p=[s]-[:NEXT]->[f] WHERE f.at=0 RETURN p,s.at,f", nil, int64(1), nil)
			run("MATCH ()-[s:START]->() MATCH [s]-[p:NEXT]->[f] RETURN p.n", int64(3))
			merged := run(seed+"MERGE [s]-[p:NEXT]->[f] ON MATCH SET p.n=4 RETURN p.n", int64(4))
			require.Zero(t, merged.Stats.RelationshipsCreated)
			at := time.Now().UTC()
			run(step+"SET s.v=23, p.n=5 RETURN s.v,p.n", int64(23), int64(5))
			run("MATCH ()-[s:START]->() RETURN s.v", int64(23))
			historical, err := exec.Execute(t.Context(), "CALL db.temporal.asOf($at,$query) YIELD row RETURN row.n", map[string]any{"at": at, "query": step + "RETURN p.n AS n"})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(4)}}, historical.Rows)
			run(step+"REMOVE p.n RETURN p.n", nil)
			run("MATCH ()-[s:START]->() CREATE (x:Evidence {v:42})-[p:OBSERVED]->[s]")
			run("MATCH (x:Evidence)-[:OBSERVED]->[s]-[:NEXT]->[f] RETURN x.v,s.at,f.at", int64(42), int64(1), int64(2))
			run("MATCH [s]<-[:OBSERVED]-(x:Evidence) RETURN x.v", int64(42))
			run(step+"CREATE [p]-[l:PROVEN]->(a:Rule) RETURN type(l)", "PROVEN")
			run(step+"MATCH [p]-[l:PROVEN]->(a:Rule) RETURN s.at,type(l)", int64(1), "PROVEN")
			run("MATCH path=[s]-[:NEXT]->[f] RETURN length(path),size(relationships(path)),nodes(path)[0].at", int64(1), int64(1), int64(1))
			run("MATCH path=allShortestPaths([f]<-[:NEXT*]-[s]) RETURN length(path),s.at,f.at", int64(1), int64(1), int64(2))
			run(seed+"MERGE [s]-[p:NEXT]-[f] RETURN type(p)", "NEXT")
			run("MATCH path=[s]-[:NEXT]->[f] RETURN type(nodes(path)[0])", "START")
			run(seed+"MATCH path=shortestPath([s]-[:NEXT*1..3]->[f]) RETURN length(path),s.at,f.at", int64(1), int64(1), int64(2))
			run("MATCH [s]-[p:NEXT*1..2]->[f] RETURN size(p),s.at,f.at", int64(1), int64(1), int64(2))
			run("MATCH ()-[s:START]->() WHERE EXISTS { MATCH [s]-[:NEXT]->[f] } RETURN s.at", int64(1))
			require.Empty(t, run("MATCH ()-[r:NEXT]->() RETURN r").Rows)
			run("MATCH ()-[r:NEXT]->() RETURN count(r)", int64(0))
			run("MATCH [s]-[r:NEXT]->[f] RETURN count(r)", int64(1))
			run("MATCH (x:Evidence)-[r:OBSERVED]->[f] RETURN count(r)", int64(1))
			run("MATCH ()-[r:OBSERVED]->() RETURN count(r)", int64(0))
			require.Empty(t, run("MATCH (s)-[r:OBSERVED]->(f) RETURN r").Rows)
			run("MATCH (edge:Evidence) RETURN edge.v,'[r]'", int64(42), "[r]")
			invalid("MATCH path=[s]-[:NEXT]->[f] MATCH p=(a)-[r:START]->(b) RETURN type(nodes(p)[0])")
			invalid("MATCH (s:Item) CREATE [s]-[:NOPE]->(a)")
			invalid("MATCH ()-[s:START]->() CREATE (s)-[:NOPE]->(a)")
			invalid("CREATE [missing]-[:NEXT]->(n)")
			invalid("MATCH ()-[s:START]->() CREATE [s]")
			invalid("MATCH [s:Bad]-[:NEXT]->[f] RETURN s")
			invalid("MATCH [s]-[:NEXT]->[] RETURN s")
			invalid("MATCH EDGE(s)-[:NEXT]->EDGE(f) RETURN s")
			invalid("MATCH ()-[r:START]->() DELETE r")
			run(step+"RETURN type(f)", "FINISH")
			deleted := run(step + "DETACH DELETE s")
			require.EqualValues(t, 4, deleted.Stats.RelationshipsDeleted)
			require.Empty(t, run(step+"RETURN p").Rows)
			run("MATCH ()-[r:FINISH]->() RETURN r.at", int64(2))
		})
	}
}

func TestEdgeEndpointChain(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "chain"))
	run := func(q string) *ExecuteResult {
		t.Helper()
		r, err := exec.Execute(t.Context(), q, nil)
		require.NoError(t, err, q)
		return r
	}
	run("CREATE (a:Task)-[s:START {at:1}]->(b:State), (a)-[m:PAUSE {at:2}]->(b), (a)-[f:FINISH {at:3}]->(b) CREATE [s]-[:PRECEDES]->[m]-[:PRECEDES]->[f]")
	const chain = "MATCH ()-[s:START]->() MATCH [s]-[links:PRECEDES*1..2]->[event] "
	require.Equal(t, [][]any{{int64(2), int64(1)}, {int64(3), int64(2)}}, run(chain+"RETURN event.at,size(links) ORDER BY event.at").Rows)
	require.Equal(t, [][]any{{int64(3)}}, run(chain+"WHERE event.at > 2 RETURN event.at").Rows)
	require.Equal(t, [][]any{{int64(2), int64(3)}}, run("MATCH ()-[s:START]->() MATCH ()-[f:FINISH]->() MATCH path=shortestPath([s]-[:PRECEDES*1..4]->[f]) RETURN length(path),f.at").Rows)
	require.EqualValues(t, 2, run("MATCH [s]-[p:PRECEDES]->[f] DELETE p").Stats.RelationshipsDeleted)
	require.Empty(t, run(chain+"RETURN event.at").Rows)
}

func TestEdgeEndpointDeletePath(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "paths"))
	run := func(q string) *ExecuteResult {
		t.Helper()
		r, err := exec.Execute(t.Context(), q, nil)
		require.NoError(t, err, q)
		return r
	}
	run("CREATE ()-[one:A]->(), ()-[two:B]->() CREATE [one]-[:NEXT]->[two]")
	path := run("MATCH path=[a]-[:NEXT]->[b] RETURN path")
	require.Len(t, path.Rows, 1)
	carrier := path.Rows[0][0].(map[string]any)
	rel := carrier["relationships"].([]any)[0].(map[string]any)
	require.Contains(t, rel, "startRelationship")
	require.Contains(t, rel, "endRelationship")
	require.NotContains(t, rel, "startNode")
	require.NotContains(t, rel, "endNode")
	deleted := run("MATCH path=[a]-[:NEXT]->[b] DELETE path")
	require.Zero(t, deleted.Stats.NodesDeleted)
	require.EqualValues(t, 3, deleted.Stats.RelationshipsDeleted)
	require.Equal(t, [][]any{{int64(4)}}, run("MATCH (n) RETURN count(n)").Rows)
}

func TestBoundRelationshipTargets(t *testing.T) {
	for _, parser := range []string{"nornic", "antlr"} {
		t.Run(parser, func(t *testing.T) {
			prior := config.GetParserType()
			config.SetParserType(parser)
			t.Cleanup(func() { config.SetParserType(prior) })
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "links"))
			run := func(q string) *ExecuteResult {
				t.Helper()
				result, err := exec.Execute(t.Context(), q, nil)
				require.NoError(t, err, q)
				return result
			}
			run("CREATE (a)-[:A {v:1}]->(b), (a)-[:B {v:2}]->(b)")
			const seed = "MATCH ()-[s:A]->(), ()-[t:B]->() "
			made := run(seed + "CREATE [s]-[p:BEFORE]->[t] RETURN s.v,type(p),t.v")
			require.Zero(t, made.Stats.NodesCreated)
			require.EqualValues(t, 1, made.Stats.RelationshipsCreated)
			require.Equal(t, [][]any{{int64(1), "BEFORE", int64(2)}}, made.Rows)
			require.Equal(t, made.Rows, run(seed+"MATCH [s]-[p:BEFORE]->[t] RETURN s.v,type(p),t.v").Rows)
			require.Zero(t, run(seed+"MERGE [s]-[:BEFORE]->[t]").Stats.RelationshipsCreated)
			require.Equal(t, [][]any{{int64(1), int64(2)}}, run("MATCH [a]-->[b] RETURN a.v,b.v").Rows)
			require.Equal(t, [][]any{{"A", "B"}}, run("MATCH [a]-[r]->[b] RETURN type(a),type(b)").Rows)
			require.Equal(t, [][]any{{"B", "A"}}, run("MATCH [b]<--[a] RETURN type(b),type(a)").Rows)
			require.Equal(t, [][]any{{int64(2)}}, run("MATCH [a]--[b] RETURN count(*)").Rows)
			require.Equal(t, [][]any{{int64(2)}}, run("MATCH [a]-[r]-[b] RETURN count(r)").Rows)
			require.Equal(t, [][]any{{[]any{int64(2)}}}, run("MATCH ()-[a:A]->() RETURN [[a]-[:BEFORE]->[b] | b.v]").Rows)
			require.Equal(t, [][]any{{int64(1)}}, run("MATCH (a)-[r:A]->(b) WHERE [r][0].v=1 RETURN r.v").Rows)
			require.Equal(t, [][]any{{"BEFORE"}}, run("MATCH [a]-[r:OTHER|BEFORE]->[b] RETURN type(r)").Rows)
			require.Equal(t, [][]any{{int64(1)}}, run("MATCH [`a b`]-[:BEFORE]->[b] RETURN `a b`.v").Rows)
			require.Equal(t, [][]any{{int64(2)}}, run("MATCH ()-[a:A]->(), [a]-[:BEFORE]->[b] RETURN b.v").Rows)
			require.Equal(t, [][]any{{int64(2)}}, run("MATCH [a]-[:BEFORE]->[b] WITH a AS x MATCH [x]-->[y] RETURN y.v").Rows)
			run(seed + "CREATE [s]<-[:REVERSE]-[t]")
			require.Equal(t, [][]any{{int64(2), int64(1)}}, run("MATCH [a]-[:REVERSE]->[b] RETURN a.v,b.v").Rows)
			run(seed + "CREATE (x:Evidence)-[:OBSERVED]->[s], [t]-[:FROM]->(x)")
			require.Equal(t, [][]any{{"A"}}, run("MATCH (x:Evidence)-[:OBSERVED]->[a] RETURN type(a)").Rows)
			require.Equal(t, [][]any{{"B"}}, run("MATCH [b]-[:FROM]->(x:Evidence) RETURN type(b)").Rows)
			require.Equal(t, [][]any{{"A", "B"}}, run("MATCH (x:Evidence)-[:OBSERVED]->[a]-[:BEFORE]->[b]-[:FROM]->(x) RETURN type(a),type(b)").Rows)
			// A single type can occur in every position. The endpoint delimiters
			// alone must select the appropriate four disjoint sets of results.
			created := run(seed + "CREATE (x)-[:CAUSES]->(y), (x)-[:CAUSES]->[s], [s]-[:CAUSES]->(y), [s]-[:CAUSES]->[t]")
			require.EqualValues(t, 4, created.Stats.RelationshipsCreated)
			for _, pattern := range []string{"(a)-[r:CAUSES]->(b)", "(a)-[r:CAUSES]->[b]", "[a] - [r:CAUSES] -> (b)", "[a]-[r:CAUSES]->[b]"} {
				require.Equal(t, [][]any{{"CAUSES"}}, run("MATCH "+pattern+" RETURN type(r)").Rows, pattern)
			}
		})
	}
}

func TestEdgeEndpointConnectorDirections(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "directions"))
		run := func(q string) [][]any {
			t.Helper()
			result, err := exec.Execute(t.Context(), q, nil)
			require.NoError(t, err, q)
			return result.Rows
		}
		run("CREATE ()-[s:A {v:3}]->(), ()-[t:B {v:4}]->() " +
			"CREATE (x:D {v:1})-[:C]->(y:D {v:2}), (x)-[:C]->[s], [t]-[:C]->(y), [s]-[:C]->[t]")

		// The D label excludes the four nodes used to create A and B.
		for _, tc := range []struct {
			left, right string
			out, in     []any
		}{
			{"(a:D)", "(b:D)", []any{int64(1), int64(2)}, []any{int64(2), int64(1)}},
			{"(a:D)", "[b]", []any{int64(1), int64(3)}, []any{int64(2), int64(4)}},
			{"[a]", "(b:D)", []any{int64(4), int64(2)}, []any{int64(3), int64(1)}},
			{"[a]", "[b]", []any{int64(3), int64(4)}, []any{int64(4), int64(3)}},
		} {
			check := func(connector string, want ...[]any) {
				t.Helper()
				q := "MATCH " + tc.left + connector + tc.right + " RETURN a.v,b.v"
				require.ElementsMatch(t, want, run(q), q)
			}
			for _, arrow := range []string{"-->", "-[]->", "-[r:C]->"} {
				check(arrow, tc.out)
			}
			for _, arrow := range []string{"<--", "<-[]-", "<-[r:C]-"} {
				check(arrow, tc.in)
			}
			for _, arrow := range []string{"--", "<-->", "-[r:C]-", "<-[r:C]->"} {
				check(arrow, tc.out, tc.in)
			}
		}
		const reciprocal = "MATCH [a]-[:C]->[b]-[:C]->[a] RETURN a.v,b.v"
		require.Empty(t, run(reciprocal))
		run("MATCH [s]-[:C]->[t] CREATE [t]-[:C]->[s]")
		require.ElementsMatch(t, [][]any{{int64(3), int64(4)}, {int64(4), int64(3)}}, run(reciprocal))
		require.Equal(t, [][]any{{int64(4)}}, run("MATCH [a]<-[:C]->[b] RETURN count(*)"))
	})
}
