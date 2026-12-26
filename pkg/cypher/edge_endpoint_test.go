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
			const step = "MATCH EDGE(s)-[p:NEXT]->EDGE(f) "
			created := run(seed+"CREATE EDGE(s)-[p:NEXT {n:3}]->EDGE(f) RETURN p.n", int64(3))
			require.EqualValues(t, 1, created.Stats.RelationshipsCreated)
			require.Zero(t, created.Stats.NodesCreated)
			run(step+"RETURN s.at,p.n,f.at", int64(1), int64(3), int64(2))
			run("MATCH edge(f)<-[p:NEXT]-EDGE (s) RETURN p.n", int64(3))
			run(step+"WHERE f.at=2 RETURN type(s),type(f)", "START", "FINISH")
			run("MATCH ()-[s:START]->() OPTIONAL MATCH EDGE(s)-[:MISSING]->EDGE(f) RETURN s.at,f.at", int64(1), nil)
			run("MATCH ()-[s:START]->() OPTIONAL MATCH p=EDGE(s)-[:MISSING]->EDGE(f) RETURN p,s.at,f", nil, int64(1), nil)
			run("MATCH ()-[s:START]->() OPTIONAL MATCH p=EDGE(s)-[:NEXT]->EDGE(f) WHERE f.at=0 RETURN p,s.at,f", nil, int64(1), nil)
			run("MATCH ()-[s:START]->() MATCH EDGE(s)-[p:NEXT]->EDGE(f) RETURN p.n", int64(3))
			merged := run(seed+"MERGE EDGE(s)-[p:NEXT]->EDGE(f) ON MATCH SET p.n=4 RETURN p.n", int64(4))
			require.Zero(t, merged.Stats.RelationshipsCreated)
			at := time.Now().UTC()
			run(step+"SET s.v=23, p.n=5 RETURN s.v,p.n", int64(23), int64(5))
			run("MATCH ()-[s:START]->() RETURN s.v", int64(23))
			historical, err := exec.Execute(t.Context(), "CALL db.temporal.asOf($at,$query) YIELD row RETURN row.n", map[string]any{"at": at, "query": step + "RETURN p.n AS n"})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(4)}}, historical.Rows)
			run(step+"REMOVE p.n RETURN p.n", nil)
			run("MATCH ()-[s:START]->() CREATE (x:Evidence {v:42})-[p:OBSERVED]->EDGE(s)")
			run("MATCH (x:Evidence)-[:OBSERVED]->EDGE(s)-[:NEXT]->EDGE(f) RETURN x.v,s.at,f.at", int64(42), int64(1), int64(2))
			run("MATCH EDGE(s)<-[:OBSERVED]-(x:Evidence) RETURN x.v", int64(42))
			run(step+"CREATE EDGE(p)-[l:PROVEN]->(a:Rule) RETURN type(l)", "PROVEN")
			run(step+"MATCH EDGE(p)-[l:PROVEN]->(a:Rule) RETURN s.at,type(l)", int64(1), "PROVEN")
			run("MATCH path=EDGE(s)-[:NEXT]->EDGE(f) RETURN length(path),size(relationships(path)),nodes(path)[0].at", int64(1), int64(1), int64(1))
			run("MATCH path=allShortestPaths(EDGE(f)<-[:NEXT*]-EDGE(s)) RETURN length(path),s.at,f.at", int64(1), int64(1), int64(2))
			run(seed+"MERGE EDGE(s)-[p:NEXT]-EDGE(f) RETURN type(p)", "NEXT")
			run("MATCH path=EDGE(s)-[:NEXT]->EDGE(f) RETURN type(nodes(path)[0])", "START")
			run(seed+"MATCH path=shortestPath(EDGE(s)-[:NEXT*1..3]->EDGE(f)) RETURN length(path),s.at,f.at", int64(1), int64(1), int64(2))
			run("MATCH EDGE(s)-[p:NEXT*1..2]->EDGE(f) RETURN size(p),s.at,f.at", int64(1), int64(1), int64(2))
			run("MATCH ()-[s:START]->() WHERE EXISTS { MATCH EDGE(s)-[:NEXT]->EDGE(f) } RETURN s.at", int64(1))
			require.Empty(t, run("MATCH ()-[r:NEXT]->() RETURN r").Rows)
			run("MATCH ()-[r:NEXT]->() RETURN count(r)", int64(0))
			run("MATCH EDGE(s)-[r:NEXT]->EDGE(f) RETURN count(r)", int64(1))
			run("MATCH (x:Evidence)-[r:OBSERVED]->EDGE(f) RETURN count(r)", int64(1))
			run("MATCH ()-[r:OBSERVED]->() RETURN count(r)", int64(0))
			require.Empty(t, run("MATCH (s)-[r:OBSERVED]->(f) RETURN r").Rows)
			run("MATCH (edge:Evidence) RETURN edge.v,'EDGE(r)'", int64(42), "EDGE(r)")
			invalid("MATCH path=EDGE(s)-[:NEXT]->EDGE(f) MATCH p=(a)-[r:START]->(b) RETURN type(nodes(p)[0])")
			invalid("MATCH (s:Item) CREATE EDGE(s)-[:NOPE]->(a)")
			invalid("MATCH ()-[s:START]->() CREATE (s)-[:NOPE]->(a)")
			invalid("CREATE EDGE(missing)-[:NEXT]->(n)")
			invalid("MATCH EDGE(s:Bad)-[:NEXT]->EDGE(f) RETURN s")
			invalid("MATCH EDGE(s)-[:NEXT]->EDGE() RETURN s")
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
	run("CREATE (a:Task)-[s:START {at:1}]->(b:State), (a)-[m:PAUSE {at:2}]->(b), (a)-[f:FINISH {at:3}]->(b) CREATE EDGE(s)-[:PRECEDES]->EDGE(m)-[:PRECEDES]->EDGE(f)")
	const chain = "MATCH ()-[s:START]->() MATCH EDGE(s)-[links:PRECEDES*1..2]->EDGE(event) "
	require.Equal(t, [][]any{{int64(2), int64(1)}, {int64(3), int64(2)}}, run(chain+"RETURN event.at,size(links) ORDER BY event.at").Rows)
	require.Equal(t, [][]any{{int64(3)}}, run(chain+"WHERE event.at > 2 RETURN event.at").Rows)
	require.Equal(t, [][]any{{int64(2), int64(3)}}, run("MATCH ()-[s:START]->() MATCH ()-[f:FINISH]->() MATCH path=shortestPath(EDGE(s)-[:PRECEDES*1..4]->EDGE(f)) RETURN length(path),f.at").Rows)
	require.EqualValues(t, 2, run("MATCH EDGE(s)-[p:PRECEDES]->EDGE(f) DELETE p").Stats.RelationshipsDeleted)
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
	run("CREATE ()-[one:A]->(), ()-[two:B]->() CREATE EDGE(one)-[:NEXT]->EDGE(two)")
	path := run("MATCH path=EDGE(a)-[:NEXT]->EDGE(b) RETURN path")
	require.Len(t, path.Rows, 1)
	carrier := path.Rows[0][0].(map[string]any)
	rel := carrier["relationships"].([]any)[0].(map[string]any)
	require.Contains(t, rel, "startRelationship")
	require.Contains(t, rel, "endRelationship")
	require.NotContains(t, rel, "startNode")
	require.NotContains(t, rel, "endNode")
	deleted := run("MATCH path=EDGE(a)-[:NEXT]->EDGE(b) DELETE path")
	require.Zero(t, deleted.Stats.NodesDeleted)
	require.EqualValues(t, 3, deleted.Stats.RelationshipsDeleted)
	require.Equal(t, [][]any{{int64(4)}}, run("MATCH (n) RETURN count(n)").Rows)
}
