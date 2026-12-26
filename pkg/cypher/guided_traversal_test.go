package cypher

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const guidedEnv = "NORNICDB_EXPERIMENTAL_GUIDED_TRAVERSAL_ENABLED"

func TestGuidedTraversalCypher(t *testing.T) {
	t.Setenv(guidedEnv, "")
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "20000")
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(store)
	svc := search.NewService(store, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	exec.SetSearchService(svc)
	for i, id := range []string{"root", "bridge", "end", "other"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"GuidePage"}, Properties: map[string]any{"title": id, "content": "bicycle repairs"}, ChunkEmbeddings: [][]float32{{1, float32(i) * 0.1, 0}}})
		require.NoError(t, err)
	}
	for _, r := range [][4]string{{"a", "root", "bridge", "HAS_ORDER"}, {"b", "bridge", "end", "REPAIRED_BY"}, {"c", "bridge", "other", "UNRELATED"}} {
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(r[0]), StartNode: storage.NodeID(r[1]), EndNode: storage.NodeID(r[2]), Type: r[3], Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2026-02-01"}}))
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	const query = "CALL db.retrieve($request) YIELD node RETURN node.title AS title"
	guide := map[string]any{"startId": "root", "firstType": "HAS_ORDER", "type": "REPAIRED_BY", "asOf": "2026-01-01"}
	req := map[string]any{"query": "bicycle repairs", "limit": int64(2), "embedding": []any{1.0, 0.0, 0.0}, "guided": guide}
	run := func() (*ExecuteResult, error) {
		return exec.Execute(t.Context(), query, map[string]any{"request": req})
	}
	_, err := run()
	require.ErrorContains(t, err, "disabled")
	t.Setenv(guidedEnv, "true")
	got, err := run()
	require.NoError(t, err)
	require.Equal(t, [][]any{{"bridge"}, {"end"}}, got.Rows)
	req["where"] = "node.title <> 'end'"
	got, err = run()
	require.NoError(t, err)
	require.Empty(t, got.Rows)
	delete(req, "where")
	req["n"] = int64(1)
	pageReq := req
	for i, title := range []string{"bridge", "end"} {
		result, err := exec.Execute(t.Context(), "CALL db.retrieve($request) YIELD page RETURN page", map[string]any{"request": pageReq})
		require.NoError(t, err)
		page := result.Rows[0][0].(map[string]any)
		rows := page["results"].([]any)
		require.Len(t, rows, 1)
		require.Equal(t, title, rows[0].(map[string]any)["node"].(*storage.Node).Properties["title"])
		require.Equal(t, i == 0, page["has_more"])
		if i == 0 {
			pageReq = map[string]any{"qid": page["qid"], "n": int64(1)}
		}
	}
	delete(req, "n")
	guide["asOf"] = "2026-02-01"
	got, err = run()
	require.NoError(t, err)
	require.Empty(t, got.Rows)
	delete(req, "guided")
	got, err = run()
	require.NoError(t, err)
	require.Len(t, got.Rows, 2)
}
func TestGuidedTraversalPolicy(t *testing.T) {
	t.Setenv(guidedEnv, "1")
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(store)
	const seed = `CREATE (b:GuideBike {title:'Green bike'}),
 (w:GuidePage {title:'Chain replacement',content:'bicycle repairs'}),
 (s:GuidePage {title:'North workshop',content:'bicycle repairs'}),
 (b)-[:HAS_ORDER {validFrom:'2026-01-01',validTo:'2026-03-01'}]->(w),
 (w)-[:REPAIRED_BY {validFrom:'2026-01-03',validTo:'2026-02-01'}]->(s)
 RETURN id(b) AS bike`
	res, err := exec.Execute(t.Context(), seed, nil)
	require.NoError(t, err)
	require.Len(t, res.Rows, 1)
	bike := res.Rows[0][0]
	svc := search.NewService(store, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	require.NoError(t, svc.BuildIndexes(t.Context()))
	exec.SetSearchService(svc)
	const query = `CALL db.retrieve({query:'bicycle repairs', types:['GuidePage'], limit:2, minRRFScore:0.0,
 guided:{startId:$bike,firstType:'HAS_ORDER',type:'REPAIRED_BY',asOf:$when,width:8,pool:20,joint:true}})
 YIELD node RETURN node.title AS title`
	const unrooted = `CALL db.retrieve({query:'bicycle repairs', types:['GuidePage'], limit:2, minRRFScore:0.0,
 guided:{type:'REPAIRED_BY',asOf:'2026-01-03'}})
 YIELD node RETURN node.title AS title`
	want := [][]any{{"Chain replacement"}, {"North workshop"}}
	params := map[string]any{"bike": bike, "when": "2026-01-03"}
	for _, q := range []string{query, unrooted} {
		got, err := exec.Execute(t.Context(), q, params)
		require.NoError(t, err)
		require.Equal(t, want, got.Rows)
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "db", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "call", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, Properties: []string{"db.retrieve"}}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "fields", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "first", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: []string{"HAS_ORDER"}}},
			{ID: "last", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: []string{"REPAIRED_BY"}}},
			{ID: "bounds", Action: "graph.relationship.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}},
			{ID: "mask", Action: "graph.relationship.property.read", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{"validTo"}}},
			{ID: "hide", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"GuideBike"}}},
		}, Assignments: map[string][]string{"reader": {"db", "call", "nodes", "fields", "bounds"}, "first": {"first"}, "last": {"last"}, "mask": {"mask"}, "hide": {"hide"}}})
	require.NoError(t, err)
	for _, roles := range [][]string{{"reader", "first", "last"}, {"reader", "first"}, {"reader", "last"}, {"reader", "first", "last", "mask"}, {"reader", "first", "last", "hide"}} {
		ctx := auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{Access: policy.ForRoles(roles), DatabaseID: func(string) string { return "test-id" }, Fingerprint: strings.Join(roles, "-")})
		got, err := exec.Execute(ctx, query, params)
		require.NoError(t, err)
		if len(roles) == 3 {
			require.Equal(t, want, got.Rows)
		} else {
			require.Empty(t, got.Rows, roles)
		}
	}
}
