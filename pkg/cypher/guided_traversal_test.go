package cypher

import (
	"context"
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
	_, err = run()
	require.ErrorContains(t, err, "one-shot")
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

func TestGuidedTraversalOptions(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	for _, bad := range []any{nil, "bad", map[string]any{}, map[string]any{"type": 1}, map[string]any{"asOf": "?"}, map[string]any{"width": 33}, map[string]any{"pool": 101}, map[string]any{"pool": 2.5}, map[string]any{"fields": 1}, map[string]any{"wrong": 1}, map[string]any{"type": "A", "asOf": 1, "firstType": "B"}} {
		_, err := parseGuidedTraversal(map[string]any{"guided": bad}, true)
		require.Error(t, err)
	}
	req := map[string]any{"guided": map[string]any{"type": "A", "asOf": 1, "pool": 3, "fields": true}}
	_, err := parseGuidedTraversal(req, false)
	require.Error(t, err)
	for _, bad := range []any{"bad", 1, 4, 2.5} {
		req["limit"] = bad
		_, err = parseGuidedTraversal(req, true)
		require.Error(t, err)
	}
	req["limit"] = 2
	g, err := parseGuidedTraversal(req, true)
	require.NoError(t, err)
	require.True(t, g.fields)
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	hits := []search.SearchResult{{ID: "a"}, {ID: "b"}, {ID: "c"}}
	for i, h := range hits {
		v := []float32{float32(i), 1}
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(h.ID), NamedEmbeddings: map[string][]float32{"title": v, "body": v}})
		require.NoError(t, err)
	}
	for _, h := range []string{"a", "b", "c"} {
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(h), StartNode: "c", EndNode: storage.NodeID(h), Type: "A", Properties: map[string]any{"validFrom": int64(1), "validTo": int64(2)}}))
	}
	got, err := g.selectPair(t.Context(), store, hits, []float32{1, 0}, 0)
	require.NoError(t, err)
	require.Equal(t, []search.SearchResult{hits[2], hits[1]}, got)
	require.Equal(t, "a", hits[0].ID)
	_, err = g.selectPair(t.Context(), store, hits, []float32{1}, 60)
	require.Error(t, err)
	g.fields = false
	g.width = 1
	got, err = g.selectPair(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Empty(t, got)
	g.width = 3
	g.limit = 3
	got, err = g.selectPair(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Equal(t, []search.SearchResult{hits[2], hits[0], hits[1]}, got)
	g.start = "absent"
	got, err = g.selectPair(t.Context(), store, hits, nil, 60)
	require.NoError(t, err)
	require.Empty(t, got)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = g.selectPair(ctx, store, hits, nil, 60)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, g.visit(ctx, store, "c", "A", func(storage.NodeID) {}), context.Canceled)
	require.ErrorIs(t, guidedFields(t.Context(), store, []search.SearchResult{{ID: "missing"}}, []float32{1, 0}, 60), storage.ErrNotFound)
}
