package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetrieveTypedEndpoints(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx := t.Context()
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
		exec := NewStorageExecutor(store)
		for _, statement := range []string{
			"CREATE CONSTRAINT one_use FOR ()-[u:BACKS]-() REQUIRE u.k IS UNIQUE",
			"CREATE CONSTRAINT saying FOR ()-[s:SAYS]-() REQUIRE s.k IS UNIQUE",
			`CREATE (heat:Heat {k:'relay'}), (team:Crew {k:'crew'}),
			       (log:Report {k:'log'})-[s:SAYS {k:'flash',note:'amber'}]->(heat),
			       (reply:Report {k:'reply'})-[t:SAYS {k:'bell'}]->(heat),
			       (team)-[v:VIEW {k:'early'}]->(heat),
			       (team)-[w:VIEW {k:'crossed'}]->(heat)
			CREATE [s]-[r:BACKS {k:'glint',note:'iridescent'}]->[v],
			       [s]-[:BACKS {k:'wake',note:'sparkle sparkle sparkle'}]->[w],
			       [t]-[:BACKS {k:'bow',note:'sparkle silver'}]->[w]
			CREATE [t]-[z:DISPUTES {k:'echo',note:'violet'}]->[r]
			CREATE (reply)-[:FLAGS {k:'smear',note:'crimson'}]->[z]
			CREATE [s]-[:MENTIONS {k:'ping',note:'emerald'}]->(heat)`,
		} {
			_, err := exec.Execute(ctx, statement, nil)
			require.NoError(t, err)
		}
		svc := search.NewService(store, 3, nil)
		t.Cleanup(func() { _ = svc.Close() })
		svc.EnableRelationshipSearch(nil)
		svc.StartRelationshipIndex()
		exec.SetSearchService(svc)
		require.NoError(t, svc.BuildIndexes(ctx))
		query := func(t *testing.T, ctx context.Context, proc, term, where string) [][]any {
			t.Helper()
			args := "query:$q,limit:1"
			if where != "" {
				args += ",where:$filter"
			}
			result, err := exec.Execute(ctx, "CALL db."+proc+"({"+args+"}) YIELD relationship AS r,start,end RETURN r.k,start.k,end.k", map[string]any{"q": term, "filter": where})
			require.NoError(t, err)
			return result.Rows
		}
		for _, tc := range []struct{ term, k, start, end string }{
			{"iridescent", "glint", "flash", "early"},
			{"amber", "flash", "log", "relay"},
			{"violet", "echo", "bell", "glint"},
			{"crimson", "smear", "reply", "echo"},
			{"emerald", "ping", "flash", "relay"},
			{"sparkle", "bow", "bell", "crossed"},
		} {
			for _, proc := range []string{"retrieveRelationships", "retrieveGraph"} {
				t.Run(proc+"/"+tc.term, func(t *testing.T) {
					expected := [][]any{{tc.k, tc.start, tc.end}}
					first := expected
					if tc.term == "sparkle" {
						first = [][]any{{"wake", "flash", "crossed"}}
					}
					assert.Equal(t, first, query(t, ctx, proc, tc.term, ""))
					require.Equal(t, expected, query(t, ctx, proc, tc.term, "start.k = '"+tc.start+"' AND end.k = '"+tc.end+"'"))
				})
			}
		}

		direct, err := exec.Execute(ctx, `MATCH [s]-[r:BACKS {k:'glint'}]->[v] RETURN r.k,s.k,v.k`, nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{"glint", "flash", "early"}}, direct.Rows)
		for _, proc := range []string{"retrieveRelationships", "retrieveGraph", "rretrieveGraph"} {
			t.Run(proc+"/page", func(t *testing.T) {
				result, err := exec.Execute(ctx, "CALL db."+proc+"({query:'violet',n:1,max_results:1,where:$filter}) YIELD page RETURN page", map[string]any{"filter": "end.k = 'glint'"})
				require.NoError(t, err)
				require.Len(t, result.Rows, 1)
				page := result.Rows[0][0].(map[string]any)
				entries := page["results"].([]any)
				require.Len(t, entries, 1)
				row := entries[0].(map[string]any)
				for col, want := range map[string]string{"relationship": "echo", "start": "bell", "end": "glint"} {
					require.IsType(t, (*storage.Edge)(nil), row[col])
					require.Equal(t, want, row[col].(*storage.Edge).Properties["k"])
				}
			})
		}

		// Keep the nested connectors readable but hide VIEW, a parent of glint.
		// A second role can traverse VIEW but cannot read its key.
		readers := []string{"SAYS", "BACKS", "DISPUTES", "FLAGS", "MENTIONS"}
		policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
			Definitions: []auth.FineGrainedEntitlement{
				{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
				{ID: "procedures", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
				{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
				{ID: "node-keys", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"k"}}},
				{ID: "links", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: readers}},
				{ID: "views", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: []string{"VIEW"}}},
				{ID: "link-keys", Action: "graph.relationship.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Types: readers, Properties: []string{"k", "note"}}},
			},
			Assignments: map[string][]string{"reader": {"access", "procedures", "nodes", "node-keys", "links", "link-keys"}, "viewer": {"views"}},
		})
		require.NoError(t, err)
		scoped := func(roles ...string) context.Context {
			return auth.WithFineGrainedRequest(ctx, &auth.FineGrainedRequest{Access: policy.ForRoles(roles), DatabaseID: func(string) string { return "test-id" }, Fingerprint: roles[len(roles)-1]})
		}
		for _, proc := range []string{"retrieveRelationships", "retrieveGraph"} {
			t.Run(proc+"/visibility", func(t *testing.T) {
				limited := scoped("reader")
				require.Equal(t, [][]any{{"ping", "flash", "relay"}}, query(t, limited, proc, "emerald", "start.k = 'flash'"))
				for _, term := range []string{"iridescent", "violet", "crimson"} {
					require.Empty(t, query(t, limited, proc, term, ""), term)
				}
				viewer := scoped("reader", "viewer")
				require.Equal(t, [][]any{{"glint", "flash", nil}}, query(t, viewer, proc, "iridescent", ""))
				require.Empty(t, query(t, viewer, proc, "iridescent", "end.k = 'early'"))
			})
		}
	})
}
