package cypher

import (
	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"

	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRankedGraphCursors(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx := t.Context()
		base := runtimeFixtureOwner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
		t.Cleanup(func() { _ = base.Close() })
		store := storage.NewNamespacedEngine(base, "test")
		exec := NewStorageExecutor(store)
		svc := search.NewService(store, 3, nil)
		t.Cleanup(func() { _ = svc.Close() })
		svc.EnableRelationshipSearch(nil)
		svc.StartRelationshipIndex()
		exec.SetSearchService(svc)

		// Historical 20-source, 19-link population. The graph must expand
		// past the initial 20 candidates to deliver all 39 hits.
		_, err := exec.Execute(ctx, `UNWIND range(0,19) AS i CREATE (:PDSearchSource {id:'source'+toString(i),content:'zephyrine synthetic',search_text:'zephyrine synthetic',current:true,search_hidden:false})`, nil)
		require.NoError(t, err)
		_, err = exec.Execute(ctx, `UNWIND range(1,19) AS i MATCH (a:PDSearchSource {id:'source0'}),(b:PDSearchSource {id:'source'+toString(i)}) CREATE (a)-[:PD_RELATION {id:'link'+toString(i),reason:'zephyrine synthetic'}]->(b)`, nil)
		require.NoError(t, err)
		require.NoError(t, svc.BuildIndexes(ctx))
		require.Eventually(t, func() bool {
			r, err := exec.Execute(ctx, "CALL db.retrieveRelationships({query:'zephyrine',limit:20})", nil)
			return err == nil && len(r.Rows) == 19
		}, 10*time.Second, 20*time.Millisecond)
		for _, form := range []string{"auto", "explicit"} {
			for _, procedure := range []string{"db.retrieveGraph", "db.rretrieveGraph", "db.retrieveRelationships"} {
				t.Run(form+"/"+procedure, func(t *testing.T) {
					call := func(proc string, req map[string]any) (*ExecuteResult, error) {
						return exec.Execute(ctx, "CALL "+proc+"($request) YIELD page RETURN page", map[string]any{"request": req})
					}
					page := func(req map[string]any) map[string]any {
						if form == "explicit" {
							_, err := exec.Execute(ctx, "BEGIN", nil)
							require.NoError(t, err)
							defer func() { _, err := exec.Execute(ctx, "COMMIT", nil); require.NoError(t, err) }()
						}
						r, err := call(procedure, req)
						require.NoError(t, err)
						require.Equal(t, []string{"page"}, r.Columns)
						require.Len(t, r.Rows, 1)
						return r.Rows[0][0].(map[string]any)
					}
					first := map[string]any{"query": "zephyrine", "n": int64(2), "minRRFScore": int64(0), "limit": int64(20)}
					p := page(first)
					require.Equal(t, true, p["has_more"])
					id := p["qid"].(string)
					require.NotEmpty(t, id)
					_, err := exec.Execute(WithAuthenticatedPrincipal(ctx, "other"), "CALL "+procedure+"({qid:$qid,n:2})", map[string]any{"qid": id})
					require.Error(t, err)
					for _, wrong := range []string{"db.retrieve", "db.retrieveGraph", "db.rretrieveGraph", "db.retrieveRelationships"} {
						if wrong == procedure {
							continue
						}
						for _, discard := range []bool{false, true} {
							_, err := call(wrong, map[string]any{"qid": id, "n": int64(2), "discard": discard})
							require.Error(t, err, wrong)
						}
					}
					seen := map[string]bool{}
					for i := 0; i < 21; i++ {
						rows := p["results"].([]any)
						require.LessOrEqual(t, len(rows), 2)
						for _, row := range rows {
							hit := row.(map[string]any)
							key := ""
							if hit["kind"] == "node" {
								require.NotEqual(t, "db.retrieveRelationships", procedure)
								key = hit["node"].(*storage.Node).Properties["id"].(string)
								require.Nil(t, hit["relationship"])
							} else {
								require.Equal(t, "relationship", hit["kind"])
								edge := hit["relationship"].(*storage.Edge)
								require.Equal(t, "PD_RELATION", edge.Type)
								require.Equal(t, edge.StartNode, hit["start"].(*storage.Node).ID)
								require.Equal(t, edge.EndNode, hit["end"].(*storage.Node).ID)
								key = edge.Properties["id"].(string)
							}
							require.False(t, seen[key], key)
							seen[key] = true
						}
						if p["has_more"] == false {
							break
						}
						p = page(map[string]any{"qid": p["qid"], "n": int64(2)})
					}
					require.Equal(t, false, p["has_more"])
					want := 39
					if procedure == "db.retrieveRelationships" {
						want = 19
					}
					require.Len(t, seen, want)
					for i := 0; i < 20; i++ {
						if i > 0 {
							require.True(t, seen[fmt.Sprintf("link%d", i)])
						}
						require.Equal(t, procedure != "db.retrieveRelationships", seen[fmt.Sprintf("source%d", i)])
					}
					first["maxResults"] = int64(3)
					p = page(first)
					last := page(map[string]any{"qid": p["qid"], "n": int64(2)})
					require.Len(t, last["results"], 1)
					require.Equal(t, false, last["has_more"])
					qid := page(first)["qid"]
					require.NotEqual(t, p["qid"], qid, "a repeated start must issue its own cursor")
					require.Equal(t, true, page(map[string]any{"qid": qid, "discard": true})["released"])
					_, err = call(procedure, map[string]any{"qid": qid, "n": int64(1)})
					require.Error(t, err)
				})
			}
		}
	})
}
