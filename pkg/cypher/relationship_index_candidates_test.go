package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipIndexCandidates(t *testing.T) {
	for _, parser := range relationshipEqualityParsers {
		t.Run(parser.name, func(t *testing.T) {
			t.Cleanup(parser.setup())
			exec := newRelationshipEqualityAccessFixture(t, relationshipEqualityFixtureOptions{ordinaryIndex: true, unrelatedRelationships: 128}).exec
			ctx := t.Context()
			_, err := exec.Execute(ctx, "CREATE (:PDGraphNode {id:'dupa'})-[:PD_RELATION {id:'r289999'}]->(:PDGraphNode {id:'dupb'})", nil)
			require.NoError(t, err)
			for _, tc := range []struct {
				name, query string
				want        [][]interface{}
			}{
				{"inline", "MATCH (a)-[r:PD_RELATION {id:$id}]->(b) RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}, {"n73", "n128561"}}},
				{"where", "MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}, {"n73", "n128561"}}},
				{"incoming", "MATCH (a)<-[r:PD_RELATION]-(b) WHERE r.id=$id RETURN a.id,b.id", [][]interface{}{{"dupb", "dupa"}, {"n128561", "n73"}}},
				{"undirected", "MATCH (a)-[r:PD_RELATION]-(b) WHERE r.id=$id RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}, {"n73", "n128561"}, {"dupb", "dupa"}, {"n128561", "n73"}}},
				{"bound end", "MATCH (b:PDGraphNode {id:'dupb'}) MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}}},
				{"bound start", "MATCH (a:PDGraphNode {id:'dupa'}) MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}}},
				{"residual", "UNWIND $ids2 AS id MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=id AND b.id='dupb' RETURN a.id,b.id", [][]interface{}{{"dupa", "dupb"}}},
				{"row", "UNWIND $ids AS id MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=id RETURN r.id", [][]interface{}{{"x0"}, {"x1"}}},
				{"multirow", "UNWIND $ids2 AS id MATCH (a)-[r:PD_RELATION]->(b) WHERE id=r.id RETURN r.id", [][]interface{}{{"x0"}, {"r289999"}, {"r289999"}}},
			} {
				t.Run(tc.name, func(t *testing.T) {
					result, err := exec.Execute(ctx, "PROFILE "+tc.query, map[string]interface{}{"id": "r289999", "ids": []interface{}{"x0", "x1"}, "ids2": []interface{}{"x0", "r289999"}})
					require.NoError(t, err)
					require.ElementsMatch(t, tc.want, result.Rows)
					plan := executionPlanFromResult(t, result)
					require.True(t, plan.TotalDBHitsObserved)
					t.Logf("reads=%d", plan.TotalDBHits)
					require.Less(t, plan.TotalDBHits, int64(50))
				})
			}
		})
	}
}

// Count actual predicate evaluations. PROFILE of a MERGE reports accepted
// edges, so its row count alone cannot prove rejected candidates were skipped.
func TestRelationshipIndexMergeCandidates(t *testing.T) {
	f := newRelationshipEqualityCountedFixture(t, 128, relationshipEqualityOrdinaryIndexDeclaration)
	ctx := t.Context()
	store := f.exec.getStorage(ctx).(*storage.NamespacedEngine)
	props := map[string]interface{}{"id": "r289999"}
	lookup := func() int {
		t.Helper()
		index, names, values, err := declaredRelationshipEquality(ctx, store, "PD_RELATION", props)
		require.NoError(t, err)
		var seek *storage.EdgePairEquality
		if index != nil {
			seek = &storage.EdgePairEquality{Properties: names, Values: values}
		}
		candidates := 0
		edges, err := seek.Match(ctx, store, "n73", "n128561", "PD_RELATION", []string{"id"}, func(edge *storage.Edge) bool {
			candidates++
			return relationshipMatchesMergePattern(edge, "PD_RELATION", props)
		}, storage.CurrentEdgeMatch)
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Equal(t, storage.EdgeID("target"), edges[0].ID)
		merged, err := findRelationshipsForMerge(ctx, store, "n73", "n128561", "PD_RELATION", props)
		require.NoError(t, err)
		require.Equal(t, edges, merged)
		return candidates
	}
	require.Equal(t, 1, lookup())
	for i := 0; i < 32; i++ {
		other := storage.NodeID(fmt.Sprintf("peer%d", i))
		_, err := store.CreateNode(ctx, &storage.Node{ID: other, Labels: []string{"Peer"}})
		require.NoError(t, err)
		require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(other), StartNode: "n73", EndNode: other, Type: "PD_RELATION", Properties: props}))
		if i == 0 {
			require.Equal(t, 1, lookup(), "two sparse postings still beat 129 parallel links")
		}
	}
	require.Equal(t, 129, lookup(), "a popular value uses only the directed pair")
	_, err := f.exec.Execute(ctx, "DROP INDEX pd_relation_id_ordinary", nil)
	require.NoError(t, err)
	require.Equal(t, 129, lookup())
}

func TestRelationshipIndexUnwindSetRewrite(t *testing.T) {
	for _, parser := range relationshipEqualityParsers {
		t.Run(parser.name, func(t *testing.T) {
			t.Cleanup(parser.setup())
			f := newRelationshipEqualityCountedFixture(t, 128, relationshipEqualityOrdinaryIndexDeclaration)
			store := f.exec.getStorage(t.Context()).(*storage.NamespacedEngine)
			probe := &storedLinkAdjacencyProbe{NamespacedEngine: store, counts: adjacencyReadSpy{Engine: store}}
			exec := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0})
			result, err := exec.Execute(t.Context(), "UNWIND $vs AS id MATCH ()-[r:PD_RELATION]->() WHERE r.id=id RETURN count(r)", map[string]interface{}{"vs": []interface{}{"x1", "x2", "x3"}})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(3)}}, result.Rows)
			require.Equal(t, 3, probe.lookupHandled)
		})
	}
}

const relationshipIdentityMerge = "MATCH (a:PDGraphNode {id:'n73'}), (b:PDGraphNode {id:'n128561'}) MERGE (a)-[r:PD_RELATION {id:$id}]->(b) ON MATCH SET r.action='matched' ON CREATE SET r.action='created' RETURN r.action"

func TestRelationshipIndexMergeUpdates(t *testing.T) {
	for _, parser := range relationshipEqualityParsers {
		t.Run(parser.name, func(t *testing.T) {
			t.Cleanup(parser.setup())
			for _, mode := range relationshipEqualityTransactions {
				t.Run(mode.name, func(t *testing.T) {
					exec := newRelationshipEqualityCountedFixture(t, 128, relationshipEqualityOrdinaryIndexDeclaration).exec
					ctx := t.Context()
					if mode.explicit {
						ctx = beginRelationshipEqualityTransaction(t, exec)
					}
					run := func(text, id string) [][]interface{} {
						t.Helper()
						result, err := exec.Execute(ctx, text, map[string]interface{}{"id": id})
						require.NoError(t, err, text)
						return result.Rows
					}
					run("CREATE (:PDGraphNode {id:'dupa'})-[:PD_RELATION {id:'r289999'}]->(:PDGraphNode {id:'dupb'})", "")

					require.Equal(t, [][]interface{}{{"matched"}}, run(relationshipIdentityMerge, "r289999"))
					require.Equal(t, [][]interface{}{{"created"}}, run(relationshipIdentityMerge, "new"))
					require.Equal(t, [][]interface{}{{"matched"}}, run(relationshipIdentityMerge, "new"))
					const read = "MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN a.id,b.id,r.action"
					require.ElementsMatch(t, [][]interface{}{{"n73", "n128561", "matched"}, {"dupa", "dupb", nil}}, run(read, "r289999"))
					require.Equal(t, [][]interface{}{{"n73", "n128561", "matched"}}, run(read, "new"))
				})
			}
		})
	}
}

func TestRelationshipIndexDoesNotExposeRestrictedCandidates(t *testing.T) {
	corpus := newFulltextFGACLinkCorpus(t, true)
	for _, tc := range []struct {
		key, value string
		count      int
	}{
		{"title", "zephyrine zephyrine zephyrine staff notes", fulltextFGACVisible},
		{"text", "zephyrine", fulltextFGACHidden},
	} {
		_, err := corpus.exec.Execute(t.Context(), "CREATE INDEX rel_key_"+tc.key+" FOR ()-[l:LINK]-() ON (l."+tc.key+")", nil)
		require.NoError(t, err)
		for _, request := range []*auth.FineGrainedRequest{&corpus.admin, &corpus.reader} {
			ctx := auth.WithFineGrainedRequest(t.Context(), request)
			result, err := corpus.exec.Execute(ctx, "UNWIND $values AS item MATCH ()-[r:LINK]->() WHERE r."+tc.key+"=item RETURN r.text", map[string]interface{}{"values": []interface{}{tc.value}})
			require.NoError(t, err)
			if request == &corpus.reader {
				require.Empty(t, result.Rows)
			} else {
				require.Len(t, result.Rows, tc.count)
			}
		}
	}
}
