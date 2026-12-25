package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-320: count reads at the public PROFILE boundary, including projected
// endpoints. An OPTIONAL expansion must retain the hub when no edge passes.
func TestTraversalRelationshipFilterBeforeEndpoint(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "relfilter"), QueryCachePolicy{})
	for _, stmt := range []string{
		"CREATE INDEX hub_key FOR (n:Hub) ON (n.key)",
		"CREATE (:Hub {key:'h0'})",
		"MATCH (h:Hub {key:'h0'}) UNWIND range(1,32) AS i CREATE (h)-[:REL {kind:'other'}]->(:Item {id:i})",
		"MATCH (h:Hub {key:'h0'}) CREATE (h)-[:REL {kind:'same', numeric:7, exact:9.0}]->(:Item {id:0})",
	} {
		_, err := e.Execute(t.Context(), stmt, nil)
		require.NoError(t, err)
	}
	for _, tc := range []struct {
		filter string
		count  int64
		reads  int64
	}{
		{"r.kind = 'same'", 1, 1},
		{"r.numeric = 7.0", 1, 1},
		{"r.exact = 9", 1, 1},
		{"$kind = r.kind", 1, 1},
		{"r.kind = $kind AND o.id = 2", 0, 1},
		{"r.kind = 'absent'", 0, 0},
		{"r.kind = 'same' OR o.id = 2", 2, 33},
	} {
		t.Run(tc.filter, func(t *testing.T) {
			query := "PROFILE MATCH (h:Hub {key:'h0'}) OPTIONAL MATCH (h)-[r:REL]-(o:Item) WHERE " + tc.filter + " RETURN count(o), count(h)"
			result, err := e.Execute(t.Context(), query, map[string]any{"kind": "same"})
			require.NoError(t, err)
			require.Equal(t, [][]any{{tc.count, max(int64(1), tc.count)}}, result.Rows)
			plan := executionPlanFromResult(t, result)
			var reads int64
			var countReads func(*PlanOperator)
			countReads = func(op *PlanOperator) {
				if op.OperatorType == profileKindNodeByIdSeek {
					require.True(t, op.DBHitsObserved)
					reads += op.DBHits
				}
				for _, child := range op.Children {
					countReads(child)
				}
			}
			countReads(plan.Root)
			// One additional point read resolves the indexed hub.
			require.Equal(t, tc.reads+1, reads)
		})
	}
}

func TestTraversalRelationshipFilterRespectsVisibility(t *testing.T) {
	corpus := newFulltextFGACLinkCorpus(t, true)
	for _, tc := range []struct {
		principal *auth.FineGrainedRequest
		want      int64
	}{
		{&corpus.admin, fulltextFGACVisible},
		{&corpus.reader, 0},
	} {
		ctx := auth.WithFineGrainedRequest(t.Context(), tc.principal)
		for _, predicate := range []string{"r.title = $query", "coalesce(r.title,'') = $query"} {
			query := "MATCH (a:Doc) OPTIONAL MATCH (a)-[r:LINK]->(b:Doc) WHERE " + predicate + " RETURN count(b)"
			rows := fulltextFGACRun(t, corpus, ctx, query, "zephyrine zephyrine zephyrine staff notes")
			require.Equal(t, [][]any{{tc.want}}, rows, predicate)
		}
	}
}
