package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A pattern between two nodes that a row has reads neither of them: that is for
// the relationships, and for the check of a deleted node.
func TestMutationPredicateSourcesRespectTopologyOwner(t *testing.T) {
	for _, tc := range []struct {
		predicate string
		want      []string
	}{
		{"NOT EXISTS { (d)-[:HAS]->(x) }", nil},
		{"COUNT { (d)-[:HAS]->(x) }=0", nil},
		{"NOT EXISTS { MATCH (d)-[:HAS]->(x) }", nil},
		{"NOT EXISTS { (x)<-[:HAS]-(d) }", nil},
		{"NOT EXISTS { (d)-[:HAS]-(x) }", nil},
		{"NOT EXISTS { (d)-[:HAS]->(x) } AND d.enabled=true", []string{"d"}},
		{"properties(d).enabled AND NOT EXISTS { (d)-[:HAS]->(x) }", []string{"d"}},
		{"NOT EXISTS { (d {enabled:true})-[:HAS]->(x) }", []string{"d"}},
		{"NOT EXISTS { (d)-[:HAS {copy:x.value}]->() }", []string{"x"}},
		{"NOT EXISTS { (d)-[:$any(x.types)]->() }", []string{"x"}},
		{"NOT EXISTS { (d)-[:`price$`]->(x) }", nil},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), "MATCH (d), (x) WHERE "+tc.predicate+" CREATE (:Out)")
			require.True(t, ok)
			var ids []string
			for _, variable := range []string{"d", "x"} {
				if !mutationReadPlanFor(clauses[0].syntax).scope(mutationScopeKey{name: variable}, nil).Names.Empty() {
					ids = append(ids, variable)
				}
			}
			require.ElementsMatch(t, tc.want, ids)
		})
	}
}
