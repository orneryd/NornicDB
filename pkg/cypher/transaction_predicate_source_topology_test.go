package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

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
		{"NOT EXISTS { (d {enabled:true})-[:HAS]->(x) }", []string{"d", "x"}},
		{"NOT EXISTS { (d)-[:HAS {copy:x.value}]->() }", []string{"d", "x"}},
		{"NOT EXISTS { (d)-[:$any(x.types)]->() }", []string{"d", "x"}},
		{"NOT EXISTS { (d)-[:`price$`]->(x) }", nil},
	} {
		t.Run(tc.predicate, func(t *testing.T) {
			row := pipelineRow{"d": &storage.Node{ID: "d"}, "x": &storage.Node{ID: "x"}}
			pipelineAttachPredicateSources(t.Context(), row, row, tc.predicate)
			var ids []string
			for _, source := range pipelineMutationSourceExpressions(row, nil, nil) {
				ids = append(ids, source.id)
			}
			require.ElementsMatch(t, tc.want, ids)
		})
	}
}
