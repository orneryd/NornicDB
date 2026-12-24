package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Certifying a refreshed target must recheck the decision that admitted it;
// acquiring its identity alone cannot certify an older conditional image.
func TestMutationSourceCurrentTargetKeepsChangedAdmissionBoundary(t *testing.T) {
	for _, tc := range []struct{ name, query string }{
		{"renamed_set", "MATCH(n:Doc{id:'n',x:0}) WITH n AS m SET m.copy=99"},
		{"rebound_scalar_second_horizon", "WITH 0 AS expected MATCH(n:Doc{id:'n'}) WHERE n.x=expected WITH n,1 AS expected WITH n,expected SET n.copy=99"},
		{"rebound_scalar", "WITH 0 AS expected MATCH(n:Doc{id:'n'}) WHERE n.x=expected WITH n,1 AS expected SET n.copy=99"},
		{"remove", "MATCH(n:Doc{id:'n',x:0}) REMOVE n.keep"},
		{"delete_row_scalar", "UNWIND [0] AS expected MATCH(n:Doc{id:'n',x:expected}) DELETE n"},
		{"relationship_endpoint", "MATCH(n:Doc{id:'n',x:0}),(m:Doc{id:'other'}) CREATE(n)-[:BOOKED]->(m)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE(:Doc{id:'n',x:0,copy:0,keep:true}),(:Doc{id:'other'})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "admission-boundary")
			pinned, err := writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, pinned.Rows)
			_, err = setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.x=1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, tc.query, nil)
			if err == nil {
				_, err = writer.Execute(ctx, "COMMIT", nil)
			}
			if err != nil {
				require.ErrorIs(t, err, storage.ErrConflict, "only a stale admission conflict is an acceptable refusal")
				_, _ = writer.Execute(ctx, "ROLLBACK", nil)
			}
			// A rechecked row may disappear or fail retryably. It must never
			// mutate using a condition that the current target no longer meets.
			got, err := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x,n.copy,n.keep", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(0), true}}, got.Rows)
			edges, err := setup.Execute(ctx, "MATCH(:Doc{id:'n'})-[r:BOOKED]->(:Doc{id:'other'}) RETURN count(r)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, edges.Rows)
		})
	}
}

// A projection can carry the same native image under several names. Each
// written alias must retain its admission, rather than an arbitrary last alias.
func TestMutationSourceMultipleNativeAliasesKeepCurrentAdmission(t *testing.T) {
	for _, projection := range []string{
		"WITH n AS a,n AS b",
		"WITH n AS b,n AS a",
		"WITH n AS a,n AS b WITH a AS first,b AS a WITH first AS b,a",
	} {
		t.Run(projection, func(t *testing.T) {
			ctx := t.Context()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE(:Doc{id:'n',x:0,copy:0})", nil)
			require.NoError(t, err)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "multiple-aliases")
			_, err = writer.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.x", nil)
			require.NoError(t, err)
			_, err = setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) SET n.touch=true", nil)
			require.NoError(t, err)
			query := "MATCH(n:Doc{id:'n'}) WHERE n.x=0 " + projection + " SET a.copy=7 RETURN a.copy,b.copy"
			result, err := writer.Execute(ctx, query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(7), int64(7)}}, result.Rows)
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "the unchanged predicate must be rechecked through each target alias")
			got, err := setup.Execute(ctx, "MATCH(n:Doc{id:'n'}) RETURN n.copy,n.touch", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(7), true}}, got.Rows)
		})
	}
}
