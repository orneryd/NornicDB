package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedCountCollectionConsumers(t *testing.T) {
	for _, tc := range []struct {
		name string
		rhs string
		fresh any
		literal bool
	}{
		{"reduce_step", "reduce(a=0,x IN [1]|a+total)", int64(1), false},
		{"reduce_append", "reduce(a=[],x IN [1]|a+[total])", []int64{1}, false},
		{"allreduce_predicate", "allReduce(a=0,x IN [1]|a+1,a>total)", false, false},
		{"comprehension", "[x IN [1]|total]", []int64{1}, false},
		{"caller_literal", "reduce(a=0,x IN [1]|a+$literal)", int64(9), true},
		{"shadowed_accumulator", "reduce(total=7,x IN [1]|total+1)", int64(8), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})",
			})
			const holder = "MERGE (key:Doc {id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
			for _, query := range []string{holder, "MATCH(n:Counted) SET n.score=5", "COMMIT"} {
				_, err := peer.Execute(ctx, query, nil)
				require.NoError(t, err, query)
			}
			_, err := writer.Execute(ctx, holder, nil)
			require.NoError(t, err)
			wrapper, native := nativeTransactionView(writer.storage)
			require.True(t, native)
			require.True(t, wrapper.MutationReadOwner().MutationPopulationNeedsCheck())
			query := "MATCH(n:Counted) WHERE n.score>2 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy=" + tc.rhs
			_, actionErr := writer.Execute(ctx, query, map[string]any{"literal": int64(9)})
			// Deliberately ignore the action error once, then observe the public
			// COMMIT and durable state before any outcome assertion.
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			durable, readErr := setup.Execute(ctx, "MATCH(n:Counted),(m:Doc{id:'m'}),(key:Doc{id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
			var rows [][]interface{}
			if durable != nil {
				rows = durable.Rows
			}
			t.Logf("case=%s action=%v commit=%v read=%v durable=%#v", tc.name, actionErr, commitErr, readErr, rows)
			require.NoError(t, readErr)
			if tc.literal {
				require.NoError(t, actionErr, "caller literal/local shadow cannot acquire the outer count's obligation")
				require.NoError(t, commitErr)
				require.Equal(t, [][]any{{int64(5), tc.fresh, int64(2)}}, rows)
				return
			}
			if actionErr != nil {
				require.ErrorIs(t, actionErr, storage.ErrConflict)
				require.Error(t, commitErr, "ignored retryable statement failure cannot commit earlier writes")
				require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, rows)
				return
			}
			if commitErr != nil {
				require.ErrorIs(t, commitErr, storage.ErrConflict)
				require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, rows)
				return
			}
			// A fresh answer is permitted; silently publishing stale 0/[0]/true
			// is not. This does not require a particular rejection boundary.
			require.Equal(t, [][]any{{int64(5), tc.fresh, int64(2)}}, rows)
		})
	}
}
