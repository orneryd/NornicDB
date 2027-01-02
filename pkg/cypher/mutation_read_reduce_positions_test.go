package cypher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedCountReducePositions(t *testing.T) {
	for _, tc := range []struct {
		name, rhs  string
		used, warm bool
		fresh      any
	}{
		{"initial_empty", "reduce(a=total,x IN []|a)", true, false, int64(1)},
		{"list_input", "reduce(a=0,x IN [total]|a+x)", true, false, int64(1)},
		{"initial_before_accumulator_shadow", "reduce(total=total,x IN []|total)", true, false, int64(1)},
		{"list_before_item_shadow", "reduce(a=0,total IN [total]|a+total)", true, false, int64(1)},
		{"empty_unused_step", "reduce(a=7,x IN []|a+total)", false, false, int64(7)},
		{"empty_unused_predicate", "allReduce(a=0,x IN []|a,a>total)", false, false, true},
		{"shadowed_item", "reduce(a=0,total IN [7]|a+total)", false, false, int64(7)},
		{"warm_append", "reduce(warmAccumulator=[],x IN [1]|warmAccumulator+[total])", true, true, []int64{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0})"})
			const held = "MERGE(key:Doc{id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
			for _, q := range []string{held, "MATCH(n:Counted) SET n.score=5", "COMMIT"} {
				_, err := peer.Execute(ctx, q, nil)
				require.NoError(t, err)
			}
			_, err := writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			var warm *reduceAppendPlan
			var warmKey string
			if tc.warm {
				var call functionCallFacts
				require.True(t, inspectFunctionCall(strings.Clone(tc.rhs), qualifiedFunctionCall, "", &call))
				form, ok := parseReduceForm(call.name, call.inner)
				require.True(t, ok)
				warm = form.appendPlan(ctx)
				require.NotNil(t, warm)
				warmKey = form.accumulator + "\x00" + form.step
			}
			_, actionErr := writer.Execute(ctx, "MATCH(n:Counted) WHERE n.score>2 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy="+tc.rhs, nil)
			_, commitErr := writer.Execute(ctx, "COMMIT", nil)
			durable, readErr := setup.Execute(ctx, "MATCH(n:Counted),(m:Doc{id:'m'}),(key:Doc{id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
			t.Logf("action=%v commit=%v read=%v durable=%v", actionErr, commitErr, readErr, durable)
			require.NoError(t, readErr)
			if tc.warm {
				plan, found := reduceAppendPlans.get(warmKey)
				require.True(t, found)
				require.Same(t, warm, plan, "actual query must use the existing plan from different source backing")
			}
			if !tc.used {
				require.NoError(t, actionErr)
				require.NoError(t, commitErr)
				require.Equal(t, [][]any{{int64(5), tc.fresh, int64(2)}}, durable.Rows)
				return
			}
			if actionErr != nil {
				require.ErrorIs(t, actionErr, storage.ErrConflict)
				require.Error(t, commitErr)
				require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, durable.Rows)
				return
			}
			if commitErr != nil {
				require.ErrorIs(t, commitErr, storage.ErrConflict)
				require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, durable.Rows)
				return
			}
			require.Equal(t, [][]any{{int64(5), tc.fresh, int64(2)}}, durable.Rows)
		})
	}
}
