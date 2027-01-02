package cypher

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

var profileReduceOccurrenceSequence atomic.Uint64

func TestProfileReduceChildOccurrenceParity(t *testing.T) {
	const count = "COUNT { RETURN 1 UNION ALL RETURN 1 }"
	forEachParser(t, func(t *testing.T) {
		for _, tc := range []struct {
			name, expression string
			value            any
			occurrences      int
			appendPlan       bool
		}{
			{"initial_and_step", "reduce($ACC=" + count + ",x IN [1]|$ACC+" + count + ")", int64(4), 2, false},
			{"list_and_step", "reduce($ACC=0,x IN [" + count + "]|$ACC+" + count + ")", int64(2), 2, false},
			{"allreduce_step_and_predicate", "allReduce($ACC=0,x IN [1]|$ACC+" + count + ",$ACC>=" + count + ")", true, 2, false},
			{"append_equal_terms", "reduce($ACC=[],x IN [1]|$ACC+[" + count + "]+[" + count + "])", []any{int64(2), int64(2)}, 2, true},
			{"nested_reduce", "reduce($ACC=0,x IN [1]|$ACC+reduce($INNER=" + count + ",y IN [1]|$INNER+" + count + "))", int64(4), 2, false},
			{"initial_before_local_binding", "reduce($ACC=" + count + ",x IN []|$ACC)", int64(2), 1, false},
			{"list_before_local_binding", "reduce($ACC=0,total IN [" + count + "]|$ACC+total)", int64(2), 1, false},
			{"empty_unused_step", "reduce($ACC=7,x IN []|$ACC+" + count + ")", int64(7), 0, false},
			{"empty_unused_predicate", "allReduce($ACC=0,x IN []|$ACC,$ACC>" + count + ")", true, 0, false},
		} {
			for _, programs := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/programs=%t", tc.name, programs), func(t *testing.T) {
					previous := rowValueProgramsDisabled.Swap(!programs)
					t.Cleanup(func() { rowValueProgramsDisabled.Store(previous) })
					id := profileReduceOccurrenceSequence.Add(1)
					expression := strings.NewReplacer("$ACC", fmt.Sprintf("profileReduceAcc%d", id), "$INNER", fmt.Sprintf("profileReduceInner%d", id)).Replace(tc.expression)
					query := "RETURN " + expression + " AS value"
					exec, ctx := newProfileRuntimeTestExecutor(t, "CREATE (:Seed)")
					var call functionCallFacts
					require.True(t, inspectFunctionCall(expression, qualifiedFunctionCall, "", &call))
					form, ok := parseReduceForm(call.name, call.inner)
					require.True(t, ok)
					key := form.accumulator + "\x00" + form.step
					_, cached := reduceAppendPlans.get(key)
					require.False(t, cached, "unique accumulator must start with a cold canonical plan key")
					var coldPlan *reduceAppendPlan
					for _, round := range []string{"cold", "warm"} {
						// Each invocation has independently allocated source bytes.
						current := strings.Clone("PROFILE " + query)
						result, err := exec.Execute(ctx, current, nil)
						require.NoError(t, err, round)
						require.Equal(t, [][]any{{tc.value}}, result.Rows, round)
						plan := executionPlanFromResult(t, result)
						unions := profileScalarUnionOperators(plan)
						require.Len(t, unions, tc.occurrences, "%s: %s", round, formatPlan(plan))
						for _, union := range unions {
							require.True(t, union.RowsObserved, round)
							require.Equal(t, int64(1), union.Arguments["executions"], round)
							require.Equal(t, int64(2), union.ActualRows, round)
						}
						if tc.appendPlan {
							cachedPlan, found := reduceAppendPlans.get(key)
							require.True(t, found)
							require.NotNil(t, cachedPlan)
							if round == "cold" {
								coldPlan = cachedPlan
							} else {
								require.Same(t, coldPlan, cachedPlan, "warm execution must retain the actual cold append plan")
								for _, term := range cachedPlan.terms {
									_, borrowed := borrowedExpressionOffset(current, term)
									require.False(t, borrowed, "cached term backing differs from the current invocation")
								}
							}
						}
					}
					ordinary, err := exec.Execute(ctx, strings.Clone(query), nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{tc.value}}, ordinary.Rows)
				})
			}
		}
	})
}
