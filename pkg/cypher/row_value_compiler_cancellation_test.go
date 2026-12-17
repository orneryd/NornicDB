package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-325. A completed program may finish before the deadline. Otherwise
// Execute must stop with the caller's deadline, including on a cache retry.
func TestParameterizedAdditionCancellation(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "addition_cancel"))
		param := fmt.Sprintf("part_%d", usePreparationProbeID.Add(1))
		const count = 723
		query := "RETURN " + strings.TrimSuffix(strings.Repeat("$"+param+" + ", count), " + ") + " AS v"
		params := map[string]any{param: "secret"}
		want := [][]any{{strings.Repeat("secret", count)}}
		for i := 0; i < 4; i++ {
			const deadline = 20 * time.Millisecond
			result, err := executeWithinCancellationBudget(t, exec, query, params, deadline)
			if err != nil {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			} else {
				require.Equal(t, want, result.Rows)
			}
		}
		result, err := exec.Execute(t.Context(), query, params)
		require.NoError(t, err)
		require.Equal(t, want, result.Rows)
	})
}

func TestCanceledCompilerDoesNotCacheMissingAppendPlan(t *testing.T) {
	name := fmt.Sprintf("acc_%d", usePreparationProbeID.Add(1))
	form := reduceForm{accumulator: name, step: name + " + item + item"}
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx := &usePreparationCancelContext{Context: parent, cancel: cancel, owner: ".(*rowValueCompiler).compile"}
	require.Nil(t, form.appendPlan(ctx))
	require.True(t, ctx.reached)
	_, found := reduceAppendPlans.get(name + "\x00" + form.step)
	require.False(t, found)
	plan := form.appendPlan(t.Context())
	require.NotNil(t, plan)
	require.Equal(t, []string{"item", "item"}, plan.terms)
}
