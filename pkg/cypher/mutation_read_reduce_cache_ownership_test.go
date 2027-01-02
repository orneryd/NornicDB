package cypher

import (
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var mutationReduceOwnershipSequence atomic.Uint64

func TestMutationReadReduceGlobalPlanOwnsItsBacking(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 4 << 20})
	owner := &mutationReadUseOwner{}
	owner.programMemory.memory.scope = &tracker.root
	defer owner.close()
	// A unique lexical accumulator gives this test its own cold key without
	// clearing or changing the policy of the shared bounded planner cache.
	accumulator := fmt.Sprintf("observerRetainedReduce%d", mutationReduceOwnershipSequence.Add(1))
	expression := "reduce(" + accumulator + "=[]" + strings.Repeat(" ", 1<<20) + ",x IN []|" + accumulator + "+[x])"
	form, parsed := parseReduceForm("reduce", expression[len("reduce("):len(expression)-1])
	require.True(t, parsed)
	cacheKey := form.accumulator + "\x00" + form.step
	_, cached := reduceAppendPlans.get(cacheKey)
	require.False(t, cached, "test requires a cold unique canonical append-plan key")

	ctx := withExpressionFailureSlot(t.Context())
	row := pipelineRow{rowStatementContextKey: ctx}
	bindRowExpressionOrigin(row, 0)
	program := (mutationReadUseFrame{owner: owner}).valueProgram(ctx, expression)
	require.NotNil(t, program)
	require.NoError(t, owner.failure)
	var ownedExpression string
	for key, candidate := range owner.programs.programs {
		if candidate == program {
			ownedExpression = key
		}
	}
	require.Equal(t, expression, ownedExpression)
	_, borrowedCaller := borrowedExpressionOffset(expression, ownedExpression)
	require.False(t, borrowedCaller, "the observer really owns an independent source buffer")
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "reduce-cache")
	executor := NewStorageExecutor(store)
	value, found, err := program.root.eval(ctx, executor, row, nil)
	require.NoError(t, err)
	require.NoError(t, getExpressionFailure(ctx))
	require.True(t, found)
	require.Equal(t, []any{}, value)
	plan, cached := reduceAppendPlans.get(cacheKey)
	require.True(t, cached)
	require.NotNil(t, plan)
	require.NotEmpty(t, plan.terms)
	require.NotEmpty(t, plan.bound)
	borrowedTerms, borrowedBounds := 0, 0
	for _, term := range plan.terms {
		if _, borrowed := borrowedExpressionOffset(ownedExpression, term); borrowed {
			borrowedTerms++
		}
	}
	for _, text := range plan.bound {
		if _, borrowed := borrowedExpressionOffset(ownedExpression, text); borrowed {
			borrowedBounds++
		}
	}
	program, row = nil, nil
	owner.close()
	t.Logf("owned_expression_bytes=%d cached_terms=%d cached_bounds=%d external_borrow_terms=%d external_borrow_bounds=%d resident_after_close=%d used_after_close=%d", len(ownedExpression), len(plan.terms), len(plan.bound), borrowedTerms, borrowedBounds, tracker.statementResident.Load(), tracker.used.Load())
	require.Empty(t, owner.programs.programs)
	require.Zero(t, tracker.statementResident.Load())
	require.Zero(t, tracker.used.Load())
	// Physical byte windows establish backing ownership, never semantic
	// provenance. This is not a heap/RSS or transient-compiler measurement.
	require.Zero(t, borrowedTerms, "a global append plan outlives the refunded observer expression")
	require.Zero(t, borrowedBounds, "global bound-expression strings need the planner's own backing")
}
