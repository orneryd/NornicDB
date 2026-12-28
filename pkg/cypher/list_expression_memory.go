package cypher

import (
	"context"
	"strings"
)

// listExpressionMemory holds temporary lists until their outer expression hands
// its answer to a row or group. Sibling operands stay live together. A loop can
// discard its step's temporaries once it has accounted for the retained value.
type listExpressionMemory struct{ budgets []*rangeResultBudget }
type listExpressionMemoryKey struct{}

func beginListExpression(ctx context.Context) (context.Context, func()) {
	if memoryScopeFromContext(ctx) == nil || ctx.Value(listExpressionMemoryKey{}) != nil {
		return ctx, nil
	}
	frame := &listExpressionMemory{}
	return context.WithValue(ctx, listExpressionMemoryKey{}, frame), func() { frame.release(0) }
}

// beginConditionLists is beginListExpression for a condition, whose answer is yes or no and
// keeps no list. So its lists go back after each row also within the frame of an expression
// around it, for example of a map with a COUNT in it.
func beginConditionLists(ctx context.Context) (context.Context, func()) {
	if frame, _ := ctx.Value(listExpressionMemoryKey{}).(*listExpressionMemory); frame != nil {
		mark := frame.mark()
		return ctx, func() { frame.release(mark) }
	}
	return beginListExpression(ctx)
}

// conditionMakesLists reports whether the text of a condition can have a comprehension, a
// reduce() or a range(), whose lists count (rangeResultBudget), and has no query in it. It
// may say yes to others. A query inside a condition gives back what it took by a mark of
// its own (countNodeLookup), so its lists must not be in a frame around it as well.
func conditionMakesLists(condition string) bool {
	return (strings.ContainsAny(condition, "[\\`") || containsFold(condition, "range") || containsFold(condition, "reduce")) &&
		(!mayContainSubqueryExpression(condition) || len(findSubqueryExpressions(condition)) == 0) // the name discount has a COUNT in it
}

func (f *listExpressionMemory) mark() int {
	if f == nil {
		return 0
	}
	return len(f.budgets)
}
func (f *listExpressionMemory) release(mark int) {
	if f == nil {
		return
	}
	for _, b := range f.budgets[mark:] {
		b.close()
	}
	clear(f.budgets[mark:])
	f.budgets = f.budgets[:mark]
}
