package cypher

import "context"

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
