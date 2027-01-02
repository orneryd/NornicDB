package cypher

import (
	"context"
	"fmt"
)

// evaluateRowReduce evaluates reduce and allReduce (parseReduceForm) for a
// row, every part evaluated by evaluate (the row evaluator, or the context
// evaluator for a reduce whose expressions hold subqueries); resolved is false
// when a part can't be evaluated.
func (e *StorageExecutor) evaluateRowReduce(ctx context.Context, function, argument string, values map[string]interface{}, evaluate rowValueEvaluator) (interface{}, bool, error) {
	form, ok := parseReduceForm(function, argument)
	if !ok {
		return nil, false, nil
	}
	// The parser owns each child's exact window in the argument. Bind that
	// window only while it is evaluated, before the loop introduces its local
	// accumulator and item bindings. Empty loops never evaluate their bodies.
	origin := rowExpressionOrigin(values)
	if origin.had {
		read := evaluate
		evaluate = func(ctx context.Context, child string, row map[string]interface{}) (interface{}, bool, error) {
			if saved, bound := bindBorrowedExpressionOrigin(row, argument, child, origin); bound {
				defer restoreRowExpressionOrigin(row, saved)
			}
			return read(ctx, child, row)
		}
	}
	accumulator, resolved, err := evaluate(ctx, form.initial, values)
	if err != nil || !resolved {
		return nil, false, err
	}
	listValue, resolved, err := e.evaluateRowRangeOperand(ctx, form.list, values, evaluate)
	if err != nil || !resolved {
		return nil, false, err
	}
	if listValue == nil {
		return nil, true, nil
	}
	scope := make(map[string]interface{}, len(values)+2)
	for name, value := range values {
		scope[name] = value
	}
	plan := form.appendPlan(ctx)
	return rowReduceLoop(ctx, form, accumulator, listValue, scope,
		func() (interface{}, bool, error) { return evaluate(ctx, form.step, scope) },
		func() (interface{}, bool, error) { return evaluate(ctx, form.predicate, scope) },
		func(index int) (interface{}, bool, error) {
			term := plan.terms[index]
			if origin.had {
				// A warm plan owns different source bytes. Its compiler-issued
				// window supplies the offset; evaluate the corresponding window
				// in this invocation so the same child-origin owner handles it.
				start, owned := borrowedExpressionOffset(plan.ownedStep, term)
				if !owned || start > len(form.step)-len(term) {
					return nil, false, fmt.Errorf("reduce append term has no source extent")
				}
				term = form.step[start : start+len(term)]
			}
			return evaluate(ctx, term, scope)
		}, values)
}

func rowTopLevelPipeIndex(expression string) int {
	return findTopLevelOperator(expression, "|", false, true)
}
