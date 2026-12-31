package cypher

import (
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// canPushLabelPredicate preserves mutation dependencies when rejected
// candidates can affect a write, for example in a COUNT subquery.
func canPushLabelPredicate(ctx context.Context, store storage.Engine) bool {
	wrapper, native := nativeTransactionView(store)
	if !native || !wrapper.tx.MutationReadsTracked() {
		return true
	}
	scope := storage.MutationReadScopeOf(ctx)
	return scope != nil && (scope.After || scope.Candidates && !scope.Weighs)
}

// labelScanPredicateKeys identifies predicates that only read ordinary stored
// properties and bound scalar values. Storage may evaluate the hint more than
// once, so predicates that can draw a new value or observe graph state stay
// with the row evaluator.
func labelScanPredicateKeys(ctx context.Context, variable, where string) []string {
	plan := planRowPredicate(where)
	if plan == nil || !plan.complete || variable == "" {
		return nil
	}
	params := getParamsFromContext(ctx)
	var keys []string
	operandOK := func(operand *rowOperand) bool {
		if operand.compiled != nil {
			return false
		}
		switch operand.kind {
		case rowOperandLiteral:
			return labelScanScalar(operand.literal)
		case rowOperandParameter:
			value, ok := params[operand.variable[1:]]
			return ok && labelScanScalar(value)
		case rowOperandPropertyChain:
			if operand.variable != variable || !operand.directProperty || computedNodeProperty(operand.chain) {
				return false
			}
			keys = append(keys, operand.chain)
			return true
		default:
			return false
		}
	}
	var canProject func(*rowPredicatePart) bool
	canProject = func(part *rowPredicatePart) bool {
		switch part.kind {
		case rowPredicateComparison, rowPredicateString:
			return operandOK(&part.left) && operandOK(&part.right)
		case rowPredicateIsNull, rowPredicateIsNotNull:
			return operandOK(&part.left)
		case rowPredicateAnd, rowPredicateOr, rowPredicateNot:
			for i := range part.parts {
				if !canProject(&part.parts[i]) {
					return false
				}
			}
			return true
		default:
			return false
		}
	}
	if !canProject(&plan.root) || len(keys) == 0 {
		return nil
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

func labelScanScalar(value interface{}) bool {
	switch value.(type) {
	case nil, string, bool:
		return true
	}
	_, numeric := strictNumericValue(value)
	return numeric
}
