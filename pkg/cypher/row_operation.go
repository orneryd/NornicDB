package cypher

import (
	"context"
	"strings"
)

// rowOperationKind is the kind of an expression's outermost operator.
type rowOperationKind uint8

const (
	// rowNoOperation is an expression without an operator outside of delimiters and
	// calls, but for a leading sign and property accesses.
	rowNoOperation rowOperationKind = iota
	rowLogicalOperation
	rowComparisonOperation
	rowNullTestOperation
	rowMembershipOperation
	rowStringOperation
	rowSubscriptOperation
	rowArithmeticOperation
	// rowTextOperation is an operator that only the evaluator of the text knows: a
	// regular expression, a test of a type or of a normal form, a power.
	rowTextOperation
)

// rowOperation is an expression's outermost operator with its operands.
type rowOperation struct {
	kind       rowOperationKind
	logical    logicalPlan
	comparison comparisonChainScan
	// left and right are the operands of the other operators: the tested value of a null
	// test, the receiver and the key of a subscript.
	left, right string
	negated     bool // NOT IN, IS NOT NULL
	operator    byte // of an arithmetic operation
	match       func(string, string) bool
}

// splitRowOperation takes expression apart at its outermost operator, in the order of
// precedence of the row evaluator. It is the one owner of that order for programs
// compiled of an expression (rowValueCompiler.compileValue) and for what they read of a node
// (parsePipelineNodePredicateProperties). The operands of a logical operator are appended
// to buffer.
func splitRowOperation(ctx context.Context, expression string, buffer []string) rowOperation {
	if plan := planLogicalExpression(expression, buffer); plan.kind != logicalNone {
		return rowOperation{kind: rowLogicalOperation, logical: plan}
	}
	if _, _, regex := splitByOperatorOutsideCase(expression, "=~", false, true); regex {
		return rowOperation{kind: rowTextOperation}
	}
	if scan, comparison := scanComparisonChain(expression); comparison {
		return rowOperation{kind: rowComparisonOperation, comparison: scan}
	}
	if _, _, _, typeTest, _ := splitTypePredicate(expression); typeTest {
		return rowOperation{kind: rowTextOperation}
	}
	if _, _, _, normalForm := splitNormalizationPredicate(expression); normalForm {
		return rowOperation{kind: rowTextOperation}
	}
	for _, test := range [...]struct {
		keyword string
		negated bool
	}{{"IS NOT NULL", true}, {"IS NULL", false}} {
		if operand, nullTest := nullPredicateOperand(ctx, expression, test.keyword); nullTest {
			return rowOperation{kind: rowNullTestOperation, left: operand, negated: test.negated}
		}
	}
	for _, membership := range [...]struct {
		operator string
		negated  bool
	}{{" NOT IN ", true}, {" IN ", false}} {
		if left, right, ok := splitByOperatorOutsideCase(expression, membership.operator, true, true); ok {
			return rowOperation{kind: rowMembershipOperation, left: left, right: right, negated: membership.negated}
		}
	}
	for _, predicate := range [...]struct {
		operator string
		match    func(string, string) bool
	}{{" STARTS WITH ", strings.HasPrefix}, {" ENDS WITH ", strings.HasSuffix}, {" CONTAINS ", strings.Contains}} {
		if left, right, ok := splitByOperatorOutsideCase(expression, predicate.operator, true, true); ok {
			return rowOperation{kind: rowStringOperation, left: left, right: right, match: predicate.match}
		}
	}
	if open := rowSubscriptStart(expression); open > 0 {
		return rowOperation{kind: rowSubscriptOperation, left: expression[:open], right: strings.TrimSpace(expression[open+1 : len(expression)-1])}
	}
	for _, tier := range [...]string{"+-", "*/%"} {
		if left, right, operator, ok := splitRowArithmeticTier(expression, tier); ok {
			return rowOperation{kind: rowArithmeticOperation, left: left, right: right, operator: operator}
		}
	}
	if _, _, _, power := splitRowArithmeticTier(expression, "^"); power {
		return rowOperation{kind: rowTextOperation}
	}
	return rowOperation{}
}
