package cypher

import (
	"context"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// impliedBound is one side of the range a WHERE clause leaves possible for a
// property: every row the clause keeps has a value at or beyond it.
type impliedBound struct {
	value     interface{}
	inclusive bool
	set       bool
}

// impliedRange is what a WHERE clause says about the range of one property's
// values, read once: a row whose value falls outside the range can't satisfy
// the clause. A comparison of the property with a number or string literal or
// parameter bounds it (n.t > $last, 5 <= n.t < 9, n.t = 'x'); AND keeps the
// tightest bound, and OR the loosest, present on every side, so the keyset
// predicate n.t > $t OR (n.t = $t AND n.id > $id) gives n.t >= $t. Anything
// else (NOT, XOR, functions, other properties) bounds nothing. The bounds
// only let an ordered index scan skip values that can't match
// (VisitPropertyIndexGroupsInRange); the caller still evaluates where on
// every row (#939).
type impliedRange struct {
	alternatives []impliedRange // of an OR
	conjuncts    []impliedRange // of an AND
	comparisons  []rangeSeekTerm
	nullTest     string // the parameter of an alternative that is $p IS NULL
}

func readImpliedRange(ctx context.Context, variable, property, expression string) (read impliedRange) {
	expression = unwrapOuterParens(strings.TrimSpace(expression))
	if expression == "" {
		return read
	}
	if disjuncts := splitTopLevelOrTerms(expression); len(disjuncts) > 1 {
		for _, disjunct := range disjuncts {
			alternative := readImpliedRange(ctx, variable, property, disjunct)
			alternative.nullTest = parameterNullTest(disjunct)
			read.alternatives = append(read.alternatives, alternative)
		}
		return read
	}
	if conjuncts := splitTopLevelAndConjuncts(ctx, expression); len(conjuncts) > 1 {
		for _, conjunct := range conjuncts {
			read.conjuncts = append(read.conjuncts, readImpliedRange(ctx, variable, property, conjunct))
		}
		return read
	}
	for _, term := range readRangeSeekTerms(ctx, variable, expression) {
		if term.property == property {
			read.comparisons = append(read.comparisons, term)
		}
	}
	return read
}

// propertyBounds are the bounds under params.
func (r *impliedRange) propertyBounds(params map[string]interface{}) storage.PropertyIndexBounds {
	lower, upper := r.bounds(params)
	return storage.PropertyIndexBounds{
		Lower: lower.value, HasLower: lower.set, LowerInclusive: lower.inclusive,
		Upper: upper.value, HasUpper: upper.set, UpperInclusive: upper.inclusive,
	}
}

func (r *impliedRange) bounds(params map[string]interface{}) (lower, upper impliedBound) {
	hasPossible := false
	for index := range r.alternatives {
		alternative := &r.alternatives[index]
		// $p IS NULL is constant for this statement. A missing parameter is left
		// to normal expression evaluation and cannot narrow the index scan.
		if alternative.nullTest != "" {
			if value, exists := params[alternative.nullTest]; exists {
				if value == nil {
					return impliedBound{}, impliedBound{}
				}
				continue
			}
		}
		alternativeLower, alternativeUpper := alternative.bounds(params)
		if !hasPossible {
			lower, upper = alternativeLower, alternativeUpper
			hasPossible = true
			continue
		}
		lower = looserBound(lower, alternativeLower, false)
		upper = looserBound(upper, alternativeUpper, true)
	}
	for index := range r.conjuncts {
		conjunctLower, conjunctUpper := r.conjuncts[index].bounds(params)
		lower = tighterBound(lower, conjunctLower, false)
		upper = tighterBound(upper, conjunctUpper, true)
	}
	for _, term := range r.comparisons {
		value, resolved := term.operand.value(params)
		if !resolved || !seekableBoundValue(value) {
			continue
		}
		bound := impliedBound{value: value, inclusive: term.operator != ">" && term.operator != "<", set: true}
		switch term.operator {
		case ">", ">=":
			lower = tighterBound(lower, bound, false)
		case "<", "<=":
			upper = tighterBound(upper, bound, true)
		case "=":
			lower = tighterBound(lower, bound, false)
			upper = tighterBound(upper, bound, true)
		}
	}
	return lower, upper
}

// parameterNullTest is the parameter of an expression that is $p IS NULL and
// nothing else, or "".
func parameterNullTest(expression string) string {
	parts := strings.Fields(unwrapOuterParens(strings.TrimSpace(expression)))
	if len(parts) != 3 || !strings.HasPrefix(parts[0], "$") || !strings.EqualFold(parts[1], "IS") || !strings.EqualFold(parts[2], "NULL") {
		return ""
	}
	return strings.TrimPrefix(parts[0], "$")
}

// seekableBoundValue reports whether value can bound an index range: a
// string or a number other than NaN.
func seekableBoundValue(value interface{}) bool {
	if _, text := value.(string); text {
		return true
	}
	number, numeric := valueconvert.NumericFloat64(value)
	return numeric && !math.IsNaN(number)
}

// compareBoundValues orders two bound values; comparable is false for a
// string against a number.
func compareBoundValues(left, right interface{}) (order int, comparable bool) {
	leftString, leftIsString := left.(string)
	rightString, rightIsString := right.(string)
	if leftIsString || rightIsString {
		if !leftIsString || !rightIsString {
			return 0, false
		}
		return strings.Compare(leftString, rightString), true
	}
	return compareCypherNumbersExactly(left, right)
}

// tighterBound is the bound both a and b imply: the larger lower bound or the
// smaller upper bound. Either is sound when they can't be compared.
func tighterBound(a, b impliedBound, upper bool) impliedBound {
	if !a.set {
		return b
	}
	if !b.set {
		return a
	}
	order, comparable := compareBoundValues(a.value, b.value)
	if !comparable {
		return a
	}
	if upper {
		order = -order
	}
	switch {
	case order > 0:
		return a
	case order < 0:
		return b
	}
	a.inclusive = a.inclusive && b.inclusive
	return a
}

// looserBound is the bound that holds when either a or b does: the smaller
// lower bound or the larger upper bound, and none when either side has none.
func looserBound(a, b impliedBound, upper bool) impliedBound {
	if !a.set || !b.set {
		return impliedBound{}
	}
	order, comparable := compareBoundValues(a.value, b.value)
	if !comparable {
		return impliedBound{}
	}
	if upper {
		order = -order
	}
	switch {
	case order < 0:
		return a
	case order > 0:
		return b
	}
	a.inclusive = a.inclusive || b.inclusive
	return a
}
