package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// reduceForm is a call written with reduce's own syntax:
// reduce(accumulator = initial, variable IN list | step) and Cypher 25's
// allReduce(accumulator = initial, variable IN list | step, predicate). The
// accumulator and variable are bound inside step and predicate, shadowing
// the scope. Every evaluator and check reads the form with parseReduceForm.
type reduceForm struct {
	accumulator, initial, variable, list, step, predicate string
	all                                                   bool
}

// isReduceFormFunction reports reduce and allReduce, case-insensitively,
// without allocating: every call name the checks scan passes through it.
func isReduceFormFunction(name string) bool {
	return strings.EqualFold(name, "reduce") || strings.EqualFold(name, "allReduce")
}

// parseReduceForm reads the arguments of a reduce or allReduce call; ok is
// false when they don't have the function's form (allReduce takes a
// predicate, reduce doesn't).
func parseReduceForm(function, arguments string) (reduceForm, bool) {
	form := reduceForm{all: equalFoldASCII(function, "allreduce")}
	var buffer [3]string
	parts := appendTopLevelComma(buffer[:0], arguments)
	if want := map[bool]int{false: 2, true: 3}[form.all]; len(parts) != want {
		return form, false
	}
	assignment := strings.TrimSpace(parts[0])
	accumulator, ok := cyphertext.ScanIdentifier(assignment, 0)
	if !ok {
		return form, false
	}
	equals := skipSpaces(assignment, accumulator.End)
	if equals >= len(assignment) || assignment[equals] != '=' {
		return form, false
	}
	form.accumulator, form.initial = accumulator.Value, strings.TrimSpace(assignment[equals+1:])
	iteration := strings.TrimSpace(parts[1])
	variable, ok := cyphertext.ScanIdentifier(iteration, 0)
	if !ok {
		return form, false
	}
	rest := strings.TrimLeftFunc(iteration[variable.End:], cyphertext.IsWhitespace)
	if !startsWithKeywordFold(rest, "IN") {
		return form, false
	}
	rest = rest[len("IN"):]
	pipe := rowTopLevelPipeIndex(rest)
	if pipe < 0 {
		return form, false
	}
	form.variable, form.list, form.step = variable.Value, strings.TrimSpace(rest[:pipe]), strings.TrimSpace(rest[pipe+1:])
	if form.initial == "" || form.list == "" || form.step == "" {
		return form, false
	}
	if form.all {
		form.predicate = parts[2]
	}
	return form, true
}

// reduceAppendPlan is a step of the form accumulator + t1 + … + tn (every
// operator +, the accumulator leftmost): while the accumulator is a list,
// the step's value is the list with each operand's value appended
// (appendListOperand), or null when one is null, so the fold can append
// the operands to a list it owns instead of copying the whole accumulator
// at every step, which made reduce quadratic in the list it builds.
//
// The owned list is shared with nothing, from the fold's start to its
// result: no operand names the accumulator (a step like a + [x] + [a]
// would keep a view of the list the fold goes on appending to, so it has
// no plan), the predicate's value is read as a truth value and dropped,
// and the result is handed over as a list of its own length
// (runReduceForm).
type reduceAppendPlan struct {
	// ownedStep is the step window in the independently owned cache key.
	// Terms and bound texts borrow this backing, never a caller's source.
	ownedStep string
	terms     []string // t1 … tn
	// bound are the texts of the step's sums: a row binding of the same name
	// would answer one of them instead (bound), so the plan is not used then.
	bound []string
}

// reduceAppendPlans caches each step's plan; nil when the step has none.
var reduceAppendPlans = newBoundedCache[string, *reduceAppendPlan](1024, boundedCacheStringShardIndex)

// reduceAppendDisabled turns the plans off, so that every step is
// evaluated whole. Tests use it to compare the two.
var reduceAppendDisabled atomic.Bool

// appendPlan returns the step's plan, read from the row compiler's shape of
// the step so that it splits the step as every evaluator does; nil when
// the step isn't such a sum.
func (form reduceForm) appendPlan(ctx context.Context) *reduceAppendPlan {
	key := form.accumulator + "\x00" + form.step
	if plan, cached := reduceAppendPlans.get(key); cached {
		return plan
	}
	ownedStep := key[len(form.accumulator)+1:]
	var plan *reduceAppendPlan
	var node rowValueNode
	// A CASE is the one form that holds a + outside brackets, which the
	// arithmetic split doesn't skip; a step with one has no plan.
	if !containsIdentifierToken(strings.ToLower(form.step), "case") {
		compiler := rowValueCompiler{}
		node, _ = compiler.compile(ctx, expressionPart(ownedStep))
	}
	var terms, texts []string
	for node != nil {
		node = rowValueShape(node)
		if bound, ok := node.(*rowBoundNode); ok {
			texts = append(texts, bound.text)
			node = bound.inner
			continue
		}
		sum, ok := node.(*rowArithmeticNode)
		if !ok || sum.operator != '+' || sum.rightText == "" {
			break
		}
		terms = append(terms, sum.rightText)
		if sum.leftText == form.accumulator {
			for i, j := 0, len(terms)-1; i < j; i, j = i+1, j-1 {
				terms[i], terms[j] = terms[j], terms[i]
			}
			if !termsNameAccumulator(terms, form.accumulator) {
				plan = &reduceAppendPlan{ownedStep: ownedStep, terms: terms, bound: texts}
			}
			break
		}
		node = sum.left
	}
	// An interrupted value compilation cannot prove the absence of an
	// append plan. Let a future, uncanceled invocation decide.
	if ctx.Err() != nil {
		return nil
	}
	reduceAppendPlans.put(key, plan)
	return plan
}

// termsNameAccumulator reports whether an operand refers to the accumulator,
// as a name (referencesVariable) or quoted (`a`): such an operand can keep
// the accumulator's value.
func termsNameAccumulator(terms []string, accumulator string) bool {
	for _, term := range terms {
		if referencesVariable(term, accumulator) || strings.Contains(term, "`"+accumulator+"`") {
			return true
		}
	}
	return false
}

// usable reports whether the plan applies in a scope: none of the step's
// sums is a name the scope binds.
func (plan *reduceAppendPlan) usable(scope map[string]interface{}) bool {
	if plan == nil || reduceAppendDisabled.Load() {
		return false
	}
	for _, text := range plan.bound {
		if _, bound := scope[text]; bound {
			return false
		}
	}
	return true
}

// reduceAppender evaluates a plan's operands: term evaluates operand index
// with the accumulator and the item bound, as step evaluates the step.
type reduceAppender struct {
	plan *reduceAppendPlan
	term func(index int, accumulator, item interface{}) (interface{}, error)
}

// runReduceForm evaluates a reduce form over items: step folds each item
// into the accumulator; for allReduce, predicate is evaluated after each
// step, and the result is false when it is false once, else null when it
// is null once, else true (an empty list is true). The callbacks get the
// accumulator and the item to bind. With an appender, a step folding into
// a list appends its operands to a list the fold owns; the accumulator
// bound for the operands and the predicate is that list capped at its
// length, so nothing else appends into it, and the result is a copy of its
// own length (reduceAppendPlan).
func runReduceForm(form reduceForm, accumulator interface{}, items []interface{},
	step func(accumulator, item interface{}) (interface{}, error),
	predicate func(accumulator, item interface{}) (interface{}, error),
	appender *reduceAppender) (interface{}, error) {
	return runReduceItems(form, accumulator, rowListCursor{items: items}, step, predicate, appender, nil)
}

func runReduceItems(form reduceForm, accumulator interface{}, items rowListCursor,
	step func(accumulator, item interface{}) (interface{}, error),
	predicate func(accumulator, item interface{}) (interface{}, error),
	appender *reduceAppender, budget *rangeResultBudget) (answer interface{}, failure error) {
	var frame *listExpressionMemory
	if budget != nil {
		frame = budget.frame
		if err := budget.holdValue(accumulator); err != nil {
			return nil, err
		}
		defer func() {
			if failure == nil {
				if err := budget.holdValue(accumulator); err != nil {
					answer, failure = nil, err
				}
			}
		}()
	}
	mark := frame.mark()
	defer frame.release(mark)
	var result interface{} = true
	var owned, operands []interface{}
	if appender != nil {
		operands = make([]interface{}, len(appender.plan.terms))
	}
	for item, ok := items.next(); ok; item, ok = items.next() {
		var err error
		if list, isList := accumulator.([]interface{}); isList && appender != nil {
			// Every operand is evaluated, as the sum evaluates them, before
			// they are appended.
			for index := range operands {
				if operands[index], err = appender.term(index, accumulator, item); err != nil {
					return nil, err
				}
			}
			if owned == nil || len(list) != len(owned) || (len(list) > 0 && &list[0] != &owned[0]) {
				capacity := 2*len(list) + 8
				var copyBytes int64
				if budget != nil {
					var err error
					copyBytes, err = budget.copyBudget(list, capacity)
					if err != nil {
						return nil, err
					}
				}
				owned = append(make([]interface{}, 0, capacity), list...)
				if budget != nil {
					if err := budget.hold(copyBytes, copyBytes); err != nil {
						return nil, err
					}
					budget.spare = int64(capacity-len(list)) * valueSlotBytes
				}
			}
			frame.release(mark)
			accumulator = nil
			for _, operand := range operands {
				if operand == nil {
					owned = nil
					break
				}
				if budget != nil {
					if err := budget.addValue(operand, true); err != nil {
						return nil, err
					}
				}
				owned = appendListOperand(owned, operand)
				if budget != nil {
					if err := budget.resizeSpare(owned); err != nil {
						return nil, err
					}
				}
			}
			if owned != nil {
				accumulator = owned[:len(owned):len(owned)]
			}
		} else {
			accumulator, err = step(accumulator, item)
			if err != nil {
				return nil, err
			}
			frame.release(mark)
			if budget != nil {
				if err := budget.holdValue(accumulator); err != nil {
					return nil, err
				}
			}
		}
		if !form.all {
			continue
		}
		holds, err := predicate(accumulator, item)
		if err != nil {
			return nil, err
		}
		switch typed := holds.(type) {
		case nil:
			result = nil
		case bool:
			if !typed {
				return false, nil
			}
		default:
			// A parameter predicate is checked with the statement, as Neo4j
			// types parameters; any other value fails when it is met.
			if parameter := strings.TrimSpace(form.predicate); parameter[0] == '$' && simpleSemanticIdentifier(parameter[1:]) != "" {
				operand := staticParameterOperand(holds)
				operand.parameter = parameter[1:]
				return nil, operandMismatch(operand, "Boolean")
			}
			return nil, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
				localization.CypherCorePredicateNotBoolean(neo4jValueRepr(holds)))
		}
	}
	if form.all {
		return result, nil
	}
	// The fold's list goes to its next owner (a row, a list, a property) as a
	// list of its own length: no spare capacity of the fold's list stays
	// live behind it.
	if list, isList := accumulator.([]interface{}); isList && owned != nil && len(list) == len(owned) &&
		(len(list) == 0 || &list[0] == &owned[0]) && cap(owned) > len(owned) {

		if budget != nil {
			extra := int64(valueSlotBytes+sliceHeaderBytes) + int64(len(owned))*valueSlotBytes
			if err := budget.hold(budget.bytes+extra, budget.own); err != nil {
				return nil, err
			}
		}
		accumulator = append(make([]interface{}, 0, len(owned)), owned...)
		owned = accumulator.([]interface{})
	}
	if list, ok := accumulator.([]interface{}); budget != nil && appender != nil && owned != nil && ok {
		budget.noteList(list)
	}
	return accumulator, nil
}
