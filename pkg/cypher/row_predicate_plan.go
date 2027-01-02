package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"reflect"
	"slices"
	"strings"
)

// A row predicate plan is a WHERE predicate parsed once per text instead of
// once per row: its top-level AND parts, each either a comparison of two
// simple operands, an IS [NOT] NULL test of one, or text evaluated by
// evaluateRowPredicate. It is a planner over the row evaluator, not a second
// evaluator: operands resolve as evaluateRowExpression resolves them,
// comparisons go through compareCypherPredicateValue with the same null
// rules as evaluateComparisonChain, and a row whose operand the plan can't
// resolve directly (an unbound name) evaluates that part as text.

type rowOperandKind uint8

const (
	rowOperandLiteral rowOperandKind = iota
	rowOperandVariable
	rowOperandParameter
	rowOperandPropertyChain
)

// rowOperand is a simple comparison operand: a literal, a row variable, a
// $parameter (bound in the row as "$name"), or a property chain on a row
// variable (n.a.b).
type rowOperand struct {
	kind           rowOperandKind
	literal        interface{}
	variable       string
	chain          string
	directProperty bool
	compiled       *compiledRowOperand
}

type compiledRowOperand struct {
	left, right rowOperand
	operator    byte
}

type plannedRowValue struct {
	value     interface{}
	integer   int64
	isInteger bool
}

// compiledRowScope holds row bindings. Operand reads receive the statement
// context explicitly so reused scopes cannot retain a different request lifetime.
type compiledRowScope struct {
	executor   *StorageExecutor
	values     map[string]interface{}
	nodes      binding
	rels       relationshipBinding
	parameters map[string]interface{}
}

func (scope compiledRowScope) lookup(name string) (interface{}, bool) {
	if len(name) > 1 && name[0] == '$' {
		if value, ok := scope.parameters[name[1:]]; ok {
			return value, true
		}
	}
	if scope.values != nil {
		if value, ok := scope.values[name]; ok {
			return value, true
		}
	}
	if len(name) > 1 && name[0] == '$' {
		value, ok := scope.parameters[name[1:]]
		return value, ok
	}
	if node, ok := scope.nodes[name]; ok {
		if node == nil {
			return nil, true
		}
		return node, true
	}
	if edge, ok := scope.rels[name]; ok {
		if edge == nil {
			return nil, true
		}
		return edge, true
	}
	return nil, false
}

func (scope compiledRowScope) materialize() map[string]interface{} {
	if scope.nodes == nil && scope.rels == nil && scope.parameters == nil {
		return scope.values
	}
	values := make(map[string]interface{}, len(scope.values)+len(scope.nodes)+len(scope.rels)+len(scope.parameters))
	for name, value := range scope.values {
		values[name] = value
	}
	for name, value := range scope.nodes {
		values[name] = value
	}
	for name, value := range scope.rels {
		values[name] = value
	}
	for name, value := range scope.parameters {
		values["$"+name] = value
	}
	return values
}

func (value plannedRowValue) materialize() interface{} {
	if value.isInteger {
		return value.integer
	}
	return value.value
}

func (operand *rowOperand) evaluate(ctx context.Context, e *StorageExecutor, scope compiledRowScope) (plannedRowValue, bool, error) {
	scope.executor = e
	if operand.compiled == nil {
		value, ok, err := operand.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return plannedRowValue{}, false, err
		}
		if !ok && operand.kind == rowOperandPropertyChain {
			if base, bound := scope.lookup(operand.variable); bound {
				return plannedRowValue{}, false, rowPropertyChainTypeError(base, operand.chain)
			}
		}
		integer, isInteger := cypherIntegerOperand(value)
		return plannedRowValue{value: value, integer: integer, isInteger: isInteger}, ok, nil
	}
	left, leftOK, err := operand.compiled.left.evaluate(ctx, e, scope)
	if err != nil || !leftOK {
		return plannedRowValue{}, leftOK, err
	}
	if operand.compiled.operator == 's' {
		if left.value == nil && !left.isInteger {
			return plannedRowValue{}, true, nil
		}
		integer, ok, err := evaluateCypherSizeInteger(left.materialize())
		return plannedRowValue{integer: integer, isInteger: ok}, ok, err
	}
	right, rightOK, err := operand.compiled.right.evaluate(ctx, e, scope)
	if err != nil || !rightOK {
		return plannedRowValue{}, rightOK, err
	}
	if left.isInteger && right.isInteger {
		result, ok, err := exactIntegerArithmetic(operand.compiled.operator, left.integer, right.integer)
		if err != nil {
			return plannedRowValue{}, false, err
		}
		if ok {
			return plannedRowValue{integer: result, isInteger: true}, true, nil
		}
		if operand.compiled.operator == '/' || operand.compiled.operator == '%' {
			return plannedRowValue{}, false, divisionByZeroError()
		}
	}
	value, ok, err := e.evaluateRowArithmeticValues(operand.compiled.operator, left.materialize(), right.materialize())
	integer, isInteger := cypherIntegerOperand(value)
	return plannedRowValue{value: value, integer: integer, isInteger: isInteger}, ok, err
}

type comparisonEvaluationHandler string

func (handler comparisonEvaluationHandler) evaluate(left, right interface{}) interface{} {
	return compareCypherPredicateValue(left, right, string(handler))
}

type nullEvaluationHandler bool

func (handler nullEvaluationHandler) evaluate(value interface{}) bool {
	return (value != nil) == bool(handler)
}

// A sparse input row can omit a bare binding. IS NULL treats that slot as
// null, but an error or an unresolved compound expression must stop the write.
func (handler nullEvaluationHandler) evaluateOperand(ctx context.Context, text string, value interface{}, ok bool, err error) bool {
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	if !ok {
		if cyphertext.IsIdentifier(text) && getExpressionFailure(ctx) == nil {
			return handler.evaluate(nil)
		}
		recordUnresolvedPredicate(ctx, text)
		return false
	}
	return handler.evaluate(value)
}

// resolveScope returns the operand's value for the row. ok is false when the
// row doesn't bind the operand's variable or parameter; the caller then
// evaluates the part as text, as evaluateRowExpression would resolve it
// further. read is what a property chain reads, so the statement error of a
// deleted receiver is the chain's own (#907); a null test passes the presence
// of the property for the single read its operand is.
func (o *rowOperand) resolveScope(ctx context.Context, scope compiledRowScope, read deletedEntityReadKind) (interface{}, bool, error) {
	switch o.kind {
	case rowOperandLiteral:
		return o.literal, true, nil
	case rowOperandPropertyChain:
		base, bound := scope.lookup(o.variable)
		if !bound {
			return nil, false, nil
		}
		return evaluateRowPropertyChain(ctx, base, o.chain, scope.executor, o.directProperty, read)
	default:
		value, ok := scope.lookup(o.variable)
		return value, ok, nil
	}
}

type rowOperandPolicy uint8

const (
	rowOperandSimple rowOperandPolicy = iota
	rowOperandCompiled
)

// parseRowOperand owns simple leaf classification and optional compiled
// arithmetic/size composition. Both policies retain the same literal namespace.
func parseRowOperand(text string, policy rowOperandPolicy) (rowOperand, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return rowOperand{}, false
	}
	if value, ok := parseLiteralValueFromComputedRow(text); ok {
		switch value.(type) {
		case nil, bool, string, int64, float64:
			return rowOperand{kind: rowOperandLiteral, literal: value}, true
		}
	} else if text[0] == '$' {
		if cyphertext.IsIdentifier(text[1:]) {
			return rowOperand{kind: rowOperandParameter, variable: text}, true
		}
	} else if variable, chain, ok := rowPropertyChainShape(text); ok {
		return rowOperand{kind: rowOperandPropertyChain, variable: variable, chain: chain, directProperty: cyphertext.IsIdentifier(chain)}, true
	} else if cyphertext.IsIdentifier(text) {
		return rowOperand{kind: rowOperandVariable, variable: text}, true
	}
	if policy == rowOperandSimple {
		return rowOperand{}, false
	}
	if inner, enclosed := stripEnclosingExpressionParentheses(text); enclosed {
		return parseRowOperand(inner, rowOperandCompiled)
	}
	for _, tier := range []string{"+-", "*/%", "^"} {
		if left, right, operator, split := splitRowArithmeticTier(text, tier); split {
			leftOperand, leftOK := parseRowOperand(left, rowOperandCompiled)
			rightOperand, rightOK := parseRowOperand(right, rowOperandCompiled)
			if !leftOK || !rightOK {
				return rowOperand{}, false
			}
			return rowOperand{compiled: &compiledRowOperand{left: leftOperand, right: rightOperand, operator: operator}}, true
		}
	}
	var callFacts1 functionCallFacts
	if call := inspectFunctionCall(text, qualifiedFunctionCall, "", &callFacts1); call && equalFoldASCII(callFacts1.name, "size") {
		argument := callFacts1.inner

		operand, ok := parseRowOperand(argument, rowOperandCompiled)
		if ok {
			return rowOperand{compiled: &compiledRowOperand{left: operand, operator: 's'}}, true
		}
	}
	return rowOperand{}, false
}

type rowPredicatePartKind uint8

const (
	rowPredicateText rowPredicatePartKind = iota
	rowPredicateComparison
	rowPredicateIsNull
	rowPredicateIsNotNull
	rowPredicateAnd
	rowPredicateOr
	rowPredicateNot
	rowPredicateIn
	rowPredicateString
)

// rowPredicatePart is a node of a planned predicate: an AND or OR of parts, a
// comparison or null test of simple operands, or text.
type rowPredicatePart struct {
	kind     rowPredicatePartKind
	text     string
	left     rowOperand
	right    rowOperand
	operator comparisonEvaluationHandler
	// constantNumbers marks a comparison of two constant numeric
	// expressions, compared as Neo4j folds them (promoteConstantNumbers).
	constantNumbers bool
	parts           []rowPredicatePart
	membership      *bindingParamMembershipCache
	stringPredicate func(string, string) bool
}

// rowPredicatePlan is a planned predicate.
type rowPredicatePlan struct {
	root rowPredicatePart
	// complete: no part of the plan is text. Such a predicate is only
	// comparisons, IN and null tests of simple operands under AND / OR, so
	// none of evaluateRowPredicate's other forms (CASE, arithmetic,
	// subqueries, label tests) applies to it, and it is evaluated from the
	// plan without scanning its text for them on every row.
	complete bool
}

// complete reports whether part and every part below it is planned.
func (part *rowPredicatePart) complete() bool {
	if part.kind == rowPredicateText {
		return false
	}
	for i := range part.parts {
		if !part.parts[i].complete() {
			return false
		}
	}
	return true
}

// cannotFail reports whether the part has a value for every row, whatever the row holds: it
// only compares or tests for null what cannotFail itself. node is a name that stands for a
// node in every row.
func (part *rowPredicatePart) cannotFail(node string) bool {
	switch part.kind {
	case rowPredicateAnd, rowPredicateOr:
		return !slices.ContainsFunc(part.parts, func(inner rowPredicatePart) bool { return !inner.cannotFail(node) })
	case rowPredicateComparison:
		return part.left.cannotFail(node) && part.right.cannotFail(node)
	case rowPredicateIsNull, rowPredicateIsNotNull:
		return part.left.cannotFail(node)
	}
	return false
}

// cannotFail is the same for an operand: no arithmetic and no function, and a property only
// of node, as that of a number is an error.
func (operand *rowOperand) cannotFail(node string) bool {
	return operand.compiled == nil && (operand.kind != rowOperandPropertyChain || operand.directProperty && operand.variable == node)
}

// rowPredicatePlans caches plans by predicate text; a nil plan (a predicate
// with nothing to plan) is cached too.
var rowPredicatePlans = newBoundedCache[string, *rowPredicatePlan](1024, boundedCacheStringShardIndex)

// planRowPredicate returns the plan of a predicate that has at least one
// comparison or null test of simple operands, combined with AND / OR, and nil
// for any other predicate (one with a subquery or braces, or nothing to plan).
func planRowPredicate(expression string) *rowPredicatePlan {
	if plan, cached := rowPredicatePlans.get(expression); cached {
		return plan
	}
	var plan *rowPredicatePlan
	if !strings.ContainsAny(expression, "{}") {
		if root, planned := planRowPredicatePart(expression); planned {
			plan = &rowPredicatePlan{root: root, complete: root.complete()}
		}
	}
	rowPredicatePlans.put(expression, plan)
	return plan
}

// planRowPredicatePart plans text in the order evaluateRowPredicate evaluates
// it: enclosing parentheses, then a label test (kept as text), then a
// top-level OR, then a top-level AND, then a comparison or null test of
// simple operands. Anything else is text. planned reports whether the part,
// or one below it, is not text.
func planRowPredicatePart(text string) (rowPredicatePart, bool) {
	text = strings.TrimSpace(text)
	textPart := rowPredicatePart{kind: rowPredicateText, text: text}
	if text == "" {
		return textPart, false
	}
	if inner, ok := stripEnclosingExpressionParentheses(text); ok {
		part, planned := planRowPredicatePart(inner)
		if !planned {
			return textPart, false
		}
		return part, true
	}
	if _, _, ok := parseWithWhereLabelTest(text); ok {
		return textPart, false
	}
	if _, _, split := splitByOperatorWithOptions(text, " XOR ", true, true); split {
		return textPart, false
	}
	for _, logical := range []struct {
		operator string
		kind     rowPredicatePartKind
	}{{" OR ", rowPredicateOr}, {" AND ", rowPredicateAnd}} {
		if _, _, split := splitByOperatorWithOptions(text, logical.operator, true, true); !split {
			continue
		}
		node := rowPredicatePart{kind: logical.kind, text: text}
		planned := false
		rest := text
		for {
			left, right, split := splitByOperatorWithOptions(rest, logical.operator, true, true)
			if !split {
				left = rest
			}
			part, partPlanned := planRowPredicatePart(left)
			planned = planned || partPlanned
			node.parts = append(node.parts, part)
			if !split {
				break
			}
			rest = right
		}
		if !planned {
			return textPart, false
		}
		return node, true
	}
	if operand, negated := logicalNotOperand(text); negated {
		if inner, planned := planRowPredicatePart(operand); planned && inner.kind == rowPredicateIn {
			return rowPredicatePart{kind: rowPredicateNot, text: text, parts: []rowPredicatePart{inner}}, true
		}
	}
	if leaf, ok := planRowPredicateLeaf(text); ok {
		return leaf, true
	}
	return textPart, false
}

// planRowPredicateLeaf plans a comparison of two simple operands or a null test
// of one. A shape one of evaluateRowPredicate's earlier branches handles (NOT,
// EXISTS, IN, string operators, =~, labels, calls, lists, strings) isn't one.
func planRowPredicateLeaf(text string) (rowPredicatePart, bool) {
	if !hasPrefixFoldASCII(text, "NOT ") && mayContainArithmetic(text) {
		if scan, ok := scanComparisonChain(text); ok && scan.count == 1 {
			span := inlineOverflowAt(scan.inline[:], scan.overflow, 0)
			operator := text[span.offset : span.offset+span.length]
			if operator != "=~" {
				left, leftOK := parseRowOperand(scan.operand(text, 0), rowOperandCompiled)
				right, rightOK := parseRowOperand(scan.operand(text, 1), rowOperandCompiled)
				if leftOK && rightOK {
					return rowPredicatePart{kind: rowPredicateComparison, text: text, left: left, right: right, operator: comparisonEvaluationHandler(operator),
						constantNumbers: constantNumericComparison(operator, scan.operand(text, 0), scan.operand(text, 1))}, true
				}
			}
		}
	}
	if part, ok := planRowLiteralListMembership(text); ok {
		return part, true
	}
	for _, operation := range []struct {
		keyword   string
		predicate func(string, string) bool
	}{{" STARTS WITH ", strings.HasPrefix}, {" ENDS WITH ", strings.HasSuffix}, {" CONTAINS ", strings.Contains}} {
		if left, right, found := splitByOperatorWithOptions(text, operation.keyword, true, true); found {
			leftOperand, leftOK := parseRowOperand(left, rowOperandSimple)
			rightOperand, rightOK := parseRowOperand(right, rowOperandSimple)
			if !leftOK || !rightOK {
				return rowPredicatePart{}, false
			}
			return rowPredicatePart{kind: rowPredicateString, text: text, left: leftOperand, right: rightOperand, stringPredicate: operation.predicate}, true
		}
	}
	if strings.ContainsAny(text, "'\"") {
		return planRowStringComparison(text)
	}
	if strings.ContainsAny(text, "()[]:`") || hasPrefixFoldASCII(text, "NOT ") {
		return rowPredicatePart{}, false
	}
	upper := upperASCII(text)
	for _, keyword := range []string{" NOT IN ", " STARTS WITH ", " ENDS WITH ", " CONTAINS ", "=~"} {
		if strings.Contains(upper, keyword) {
			return rowPredicatePart{}, false
		}
	}
	if left, right, ok := splitByOperatorWithOptions(text, " IN ", true, true); ok {
		needle, needleOK := parseRowOperand(left, rowOperandSimple)
		haystack, haystackOK := parseRowOperand(right, rowOperandSimple)
		if !needleOK || !haystackOK || needle.kind == rowOperandLiteral || haystack.kind == rowOperandLiteral {
			return rowPredicatePart{}, false
		}
		return rowPredicatePart{kind: rowPredicateIn, text: text, left: needle, right: haystack, membership: &bindingParamMembershipCache{length: -1}}, true
	}
	for _, test := range []struct {
		suffix string
		kind   rowPredicatePartKind
	}{{" IS NOT NULL", rowPredicateIsNotNull}, {" IS NULL", rowPredicateIsNull}} {
		if hasSuffixFoldASCII(text, test.suffix) {
			operand, ok := parseRowOperand(text[:len(text)-len(test.suffix)], rowOperandSimple)
			if !ok || operand.kind == rowOperandLiteral {
				return rowPredicatePart{}, false
			}
			return rowPredicatePart{kind: test.kind, text: text, left: operand}, true
		}
	}
	operands, operators, ok := splitComparisonChain(text)
	if !ok || len(operands) != 2 || len(operators) != 1 {
		return rowPredicatePart{}, false
	}
	left, leftOK := parseRowOperand(operands[0], rowOperandSimple)
	right, rightOK := parseRowOperand(operands[1], rowOperandSimple)
	if !leftOK || !rightOK {
		return rowPredicatePart{}, false
	}
	operator := operators[0]
	if operator == "!=" {
		operator = "<>"
	}
	return rowPredicatePart{kind: rowPredicateComparison, text: text, left: left, right: right, operator: comparisonEvaluationHandler(operator),
		constantNumbers: constantNumericComparison(operator, operands[0], operands[1])}, true
}

// planRowLiteralListMembership plans <operand> IN [<literal>, …]: a variable,
// parameter or property chain tested against a list of scalar literals (the
// form a list parameter takes once the statement's parameters are written
// into its text). The list is parsed once, into its values; evaluated as
// text, it was scanned and split again for every row. A list with anything
// but scalar literals in it isn't planned.
func planRowLiteralListMembership(text string) (rowPredicatePart, bool) {
	if len(text) == 0 || text[len(text)-1] != ']' {
		return rowPredicatePart{}, false
	}
	in := strings.Index(upperASCII(text), " IN ")
	if in <= 0 {
		return rowPredicatePart{}, false
	}
	left := strings.TrimSpace(text[:in])
	right := strings.TrimSpace(text[in+len(" IN "):])
	if strings.ContainsAny(left, "()[]:`'\"") || hasPrefixFoldASCII(left, "NOT ") || hasSuffixFoldASCII(left, " NOT") {
		return rowPredicatePart{}, false
	}
	needle, ok := parseRowOperand(left, rowOperandSimple)
	if !ok || needle.kind == rowOperandLiteral {
		return rowPredicatePart{}, false
	}
	if !isListLiteral(right) {
		return rowPredicatePart{}, false
	}
	values := []interface{}{}
	if inner := strings.TrimSpace(right[1 : len(right)-1]); inner != "" {
		items := splitTopLevelComma(inner)
		values = make([]interface{}, 0, len(items))
		for _, item := range items {
			item = strings.TrimSpace(item)
			if strings.ContainsAny(item, "'\"") && !isWholeCypherQuotedString(item) {
				return rowPredicatePart{}, false
			}
			value, ok := parseLiteralScalarForPipeline(item)
			if !ok {
				return rowPredicatePart{}, false
			}
			values = append(values, value)
		}
	}
	return rowPredicatePart{kind: rowPredicateIn, text: text, left: needle, right: rowOperand{kind: rowOperandLiteral, literal: values}, membership: &bindingParamMembershipCache{length: -1}}, true
}

// planRowStringComparison plans a comparison of a simple operand with a
// string literal (n.name = 'Ada', 'a' < n.k). Each quoted operand is one
// whole string literal, so nothing in it is predicate syntax, whatever it
// contains; the other operand is a variable, parameter, property chain or
// literal. Any other text with a quote in it isn't planned.
func planRowStringComparison(text string) (rowPredicatePart, bool) {
	operands, operators, ok := splitComparisonChain(text)
	if !ok || len(operands) != 2 || len(operators) != 1 {
		return rowPredicatePart{}, false
	}
	var sides [2]rowOperand
	for index, operand := range operands {
		operand = strings.TrimSpace(operand)
		if strings.ContainsAny(operand, "'\"") {
			if !isWholeCypherQuotedString(operand) {
				return rowPredicatePart{}, false
			}
		} else if strings.ContainsAny(operand, "()[]:`") || hasPrefixFoldASCII(operand, "NOT ") {
			return rowPredicatePart{}, false
		}
		side, ok := parseRowOperand(operand, rowOperandSimple)
		if !ok {
			return rowPredicatePart{}, false
		}
		sides[index] = side
	}
	operator := operators[0]
	switch operator {
	case "!=":
		operator = "<>"
	case "=", "<>", "<", ">", "<=", ">=":
	default:
		// =~ and any other operator the chain scanner knows is evaluated as
		// text.
		return rowPredicatePart{}, false
	}
	return rowPredicatePart{kind: rowPredicateComparison, text: text, left: sides[0], right: sides[1], operator: comparisonEvaluationHandler(operator),
		constantNumbers: constantNumericComparison(operator, operands[0], operands[1])}, true
}

// evaluateRowPredicatePlan evaluates a planned predicate for a row.
type compiledRowMembership struct {
	part          *rowPredicatePart
	comparable    map[interface{}]struct{}
	nonComparable []interface{}
	hasNull       bool
	numericType   reflect.Type
}

type compiledRowMemberships struct {
	inline   [4]compiledRowMembership
	overflow []compiledRowMembership
	count    int
}

func (memberships *compiledRowMemberships) prepare(ctx context.Context, part *rowPredicatePart, scope compiledRowScope) {
	memberships.prepareScope(ctx, part, scope, false)
}

// prepareStable only retains membership indexes whose right operand cannot
// change with the row. A prepared traversal predicate may see a different
// node or relationship on every call.
func (memberships *compiledRowMemberships) prepareStable(ctx context.Context, part *rowPredicatePart, scope compiledRowScope) {
	memberships.prepareScope(ctx, part, scope, true)
}

func (memberships *compiledRowMemberships) prepareScope(ctx context.Context, part *rowPredicatePart, scope compiledRowScope, stableOnly bool) {
	if part.membership != nil && (!stableOnly || part.right.kind == rowOperandParameter || part.right.kind == rowOperandLiteral) {
		if value, ok, err := part.right.resolveScope(ctx, scope, deletedEntityPropertyValue); err == nil && ok {
			if items, ok := toInterfaceSlice(value); ok {
				comparable, nonComparable, hasNull := part.membership.getValidated(items)
				entry := compiledRowMembership{part: part, comparable: comparable, nonComparable: nonComparable, hasNull: hasNull, numericType: homogeneousNumericMembershipType(items)}
				if memberships.count < len(memberships.inline) {
					memberships.inline[memberships.count] = entry
				} else {
					memberships.overflow = append(memberships.overflow, entry)
				}
				memberships.count++
			}
		}
	}
	for index := range part.parts {
		memberships.prepareScope(ctx, &part.parts[index], scope, stableOnly)
	}
}

// A numeric lookup uses the existing membership key only when every non-null
// list item has the same Go type. Other mixes keep Cypher's equality owner,
// including exact integer/float comparisons near the precision boundary.
func homogeneousNumericMembershipType(items []interface{}) reflect.Type {
	var kind reflect.Type
	for _, item := range items {
		if item == nil {
			continue
		}
		switch item.(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
		default:
			return nil
		}
		if kind == nil {
			kind = reflect.TypeOf(item)
		} else if reflect.TypeOf(item) != kind {
			return nil
		}
	}
	return kind
}

func (memberships *compiledRowMemberships) find(part *rowPredicatePart) *compiledRowMembership {
	if memberships == nil {
		return nil
	}
	for index := 0; index < memberships.count && index < len(memberships.inline); index++ {
		if memberships.inline[index].part == part {
			return &memberships.inline[index]
		}
	}
	for index := range memberships.overflow {
		if memberships.overflow[index].part == part {
			return &memberships.overflow[index]
		}
	}
	return nil
}

func (e *StorageExecutor) evaluateRowPredicatePlan(ctx context.Context, plan *rowPredicatePlan, values map[string]interface{}) bool {
	return e.evaluateRowPredicatePart(ctx, &plan.root, values)
}

func (e *StorageExecutor) evaluateRowPredicatePart(ctx context.Context, part *rowPredicatePart, values map[string]interface{}) bool {
	return e.evaluateRowPredicatePartScope(ctx, part, compiledRowScope{values: values}, nil)
}

// evaluateRowPredicatePartScope reads the plan's value as a WHERE predicate.
// Values and errors stay explicit inside a junction until its logical fold decides.
func (e *StorageExecutor) evaluateRowPredicatePartScope(ctx context.Context, part *rowPredicatePart, scope compiledRowScope, memberships *compiledRowMemberships) bool {
	profileRuntimeRecordPredicate(ctx)
	value, err := e.rowPredicatePartValue(ctx, part, scope, memberships)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	return predicateValueHolds(ctx, value, false)
}

func (e *StorageExecutor) rowPredicatePartValue(ctx context.Context, part *rowPredicatePart, scope compiledRowScope, memberships *compiledRowMemberships) (interface{}, error) {
	scope.executor = e
	textValue := func() (interface{}, error) {
		value, _, err := deferredExpressionValue(ctx, func(ctx context.Context) interface{} {
			// The operand's statement context is bound in place for this evaluation,
			// as evaluateRowPredicate binds it for a whole predicate: rows belong to
			// their evaluator, and only an operand whose functions, subqueries or
			// graph expressions read statement state needs the binding at all.
			values, contextBound := rowValuesWithStatementContext(ctx, part.text, scope.materialize())
			if contextBound {
				defer delete(values, rowStatementContextKey)
			}
			value, ok, err := e.evaluateRowValue(ctx, part.text, values)
			if err != nil {
				recordExpressionFailure(ctx, err)
				return nil
			}
			if ok {
				return value
			}
			if !rowOperandPredicateOnlyForm(part.text) {
				recordExpressionFailure(ctx, unresolvedExpressionError(part.text))
				return nil
			}
			return e.evaluateRowPredicateText(ctx, part.text, values)
		})
		return value, err
	}
	switch part.kind {
	case rowPredicateAnd, rowPredicateOr:
		value, _, err := evaluateLogicalOperands(len(part.parts), part.kind == rowPredicateOr, func(i int) (interface{}, bool, error) {
			value, err := e.rowPredicatePartValue(ctx, &part.parts[i], scope, memberships)
			return value, true, err
		})
		return value, err
	case rowPredicateNot:
		value, err := e.rowPredicatePartValue(ctx, &part.parts[0], scope, memberships)
		if err != nil {
			return nil, err
		}
		truth, err := cypherPredicateTruth(value)
		if err != nil {
			return nil, err
		}
		return truth.not().value(), nil
	case rowPredicateComparison:
		if part.left.compiled != nil || part.right.compiled != nil {
			left, leftOK, err := part.left.evaluate(ctx, e, scope)
			if err != nil {
				return nil, err
			}
			right, rightOK, err := part.right.evaluate(ctx, e, scope)
			if err != nil {
				return nil, err
			}
			if !leftOK || !rightOK {
				return textValue()
			}

			if left.isInteger && right.isInteger && !(part.constantNumbers && foldsConstantNumbers(string(part.operator), cypherVersionFromContext(ctx) == "25")) {
				return compareCypherPredicateValue(left.integer, right.integer, string(part.operator)), nil
			}
			leftValue, rightValue := left.materialize(), right.materialize()
			if part.constantNumbers && foldsConstantNumbers(string(part.operator), cypherVersionFromContext(ctx) == "25") {
				leftValue, rightValue = promoteIntegerToFloat(leftValue, rightValue)
			}
			return part.operator.evaluate(leftValue, rightValue), nil
		}
		left, leftOK, err := part.left.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		right, rightOK, err := part.right.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		if !leftOK || !rightOK {
			return textValue()
		}
		if part.constantNumbers && foldsConstantNumbers(string(part.operator), cypherVersionFromContext(ctx) == "25") {
			left, right = promoteIntegerToFloat(left, right)
		}
		return part.operator.evaluate(left, right), nil
	case rowPredicateString:
		left, leftOK, err := part.left.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		right, rightOK, err := part.right.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		if !leftOK || !rightOK {
			return textValue()
		}
		return rowStringPredicateValue(left, right, part.stringPredicate), nil
	case rowPredicateIn:
		needle, needleOK, err := part.left.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		haystack, haystackOK, err := part.right.resolveScope(ctx, scope, deletedEntityPropertyValue)
		if err != nil {
			return nil, err
		}
		if !needleOK || !haystackOK {
			return textValue()
		}
		if part.membership != nil {
			switch needle.(type) {
			case string, bool:
				if prepared := memberships.find(part); prepared != nil && len(prepared.nonComparable) == 0 {
					return membershipTruth(needle, prepared.comparable, nil, prepared.hasNull, e.compareBindingValuesEqual).value(), nil
				}
				if items, ok := toInterfaceSlice(haystack); ok {
					comparable, nonComparable, hasNull := part.membership.get(items, firstInterfaceElement(items))
					if len(nonComparable) == 0 {
						return membershipTruth(needle, comparable, nil, hasNull, e.compareBindingValuesEqual).value(), nil
					}
				}
			case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64:
				if prepared := memberships.find(part); prepared != nil && prepared.numericType == reflect.TypeOf(needle) && len(prepared.nonComparable) == 0 {
					return membershipTruth(needle, prepared.comparable, nil, prepared.hasNull, e.compareBindingValuesEqual).value(), nil
				}
			}
		}
		member, ok := rowMembershipOfValues(needle, haystack, false)
		if !ok {
			return textValue()
		}
		return member, nil
	case rowPredicateIsNull, rowPredicateIsNotNull:
		// A null test asks only whether the property is present, and a deleted
		// entity's is not: its own single property read answers null. Any
		// other operand reads as usual, so a deleted read inside it is the
		// statement error (#907).
		read := deletedEntityPropertyValue
		if part.left.kind == rowOperandPropertyChain && part.left.directProperty {
			read = deletedEntityPropertyPresence
		}
		value, ok, err := part.left.resolveScope(ctx, scope, read)
		if err != nil {
			return nil, err
		}
		// A missing variable in a sparse row is a null slot. Parameters and
		// expressions still require normal resolution before testing presence.
		if !ok && part.left.kind != rowOperandVariable {
			return textValue()
		}
		return nullEvaluationHandler(part.kind == rowPredicateIsNotNull).evaluate(value), nil
	default:
		return textValue()
	}
}
