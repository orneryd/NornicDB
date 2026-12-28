package cypher

import (
	"context"
	"strings"
	"sync/atomic"
)

// Row predicate programs retain parsing decisions across rows. Operands are
// value programs, including CASE expressions, so skipped logical operands and
// lazy function arguments do not evaluate their CASE branches. Unsupported
// values continue through the text evaluator from that point.
//
// A PROFILE statement's collector compiles the same canonical program from the
// predicate's own text as a position source (expression_provenance.go): every
// operand keeps where it starts in that text, every text the predicate hands
// back to the canonical predicate evaluator carries that position, and a
// logical fold keeps its canonical compiled operands, whose value programs
// report their individual positions.
// An ordinary program carries neither a position nor a wrapper.

// rowPredicateProgramsDisabled turns predicate programs off, for tests.
var rowPredicateProgramsDisabled atomic.Bool

var rowPredicateSeen = &rowPredicateProgram{}

var rowPredicatePrograms = newBoundedCache[string, *rowPredicateProgram](4096, boundedCacheStringShardIndex)

// rowPredicateProgramFor returns expression's program, or nil when it is to
// be read from the text this time.
func rowPredicateProgramFor(ctx context.Context, expression string) *rowPredicateProgram {
	if rowPredicateProgramsDisabled.Load() || rowValueProgramsDisabled.Load() {
		return nil
	}
	program, cached := rowPredicatePrograms.get(expression)
	if !cached {
		// A canceled scan reads only part of the expression, so neither this
		// marker nor the program it leads to is published: the entry must come
		// from a completed read.
		rowPredicatePrograms.keep(ctx, expression, rowPredicateSeen)
		return nil
	}
	if program != rowPredicateSeen {
		return program
	}
	program = compileRowPredicateProgram(ctx, expression)
	rowPredicatePrograms.keep(ctx, expression, program)
	return program
}

// rowPredicateProgram evaluates CASE at its position in the value program.
type rowPredicateProgram struct {
	expression       string
	statementContext bool
	lists            bool // it may make lists that count for the memory limit
	root             rowPredicateNode
}
type rowPredicateNode interface {
	holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool
}

func compileRowPredicateProgram(ctx context.Context, expression string) *rowPredicateProgram {
	p := &rowPredicateProgram{expression: expression, statementContext: rowPredicateNeedsStatementContext(ctx, expression), lists: conditionMakesLists(expression)}
	if mayContainCaseKeyword(expression) && len(caseBlockSpans(expression)) > 0 {
		p.root = profileSourcePredicate(ctx, expression, &rowPredicateStrictNode{text: expression, value: compileRowPredicateValue(ctx, expression), arithmetic: predicateIsArithmetic(expression)})
	} else {
		p.root = compileRowPredicateParts(ctx, expression)
	}
	if profilePredicateSource(ctx) != "" {
		p.root = &profileSourcePredicateProgramNode{root: p.root}
	}
	return p
}
func (p *rowPredicateProgram) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	if p.lists {
		// Its lists go after each row. A condition is an expression of its own, whose
		// parts are evaluated here and not by evaluateRowValue.
		listCtx, release := beginConditionLists(ctx)
		if release != nil {
			ctx = listCtx
			defer release()
		}
	}
	if p.statementContext {
		var contextBound bool
		values, contextBound = rowValuesBindingStatementContext(ctx, values)
		if contextBound {
			defer delete(values, rowStatementContextKey)
		}
	}
	return p.root.holds(e, ctx, values)
}

// preparedRowPredicate evaluates one predicate for many rows (a WHERE over
// the paths or rows of one clause) as evaluateRowPredicate evaluates it for
// each, without looking the predicate's plan or program up by its text for
// every row: that lookup hashes the whole text, which for a long predicate
// cost more than evaluating it.
type preparedRowPredicate struct {
	expression string
	plan       *rowPredicatePlan
	program    *rowPredicateProgram
	membership compiledRowMemberships
}

func prepareRowPredicate(expression string) *preparedRowPredicate {
	return &preparedRowPredicate{expression: expression}
}

func (p *preparedRowPredicate) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	// A statement PROFILE observes reports the occurrence of every subquery the
	// predicate holds, and only the PROFILE entry evaluates the predicate from
	// the collector's source-bearing program (evaluateRowPredicateMode). The
	// program this selection compiled for the fast path holds no positions, so
	// a profiled statement asks the entry for every row instead of answering
	// from it here.
	if profileRuntimeFromContext(ctx) != nil {
		return e.evaluateRowPredicate(ctx, p.expression, values)
	}
	if p.plan != nil {
		return e.evaluateRowPredicatePartScope(ctx, &p.plan.root, compiledRowScope{values: values}, &p.membership)
	}
	if p.program != nil {
		return p.program.holds(e, ctx, values)
	}
	// A complete plan is the evaluator's own first choice. Prepare its stable
	// list operands before the first row so that row does not validate the
	// parameter list once in the evaluator and again while preparing the frame.
	if clauseAnalysisFor(ctx, clauseAnalysisListPredicate, p.expression, func(text string) bool { return strings.Contains(upperASCII(text), " IN ") }) {
		if plan := planRowPredicate(p.expression); plan != nil && plan.complete {
			p.plan = plan
			p.membership.prepareStable(ctx, &plan.root, compiledRowScope{values: values})
			return e.evaluateRowPredicatePartScope(ctx, &plan.root, compiledRowScope{values: values}, &p.membership)
		}
	}
	held := e.evaluateRowPredicate(ctx, p.expression, values)
	// The evaluation decided how the next row is evaluated: from the
	// predicate's complete plan, or once it is compiled, from its program.
	if plan, cached := rowPredicatePlans.get(p.expression); cached && plan != nil && plan.complete {
		p.plan = plan
		p.membership.prepareStable(ctx, &plan.root, compiledRowScope{values: values})
	} else if program, cached := rowPredicatePrograms.get(p.expression); cached && program != rowPredicateSeen && !rowPredicateProgramsDisabled.Load() && !rowValueProgramsDisabled.Load() {
		p.program = program
	}
	return held
}

// profileSourcePredicate wraps a predicate the program evaluates from its text
// with where that text starts in the source-bearing (PROFILE) predicate program
// being compiled, so a subquery the text evaluator reaches reports the
// occurrence it was written at. A compilation that reports no source
// occurrences returns the node as it is: an ordinary program carries neither a
// position nor a wrapper.
func profileSourcePredicate(ctx context.Context, text string, node rowPredicateNode) rowPredicateNode {
	root := profilePredicateSource(ctx)
	if root == "" {
		return node
	}
	return &profileSourcePredicateNode{start: profilePredicateSourceFragment(root, text).start, inner: node}
}

func compileRowPredicateValue(ctx context.Context, expr string) rowValueNode {
	if root := profilePredicateSource(ctx); root != "" {
		// A source-bearing (PROFILE) compilation reports where each part of the
		// predicate was written: the value compiler keeps those positions, and
		// this part starts at the byte window it occupies in the predicate.
		compiler := rowValueCompiler{origins: true}
		node, _ := compiler.compile(ctx, profilePredicateSourceFragment(root, expr))
		return node
	}
	compiler := rowValueCompiler{}
	node, _ := compiler.compile(ctx, expressionPart(expr))
	return node
}

func compileRowPredicateRangeOperand(ctx context.Context, expr string) rowValueNode {
	if _, _, ok := rangeOperandCall(expr); !ok {
		return compileRowPredicateValue(ctx, expr)
	}
	compiler := rowValueCompiler{origins: profilePredicateSource(ctx) != ""}
	part := expressionPart(expr)
	if compiler.origins {
		part = profilePredicateSourceFragment(profilePredicateSource(ctx), expr)
	}
	node, _ := compiler.compileRangeOperand(ctx, part)
	return node
}

// compileRowPredicateParts compiles a predicate as evaluateRowPredicateParts
// evaluates it.
func compileRowPredicateParts(ctx context.Context, expr string) rowPredicateNode {
	expr = strings.TrimSpace(expr)
	if expr == "" {
		return rowPredicateConstNode(false)
	}
	if inner, ok := stripEnclosingExpressionParentheses(expr); ok {
		return compileRowPredicateParts(ctx, inner)
	}
	if mayContainArithmetic(expr) && rowPredicateIsStrictLogical(ctx, expr) && !containsRelationshipPattern(expr) {
		return profileSourcePredicate(ctx, expr, &rowPredicateStrictNode{text: expr, value: compileRowPredicateValue(ctx, expr), arithmetic: predicateIsArithmetic(expr)})
	}
	return compileRowPredicateFromSubqueries(ctx, expr)
}

// compileRowPredicateFromSubqueries compiles a predicate as
// evaluateRowPredicatePartsFromSubqueries evaluates it.
func compileRowPredicateFromSubqueries(ctx context.Context, expr string) rowPredicateNode {
	if plan := planRowSubqueries(expr); plan != nil && !plan.logical {
		return profileSourcePredicate(ctx, expr, &rowPredicatePartsTextNode{text: expr})
	}
	if variable, labels, ok := parseWithWhereLabelTest(expr); ok {
		return &rowPredicateLabelNode{variable: variable, labels: labels}
	}
	if plan := planRowPredicate(expr); plan != nil {
		return &rowPredicatePlanNode{plan: plan}
	}
	var buffer [8]string
	if plan := planLogicalExpression(expr, buffer[:0]); plan.kind != logicalNone {
		plan.operands = append([]string(nil), plan.operands...)
		node := &rowPredicateLogicalNode{plan: plan, arithmetic: predicateIsArithmetic(expr)}
		for _, operand := range plan.operands {
			node.operands = append(node.operands, compileRowPredicateOperand(ctx, operand))
		}
		return node
	}
	return compileRowPredicateLeaf(ctx, expr)
}

// compileRowPredicateLeaf compiles a predicate without a top-level logical
// operator, as evaluateRowPredicateTextFromSubqueries evaluates it.
func compileRowPredicateLeaf(ctx context.Context, expr string) rowPredicateNode {
	if plan := planRowSubqueries(expr); plan != nil {
		return profileSourcePredicate(ctx, expr, &rowPredicateLeafTextNode{text: expr})
	}
	if isRelationshipPatternOperand(expr) {
		return profileSourcePredicate(ctx, expr, &rowPredicateLeafTextNode{text: expr})
	}
	for _, predicate := range []struct {
		operator string
		match    func(string, string) bool
	}{{" STARTS WITH ", strings.HasPrefix}, {" ENDS WITH ", strings.HasSuffix}, {" CONTAINS ", strings.Contains}} {
		if left, right, ok := splitByOperatorOutsideCase(expr, predicate.operator, true, true); ok {
			return &rowPredicateStringNode{text: expr, left: compileRowPredicateOperand(ctx, left), right: compileRowPredicateOperand(ctx, right), match: predicate.match}
		}
	}
	if _, _, ok := splitByOperatorOutsideCase(expr, "=~", false, true); ok {
		return profileSourcePredicate(ctx, expr, &rowPredicateLeafTextNode{text: expr})
	}
	for _, membership := range []struct {
		operator string
		negated  bool
	}{{" NOT IN ", true}, {" IN ", false}} {
		if left, right, ok := splitByOperatorOutsideCase(expr, membership.operator, true, true); ok {
			return &rowPredicateMembershipNode{text: expr, needle: compileRowPredicateValue(ctx, left), haystack: compileRowPredicateRangeOperand(ctx, right), identity: isRowIdentityExpression(left), negated: membership.negated}
		}
	}
	if _, _, _, isTypePredicate, _ := splitTypePredicate(expr); isTypePredicate {
		return profileSourcePredicate(ctx, expr, &rowPredicateLeafTextNode{text: expr})
	}
	if _, _, _, isNormalization := splitNormalizationPredicate(expr); isNormalization {
		return profileSourcePredicate(ctx, expr, &rowPredicateLeafTextNode{text: expr})
	}
	// As in value expressions, a trailing IS [NOT] NULL belongs to the
	// final operand. Parenthesized comparisons stay inside a null test.
	if scan, comparison := scanComparisonChain(expr); comparison {
		node := &rowPredicateComparisonNode{text: expr, scan: scan, normalizeIdentity: comparisonChainHasIdentity(expr, &scan)}
		for i := 0; i <= scan.count; i++ {
			operand := scan.operand(expr, i)
			node.operands = append(node.operands, compileRowPredicateOperand(ctx, operand))
		}
		return node
	}
	for _, operator := range []string{" IS NOT NULL", " IS NULL"} {
		if hasSuffixFoldASCII(expr, operator) {
			operand := strings.TrimSpace(expr[:len(expr)-len(operator)])
			return &rowPredicateNullNode{operand: compileRowPredicateOperand(ctx, operand), property: compileNullTestProperty(ctx, operand), isNull: operator == " IS NULL"}
		}
	}
	return &rowPredicateValueNode{operand: compileRowPredicateOperand(ctx, expr), arithmetic: predicateIsArithmetic(expr)}
}

// rowPredicateOperand is an operand of a predicate, resolved as
// rowPredicateOperand resolves it.
type rowPredicateOperand struct {
	text           string
	pattern        bool
	recordsFailure bool
	value          rowValueNode
}

func compileRowPredicateOperand(ctx context.Context, text string) rowPredicateOperand {
	pattern := isRelationshipPatternOperand(text)
	o := rowPredicateOperand{text: text, pattern: pattern, recordsFailure: pattern || rowOperandRecordsFailure(text)}
	if !pattern {
		o.value = compileRowPredicateValue(ctx, text)
	}
	return o
}

func (o *rowPredicateOperand) evaluate(e *StorageExecutor, ctx context.Context, values map[string]interface{}) (interface{}, bool, error) {
	if o.pattern {
		value, ok := e.rowPredicateOperand(ctx, o.text, values)
		return value, ok, getExpressionFailure(ctx)
	}
	return o.value.eval(ctx, e, values, nil)
}

func (o *rowPredicateOperand) resolve(e *StorageExecutor, ctx context.Context, values map[string]interface{}) (interface{}, bool) {
	value, ok, err := o.evaluate(e, ctx, values)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false
	}
	return value, ok
}

// Keep the operand's original error when available. Both interpreted and
// compiled predicates must distinguish an unresolved operand from a null value.
func recordUnresolvedPredicate(ctx context.Context, text string) {
	if getExpressionFailure(ctx) == nil {
		recordExpressionFailure(ctx, unresolvedExpressionError(text))
	}
}

// rowOperandPredicateOnlyForm reports an operand that only the predicate
// evaluator reads: a relationship pattern or a subquery expression. Any other
// operand the value evaluator cannot resolve has no value, which is the
// statement's error rather than false.
func rowOperandPredicateOnlyForm(expression string) bool {
	return isRelationshipPatternOperand(expression) || mayContainSubqueryExpression(expression)
}

func rowUnresolvedOperandError(text string, predicateFallback bool) error {
	if predicateFallback && rowOperandPredicateOnlyForm(text) {
		return nil
	}
	return unresolvedExpressionError(text)
}

// Only context-writing operands need an isolated error slot and row scope.
// Value programs return errors explicitly, so the deciding common operand
// can go directly to the logical/comparison fold without these allocations.
func (e *StorageExecutor) evaluateRowLogicalPredicateOperand(ctx context.Context, text string, values map[string]interface{}, recordsFailure bool,
	resolve func(context.Context, map[string]interface{}) (interface{}, bool, error), predicateFallback bool) (interface{}, bool, error) {
	if !recordsFailure {
		value, ok, err := resolve(ctx, values)
		if ok || err != nil {
			return value, ok, err
		}
		if err = rowUnresolvedOperandError(text, predicateFallback); err != nil {
			return nil, false, err
		}
	}
	return deferredExpressionResult(ctx, func(ctx context.Context) (interface{}, bool, error) {
		scope := rowValuesInExpressionContext(ctx, values)
		value, ok, err := resolve(ctx, scope)
		if ok || err != nil {
			return value, ok, err
		}
		if err = rowUnresolvedOperandError(text, predicateFallback); err != nil {
			return nil, false, err
		}
		return e.evaluateRowPredicateParts(ctx, text, scope), true, nil
	})
}

type rowPredicateConstNode bool

func (n rowPredicateConstNode) holds(*StorageExecutor, context.Context, map[string]interface{}) bool {
	return bool(n)
}

// rowPredicateStrictNode is a predicate evaluated whole by the row value
// evaluator first (rowPredicateIsStrictLogical); one it can't evaluate
// continues on the text path.
type rowPredicateStrictNode struct {
	text       string
	value      rowValueNode
	arithmetic bool
}

func (n *rowPredicateStrictNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	value, evaluated, err := n.value.eval(ctx, e, values, nil)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	if evaluated {
		return predicateValueHolds(ctx, value, n.arithmetic)
	}
	return e.evaluateRowPredicatePartsFromSubqueries(ctx, n.text, values)
}

type rowPredicatePartsTextNode struct{ text string }

func (n *rowPredicatePartsTextNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	return e.evaluateRowPredicatePartsFromSubqueries(ctx, n.text, values)
}

type rowPredicateLeafTextNode struct{ text string }

func (n *rowPredicateLeafTextNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	return e.evaluateRowPredicateTextFromSubqueries(ctx, n.text, values)
}

type rowPredicateLabelNode struct {
	variable string
	labels   *labelExpression
}

func (n *rowPredicateLabelNode) holds(_ *StorageExecutor, _ context.Context, values map[string]interface{}) bool {
	return entityHasAllLabelsOrTypesPredicate(values[n.variable], n.labels)
}

type rowPredicatePlanNode struct {
	plan *rowPredicatePlan
}

func (n *rowPredicatePlanNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	return e.evaluateRowPredicatePlan(ctx, n.plan, values)
}

// rowPredicateLogicalNode is a top-level OR / XOR / AND / NOT, its operands
// evaluated as far as the result needs them (logicalPlan.evaluate).
type rowPredicateLogicalNode struct {
	plan       logicalPlan
	operands   []rowPredicateOperand
	arithmetic bool
}

func (n *rowPredicateLogicalNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	value, ok, err := n.plan.evaluate(func(index int) (interface{}, bool, error) {
		o := &n.operands[index]
		return e.evaluateRowLogicalPredicateOperand(ctx, o.text, values, o.recordsFailure, func(ctx context.Context, scope map[string]interface{}) (interface{}, bool, error) {
			return o.evaluate(e, ctx, scope)
		}, true)
	})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	return ok && predicateValueHolds(ctx, value, n.arithmetic)
}

type rowPredicateStringNode struct {
	text        string
	left, right rowPredicateOperand
	match       func(string, string) bool
}

func (n *rowPredicateStringNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	leftValue, leftOK := n.left.resolve(e, ctx, values)
	rightValue, rightOK := n.right.resolve(e, ctx, values)
	if !leftOK || !rightOK {
		recordUnresolvedPredicate(ctx, n.text)
		return false
	}
	return evaluateRowStringPredicateValues(leftValue, rightValue, n.match)
}

type rowPredicateMembershipNode struct {
	text             string
	needle, haystack rowValueNode
	identity         bool
	negated          bool
}

func (n *rowPredicateMembershipNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	needle, leftOK, err := n.needle.eval(ctx, e, values, nil)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	haystack, rightOK, err := n.haystack.eval(ctx, e, values, nil)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	if !leftOK || !rightOK {
		recordUnresolvedPredicate(ctx, n.text)
		return false
	}
	membership, known := rowMembershipOfValues(needle, haystack, n.identity)
	return known && membership == !n.negated
}

type rowPredicateNullNode struct {
	operand rowPredicateOperand
	isNull  bool
	// property is the operand's own property read when the operand is exactly
	// one (n.p, (n).p, n['p']); nil otherwise. Neo4j answers a deleted
	// entity's null test without loading the property, so only that read
	// answers null instead of the statement error (#907).
	property *rowNullTestProperty
}

func (n *rowPredicateNullNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	var value interface{}
	var ok bool
	var err error
	if n.property != nil {
		value, ok, err = n.property.evaluate(ctx, e, values, nil)
	} else {
		value, ok, err = n.operand.evaluate(e, ctx, values)
	}
	return nullEvaluationHandler(!n.isNull).evaluateOperand(ctx, n.operand.text, value, ok, err)
}

type rowPredicateComparisonNode struct {
	text              string
	scan              comparisonChainScan
	operands          []rowPredicateOperand
	normalizeIdentity bool
}

func (n *rowPredicateComparisonNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	result, resolved, err := evaluateScannedComparisonChain(n.text, &n.scan, n.normalizeIdentity, func(index int, _ string) (interface{}, bool, error) {
		o := &n.operands[index]
		return e.evaluateRowLogicalPredicateOperand(ctx, o.text, values, o.recordsFailure, func(ctx context.Context, scope map[string]interface{}) (interface{}, bool, error) {
			return o.evaluate(e, ctx, scope)
		}, false)
	}, compareCypherPredicateValue, cypherVersionFromContext(ctx) == "25")
	if err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	matched, known := result.(bool)
	return resolved && known && matched
}

type rowPredicateValueNode struct {
	operand    rowPredicateOperand
	arithmetic bool
}

func (n *rowPredicateValueNode) holds(e *StorageExecutor, ctx context.Context, values map[string]interface{}) bool {
	value, ok := n.operand.resolve(e, ctx, values)
	if !ok {
		if !rowOperandPredicateOnlyForm(n.operand.text) {
			recordUnresolvedPredicate(ctx, n.operand.text)
		}
		return false
	}
	return predicateValueHolds(ctx, value, n.arithmetic)
}
