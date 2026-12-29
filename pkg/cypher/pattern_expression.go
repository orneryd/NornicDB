package cypher

import (
	"context"
	"maps"
	"strings"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// splitPatternComprehension splits a pattern comprehension
// [p = (a)-->(b) WHERE … | projection] into its pattern (with WHERE) and its
// projection. A pattern comprehension starts with a node pattern, or a path
// variable and = before one; a list comprehension [x IN list WHERE … | …]
// starts with its variable, so an IN in the WHERE doesn't make one (#1109).
func splitPatternComprehension(expr string) (string, string, bool) {
	expr = strings.TrimSpace(expr)
	if len(expr) < 3 || !isListLiteral(expr) {
		return "", "", false
	}

	parenDepth, bracketDepth, braceDepth := 0, 1, 0
	for i := 1; i < len(expr)-1; i++ {
		if end, quoted := skipCypherLexicalToken(expr, i); quoted {
			i = end - 1
			continue
		}
		char := expr[i]
		switch char {
		case '(':
			parenDepth++
		case ')':
			parenDepth--
		case '[':
			bracketDepth++
		case ']':
			bracketDepth--
		case '{':
			braceDepth++
		case '}':
			braceDepth--
		case '|':
			if labelExpressionBarAt(expr, 1, i) {
				continue // m:A|B in the WHERE (#860)
			}
			if parenDepth == 0 && bracketDepth == 1 && braceDepth == 0 {
				pattern := strings.TrimSpace(expr[1:i])
				projection := strings.TrimSpace(expr[i+1 : len(expr)-1])
				// Classify on the leading token, not on the presence of " IN ".
				// A pattern comprehension begins (after an optional "p = " path
				// assignment) with a node pattern "("; a list comprehension
				// begins with an identifier followed by IN. Rejecting any
				// pattern containing " IN " wrongly breaks pattern
				// comprehensions whose WHERE uses IN (#1109).
				if patternComprehensionHead(pattern) && projection != "" {
					return pattern, projection, true
				}
			}
		}
	}
	return "", "", false
}

// rowPatternComprehensionAtom reads an expression that is one pattern
// comprehension: its pattern and projection. The one reader of the form, for
// evaluateRowPatternComprehensionAtom and the compiled row programs.
func rowPatternComprehensionAtom(expr string) (pattern, projection string, ok bool) {
	if len(expr) < 3 || expr[0] != '[' || !patternComprehensionHead(expr[1:]) {
		return "", "", false
	}
	return splitPatternComprehension(expr)
}

// evaluateRowPatternComprehensionAtom evaluates an expression that is one
// pattern comprehension where it stands, as evaluateRowSubqueryAtom does a
// subquery: inside a comparison, a list, a CASE or a function argument, with
// the row's variables and the statement's context (#1109). matched is false
// for any other expression, or when the row carries no statement context.
func (e *StorageExecutor) evaluateRowPatternComprehensionAtom(expr string, values map[string]interface{}) (interface{}, bool, error) {
	pattern, projection, comprehension := rowPatternComprehensionAtom(expr)
	if !comprehension {
		return nil, false, nil
	}
	ctx := rowStatementContext(values)
	if ctx == nil {
		return nil, false, nil
	}
	return deferredExpressionResult(ctx, func(ctx context.Context) (interface{}, bool, error) {
		return e.evaluatePatternComprehensionFromRow(ctx, pattern, projection, rowValuesInExpressionContext(ctx, values)), true, nil
	})
}

// patternComprehensionHead reports whether pattern is the head of a pattern
// comprehension: a connected pattern, optionally prefixed by a path-variable
// assignment ("p = "). A list comprehension head is an identifier followed by
// IN, which this rejects.
func patternComprehensionHead(pattern string) bool {
	head := strings.TrimSpace(StripComments(pattern))
	if _, _, start, ok := namedPathDeclaration(head, 0); ok {
		head = head[start:]
	}
	if !strings.HasPrefix(head, "(") && !strings.HasPrefix(head, "[") {
		return false
	}
	end, chain := relationshipChainEnd(head, 0, len(head))
	if !chain {
		return false
	}
	tail := strings.TrimSpace(head[end:])
	return tail == "" || strings.HasPrefix(tail, "|") || startsWithKeywordFold(tail, "WHERE")
}

// isStandaloneExistsSubquery reports whether expr is exactly one
// EXISTS { ... } subquery expression, with nothing before EXISTS and nothing
// after its closing brace. Such an expression is a boolean value wherever an
// expression is allowed (RETURN, WITH, list elements, function arguments), not
// only in WHERE; compound expressions reach it through their operands.
func isStandaloneExistsSubquery(expr string) bool {
	kind, _, whole := rowSubqueryAtom(expr)
	return whole && kind == "EXISTS"
}

// evaluateBoundPatternRows matches pattern (with its WHERE) from the bound
// nodes and relationships; the row's other values are in scope for the
// WHERE, as a pattern comprehension's or a subquery's outer variables are
// (#1055).
func (e *StorageExecutor) evaluateBoundPatternRows(ctx context.Context, pattern string, nodes map[string]*storage.Node, rels map[string]*storage.Edge, values map[string]interface{}) []traversalOptRow {
	rows, _ := e.boundPatternRows(ctx, pattern, nodes, rels, values)
	return rows
}

// boundPatternRows is evaluateBoundPatternRows reporting whether the kernel
// matched the pattern: ok is false for a pattern it doesn't take or an error,
// which isn't "no rows" (#1055).
func (e *StorageExecutor) boundPatternRows(ctx context.Context, pattern string, nodes map[string]*storage.Node, rels map[string]*storage.Edge, values map[string]interface{}) ([]traversalOptRow, bool) {
	pattern, _ = canonicalizeStatementText(ctx, strings.TrimSpace(pattern))
	if end := keywordEndAt(pattern, 0, "MATCH"); end > 0 &&
		keywordBoundaryOK(pattern, end, keywordBoundaryWord, keywordAfter) && !clauseKeywordUsedAsName(ctx, pattern, 0, end, "MATCH") {
		pattern = strings.TrimSpace(pattern[queryGapEnd(pattern, end):])
	}
	clauses := optionalMatchClausesFor(ctx, pattern)
	if len(clauses) != 1 {
		return nil, false
	}
	seed := traversalOptRow{
		nodes: make(map[string]*storage.Node, len(nodes)),
		rels:  make(map[string]*storage.Edge, len(rels)),
	}
	for name, node := range nodes {
		seed.nodes[name] = node
	}
	for name, relationship := range rels {
		seed.rels[name] = relationship
	}
	for name, value := range values {
		switch value.(type) {
		case *storage.Node, *storage.Edge:
			continue
		}
		if seed.values == nil {
			seed.values = make(map[string]interface{}, len(values))
		}
		seed.values[name] = value
	}

	expanded, err := e.applyTraversalOptionalClause(ctx, []traversalOptRow{seed}, clauses[0])
	if err != nil {
		return nil, false
	}
	matches := expanded[:0]
	for _, row := range expanded {
		if row.optionalMatched {
			matches = append(matches, row)
		}
	}
	return matches, true
}

func (e *StorageExecutor) evaluatePatternComprehension(ctx context.Context, pattern, projection string, nodes map[string]*storage.Node, rels map[string]*storage.Edge) []interface{} {
	scope := make(pipelineRow, len(nodes)+len(rels))
	for variable, node := range nodes {
		scope[variable] = node
	}
	for variable, relationship := range rels {
		scope[variable] = relationship
	}
	return e.evaluatePatternComprehensionFromRow(ctx, pattern, projection, scope)
}

// evaluatePatternComprehensionFromRow evaluates a correlated pattern against
// the entity bindings in a heterogeneous pipeline row and evaluates its
// projection against the complete outer scope. This keeps WITH/RETURN
// horizons on the same row-expression path while preserving scalar aliases
// that are visible inside the comprehension projection.
func (e *StorageExecutor) evaluatePatternComprehensionFromRow(ctx context.Context, pattern, projection string, outer pipelineRow) []interface{} {
	// A relationship pattern inside a writing statement can decide whether
	// that statement writes. The comprehension's graph read uses the same
	// current decision scope as EXISTS and bare pattern predicates; other
	// relationship traversals retain their pinned snapshot.
	ctx = mutationRelationshipDecisionContext(ctx)
	// Static scopes cannot know a heterogeneous iterator's current element.
	// Validate the actual correlated row before matching instead of treating a
	// non-node binding as an absent match.
	if err := validateBoundPatternNodes(ctx, []pipelineRow{outer}, pattern); err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}

	// The comprehension's named path (p = …) is its own variable
	// (localBindingAt), shadowing an outer one of the same name rather than
	// constraining the match.
	if path := extractPathAssignmentVariable(pattern); path != "" {
		if _, bound := outer[path]; bound {
			outer = maps.Clone(outer)
			delete(outer, path)
		}
	}
	nodes := make(map[string]*storage.Node)
	rels := make(map[string]*storage.Edge)
	for variable, value := range outer {
		switch entity := value.(type) {
		case *storage.Node:
			nodes[variable] = entity
		case *storage.Edge:
			rels[variable] = entity
		}
	}
	rows := e.evaluateBoundPatternRows(ctx, pattern, nodes, rels, outer)
	values := make([]interface{}, 0, len(rows))
	store := e.getStorage(ctx)
	for _, row := range rows {
		scope := make(pipelineRow, len(outer)+len(row.nodes)+len(row.rels)+len(row.values))
		for variable, value := range outer {
			scope[variable] = value
		}
		for variable, node := range row.nodes {
			if node == nil {
				scope[variable] = nil
			} else {
				scope[variable] = node
			}
		}
		for variable, relationship := range row.rels {
			if relationship == nil {
				scope[variable] = nil
			} else {
				scope[variable] = relationship
			}
		}
		for variable, value := range row.values {
			scope[variable] = value
		}
		value, evaluated, err := e.evaluateRowValue(ctx, projection, scope)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil
		}
		if evaluated {
			values = append(values, holdValue(ctx, store, value))
			continue
		}
		values = append(values, holdValue(ctx, store, e.evaluateExpressionWithContext(ctx, projection, row.nodes, row.rels)))
	}
	return values
}

// evaluateBoundRowValue resolves a row variable, or a plain property chain on
// one (e.uuid), straight from the row. The chain reads its receiver, so a
// deleted entity's property is the statement error it raises everywhere else
// (#907), not a null this fast path answers alone.
func (e *StorageExecutor) evaluateBoundRowValue(ctx context.Context, expr string, values pipelineRow) (interface{}, bool, error) {
	// Observed source-bearing reads must reach the canonical compiled wrappers,
	// including receiver errors. Ordinary bound-value fast paths stay below.
	if rowExpressionOrigin(values).had {
		if _, observed := mutationReadUseFrameOf(ctx); observed {
			return nil, false, nil
		}
	}
	if value, found := values[expr]; found && !isLiteralKeyword(expr) {
		return cypherfn.RuntimeValue(value), true, nil
	}
	if variable, chain, ok := rowPropertyChainShape(expr); ok {
		if base, bound := values[variable]; bound {
			value, resolved, err := evaluateRowPropertyChain(ctx, base, chain, e, false, deletedEntityPropertyValue)
			if err != nil {
				return nil, false, err
			}
			if resolved {
				return cypherfn.RuntimeValue(value), true, nil
			}
		}
	}
	return nil, false, nil
}

// rowContextShape is what evaluateRowExpressionWithContext reads from an
// expression's text: which of its graph forms the expression is. It is
// read once per text (rowContextShapes), not on every evaluation: a list
// predicate evaluated the shape of its predicate for every element (#1214).
type rowContextShape struct {
	pattern bool
	// chain is the relationship pattern that the expression is, logical its
	// operator over operands that hold one.
	chain            string
	logical          logicalPlan
	statementContext bool
	subquery         subqueryExpression
	isSubquery       bool
	comprehension    bool
	pattern2         string
	projection       string
	trimmed          string
	brace            bool
}

var rowContextShapes = newBoundedCache[string, *rowContextShape](8192, boundedCacheStringShardIndex)

func rowContextShapeOf(ctx context.Context, expr string) *rowContextShape {
	if shape, cached := rowContextShapes.get(expr); cached {
		return shape
	}
	shape := &rowContextShape{
		pattern:          containsRelationshipPattern(expr),
		statementContext: needsRowStatementContext(ctx, expr),
		trimmed:          strings.TrimSpace(expr),
		brace:            strings.Contains(expr, "{"),
	}
	if shape.pattern {
		shape.chain, shape.logical = readPatternPredicate(shape.trimmed)
	}
	shape.subquery, shape.isSubquery = standaloneSubqueryExpression(expr)
	shape.pattern2, shape.projection, shape.comprehension = splitPatternComprehension(expr)
	// A canceled scan reads only part of the expression, so its verdict is not
	// published: the entry must come from a completed read.
	rowContextShapes.keep(ctx, expr, shape)
	return shape
}

// evaluateRowExpressionWithContext extends the allocation-conscious row
// evaluator with graph expressions that require storage access. Callers with
// an execution context use this as the converged expression entry point.
func (e *StorageExecutor) evaluateRowExpressionWithContext(ctx context.Context, expr string, values pipelineRow) (interface{}, bool) {
	if value, bound, err := e.evaluateBoundRowValue(ctx, expr, values); err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false
	} else if bound {
		return value, true
	}
	// A bare parameter already has a native value. Preserve the ordinary
	// binding precedence without copying whole scopes for each prepared value.
	if len(expr) > 1 && expr[0] == '$' {
		if value, bound := valueBindingsFromContext(ctx)[expr]; bound {
			return cypherfn.RuntimeValue(value), true
		}
		if value, bound := resolveValueReference(ctx, expr, parameterName); bound {
			return cypherfn.RuntimeValue(value), true
		}
	}
	shape := rowContextShapeOf(ctx, expr)
	// A legacy fallback can reenter through an ordinary literal reader too.
	// Its dispatch/depth context must survive independently of the expression's
	// compile-time need for a clock, plugin or graph context.
	if _, fallback := ctx.Value(rowFallbackExpressionKey{}).(rowFallbackState); fallback {
		values = rowValuesInExpressionContext(ctx, values)
	}
	if value, ok, handled := e.evaluatePatternPredicateValue(ctx, shape, values); handled {
		return value, ok
	}
	var extended pipelineRow
	bind := func(name string, value interface{}) {
		if _, exists := values[name]; exists {
			return
		}
		if extended == nil {
			extended = make(pipelineRow, len(values)+1)
			for key, existing := range values {
				extended[key] = existing
			}
		}
		extended[name] = value
	}
	for name, value := range valueBindingsFromContext(ctx) {
		bind(name, value)
	}
	for name, value := range parameterRowValues(ctx) {
		bind(name, value)
	}
	if extended != nil {
		values = extended
		// A row variable, or a plain property chain on one (e.uuid),
		// resolves without the graph-expression checks below, which can't
		// match it.
		if value, bound, err := e.evaluateBoundRowValue(ctx, expr, values); err != nil {
			recordExpressionFailure(ctx, err)
			return nil, false
		} else if bound {
			return value, true
		}
	}
	if shape.statementContext {
		var contextBound bool
		values, contextBound = rowValuesBindingStatementContext(ctx, values)
		if contextBound {
			defer delete(values, rowStatementContextKey)
		}
	}
	if shape.isSubquery {
		return e.evaluateRowSubqueryValue(ctx, shape.subquery.kind, shape.subquery.body, values)
	}
	if shape.comprehension {
		return e.evaluatePatternComprehensionFromRow(ctx, shape.pattern2, shape.projection, values), true
	}
	// The row evaluator's error is the statement's: it is recorded, and the
	// expression is unresolved.
	if shape.brace {
		if failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure); ok {
			scope := make(pipelineRow, len(values)+1)
			for name, value := range values {
				scope[name] = value
			}
			scope["\x00mapKeyOrders"] = failure
			values = scope
		}
	}
	value, resolved, err := e.evaluateRowValue(ctx, expr, values)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false
	}
	if !resolved && shape.pattern {
		// The row evaluator doesn't read the graph: an expression with a
		// relationship pattern inside an operator or comprehension
		// (size([(n)--() | 1]) > 0, [x IN l | size([(x)-->() | 1])]) is
		// evaluated whole by the shared evaluator against the row's entities
		// and values, recording its errors on ctx. Text it doesn't recognize
		// comes back unchanged: unresolved. Other expressions the row
		// evaluator leaves unresolved stay unresolved (a malformed literal
		// such as [, ] is a syntax error, not a value). Subquery expressions
		// were evaluated above.
		// This handoff owns the expression exactly as the value fallback's
		// does (handedOverRowExpression): the shared evaluator evaluates what
		// it was handed instead of handing the same text back. Without the
		// record, an APOC call with a COLLECT { } argument holding a
		// relationship pattern passed forever between the two evaluators
		// (NOR-409) without checking the statement's context.
		trimmed := shape.trimmed
		nodes, rels := entityScopesFromValues(values)
		handoff, exhausted := handedOverRowExpression(ctx, expr)
		if exhausted {
			recordExpressionFailure(ctx, unresolvedExpressionError(expr))
			return nil, false
		}
		value, resolved = e.evaluateExpressionWithContextDefined(withValueBindings(handoff, values), trimmed, nodes, rels)
		if getExpressionFailure(ctx) != nil {
			return nil, false
		}
	}

	return value, resolved
}

// readPatternPredicate reads an expression that holds a relationship pattern: the
// pattern it is, or its logical operator.
func readPatternPredicate(expr string) (chain string, logical logicalPlan) {
	// A chain's first node closes before it ends, so these parentheses
	// only ever group.
	for len(expr) > 1 && expr[0] == '(' && findMatchingParen(expr, 0) == len(expr)-1 {
		expr = strings.TrimSpace(expr[1 : len(expr)-1])
	}
	if end, chain := relationshipChainEnd(expr, 0, len(expr)); chain && end == len(expr) {
		return expr, logicalPlan{}
	}
	return "", planLogicalExpression(expr, nil)
}

// evaluatePatternPredicateValue is the value of a pattern predicate in a
// projection: a bare pattern (in grouping parentheses or not) is whether it
// matches, as EXISTS { pattern }; NOT, AND, OR and XOR over operands that
// hold one combine their values with Cypher's null logic (#907). handled is
// false for any other expression.
func (e *StorageExecutor) evaluatePatternPredicateValue(ctx context.Context, shape *rowContextShape, values pipelineRow) (value interface{}, ok, handled bool) {
	if shape.chain != "" {
		value, resolved := e.evaluateRowSubqueryValue(ctx, "EXISTS", shape.chain, values)
		return value, resolved, true
	}
	if shape.logical.kind == logicalNone {
		return nil, false, false
	}
	logicalValue, logicalOK, err := shape.logical.evaluate(func(index int) (interface{}, bool, error) {
		var resolved bool
		value, _, err := deferredExpressionValue(ctx, func(ctx context.Context) interface{} {
			var value interface{}
			value, resolved = e.evaluateRowExpressionWithContext(ctx, shape.logical.operands[index], rowValuesInExpressionContext(ctx, values))
			return value
		})
		return value, resolved, err
	})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false, true
	}
	return logicalValue, logicalOK, true
}
