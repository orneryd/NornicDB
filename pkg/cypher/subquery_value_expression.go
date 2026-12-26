package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A subquery expression (EXISTS { … }, COUNT { … }, COLLECT { … }) is a value
// like any other: it may appear inside list and map literals, arithmetic,
// comparisons, CASE, list-comprehension filters and function arguments, and
// as a SET / CREATE / MERGE property value. The row evaluator evaluates
// each one where it stands (evaluateRowSubqueryAtom), with the variables
// bound at that point and the statement context the row carries (#1055).

// subqueryExpression is one EXISTS / COUNT / COLLECT { body } occurrence.
type subqueryExpression struct {
	kind       string // EXISTS, COUNT or COLLECT
	start, end int    // expression text [start, end)
	body       string
}

var subqueryExpressionKeywords = [...]string{"EXISTS", "COUNT", "COLLECT"}

// mayContainSubqueryExpression is the cheap precheck the evaluators run on
// every expression: a subquery expression needs a brace and one of the
// keywords.
func mayContainSubqueryExpression(expr string) bool {
	if strings.IndexByte(expr, '{') < 0 {
		return false
	}
	for _, keyword := range subqueryExpressionKeywords {
		if containsFold(expr, keyword) {
			return true
		}
	}
	return false
}

// findSubqueryExpressions returns the outermost subquery expressions in expr,
// outside string literals and quoted names.
func findSubqueryExpressions(expr string) []subqueryExpression {
	var found []subqueryExpression
	for i := 0; i < len(expr); {
		if end, skipped := skipCypherLexicalToken(expr, i); skipped {
			i = end
			continue
		}
		keyword, open, isSubquery := subqueryExpressionKeywordAt(expr, i)
		if !isSubquery {
			i++
			continue
		}
		closing := cyphertext.FindMatchingDelimiter(expr, open, '{', '}', cyphertext.OpeningDelimiter)
		if closing < 0 {
			return found
		}
		found = append(found, subqueryExpression{
			kind:  keyword,
			start: i,
			end:   closing + 1,
			body:  strings.TrimSpace(expr[open+1 : closing]),
		})
		i = closing + 1
	}
	return found
}

// subqueryExpressionKeywordAt reports whether an EXISTS / COUNT / COLLECT
// subquery expression starts at expr[i]: the keyword, then its body's '{'
// (at open). It is the one reader of where a subquery expression starts.
func subqueryExpressionKeywordAt(expr string, i int) (keyword string, open int, ok bool) {
	for _, keyword := range subqueryExpressionKeywords {
		if !matchKeywordAt(expr, i, keyword) {
			continue
		}
		if open := queryGapEnd(expr, i+len(keyword)); open < len(expr) && expr[open] == '{' && subqueryExpressionKeywordBeforeBrace(expr, i, i+len(keyword), open) {
			return keyword, open, true
		}
	}
	return "", 0, false
}

// nestedSubqueryExpressions returns the subquery expressions of expr when
// there is at least one and expr isn't a single subquery expression.
func nestedSubqueryExpressions(expr string) []subqueryExpression {
	if !mayContainSubqueryExpression(expr) {
		return nil
	}
	found := findSubqueryExpressions(expr)
	if len(found) == 0 || (len(found) == 1 && found[0].start == 0 && found[0].end == len(expr)) {
		return nil
	}
	return found
}

// standaloneSubqueryExpression returns expr's subquery expression when expr is
// exactly one EXISTS / COUNT / COLLECT { … }.
func standaloneSubqueryExpression(expr string) (subqueryExpression, bool) {
	expr = strings.TrimSpace(expr)
	if !mayContainSubqueryExpression(expr) {
		return subqueryExpression{}, false
	}
	found := findSubqueryExpressions(expr)
	if len(found) != 1 || found[0].start != 0 || found[0].end != len(expr) {
		return subqueryExpression{}, false
	}
	return found[0], true
}

// rowSubqueryPlan is the shape of a predicate holding subquery expressions,
// read once per predicate text: the subqueries, and the predicate with each
// one masked by a name (__subquery_value_N), on which logical and
// integerComparison are read. logical is true when the predicate has a
// top-level AND / OR / XOR, which splits it before its subqueries run, so each
// side's subquery only runs when its value is needed.
type rowSubqueryPlan struct {
	found     []subqueryExpression
	names     []string
	rewritten string
	logical   bool
	// integerComparison is set when the rewritten predicate is exactly
	// __subquery_value_0 <op> <integer literal> (COUNT { … } > 1): the
	// comparison is parsed once and applied to an integer value directly.
	integerComparison *integerComparison
}

// integerComparison is a comparison with an integer literal, parsed once.
type integerComparison struct {
	operator string
	literal  int64
}

// parseIntegerComparison parses "<op> <integer literal>".
func parseIntegerComparison(comparison string) (*integerComparison, bool) {
	comparison = strings.TrimSpace(comparison)
	for _, operator := range [...]string{"<>", "!=", "<=", ">=", "=", "<", ">"} {
		if !strings.HasPrefix(comparison, operator) {
			continue
		}
		literal, err := strconv.ParseInt(strings.TrimSpace(comparison[len(operator):]), 10, 64)
		if err != nil {
			return nil, false
		}
		return &integerComparison{operator: operator, literal: literal}, true
	}
	return nil, false
}

// holds compares value with the literal, as the comparison evaluator does for
// two integers.
func (c *integerComparison) holds(value int64) bool {
	matched, _ := compareCypherPredicateValue(value, c.literal, c.operator).(bool)
	return matched
}

// rowSubqueryPlans caches row subquery plans by expression text: an
// expression is planned once, not once per row. A nil plan (no subquery in a
// larger expression) is cached too.
var rowSubqueryPlans = newBoundedCache[string, *rowSubqueryPlan](1024, boundedCacheStringShardIndex)

// planRowSubqueries returns expr's plan when it holds subquery expressions
// inside a larger expression (nestedSubqueryExpressions), and nil otherwise.
func planRowSubqueries(expr string) *rowSubqueryPlan {
	if !mayContainSubqueryExpression(expr) {
		return nil
	}
	plan, cached := rowSubqueryPlans.get(expr)
	if cached {
		return plan
	}
	if found := nestedSubqueryExpressions(expr); found != nil {
		plan = &rowSubqueryPlan{found: found, names: make([]string, len(found))}
		var rewritten strings.Builder
		cursor := 0
		for index, subquery := range found {
			plan.names[index] = "__subquery_value_" + strconv.Itoa(index)
			rewritten.WriteString(expr[cursor:subquery.start])
			rewritten.WriteString(plan.names[index])
			cursor = subquery.end
		}
		rewritten.WriteString(expr[cursor:])
		plan.rewritten = rewritten.String()
		for _, operator := range []string{" AND ", " OR ", " XOR "} {
			if _, _, split := splitByOperatorWithOptions(plan.rewritten, operator, true, true); split {
				plan.logical = true
				break
			}
		}
		if !plan.logical && len(found) == 1 && strings.HasPrefix(plan.rewritten, plan.names[0]) {
			plan.integerComparison, _ = parseIntegerComparison(plan.rewritten[len(plan.names[0]):])
		}
	}
	rowSubqueryPlans.put(expr, plan)
	return plan
}

// correlatedSubqueryExecutor returns an executor whose pipeline sees the row's
// values as outer bindings (fabricRecordBindings), for a subquery body that
// refers to them.
func (e *StorageExecutor) correlatedSubqueryExecutor(ctx context.Context, values map[string]interface{}) *StorageExecutor {
	correlated := e.cloneWithStorage(e.getStorage(ctx))
	correlated.inputBindingRole = boundScalarBody
	correlated.fabricRecordBindings = make(map[string]interface{}, len(e.fabricRecordBindings)+len(values))
	for name, value := range e.fabricRecordBindings {
		correlated.fabricRecordBindings[name] = value
	}
	for name, value := range values {
		if strings.HasPrefix(name, "\x00") {
			continue // the evaluator's own keys (rowStatementContextKey) aren't variables
		}
		correlated.fabricRecordBindings[name] = value
	}
	return correlated
}

// rowSubqueryAtom reads an expression that is one EXISTS / COUNT / COLLECT
// { … } subquery: its keyword and the position of its {. The one reader of
// the form, for evaluateRowSubqueryAtom and the compiled row programs.
func rowSubqueryAtom(expr string) (kind string, open int, ok bool) {
	if expr == "" {
		return "", 0, false
	}
	switch expr[0] {
	case 'E', 'e', 'C', 'c':
	default:
		return "", 0, false
	}
	kind, open, ok = subqueryExpressionKeywordAt(expr, 0)
	if !ok || cyphertext.FindMatchingDelimiter(expr, open, '{', '}', cyphertext.OpeningDelimiter) != len(expr)-1 {
		return "", 0, false
	}
	return kind, open, true
}

// evaluateRowSubqueryAtom evaluates an expression that is one EXISTS / COUNT /
// COLLECT { … } subquery for the row evaluator, with the row's variables, in
// the statement context the row carries (rowStatementContextKey). Nested in
// a larger expression, the subquery is reached by the row evaluator's own
// recursion, so it sees the variables bound at that point (a quantifier's, a
// comprehension's, reduce's). matched is false for any other expression and
// when the row carries no statement context.
func (e *StorageExecutor) evaluateRowSubqueryAtom(expr string, values map[string]interface{}) (interface{}, bool, error) {
	kind, open, ok := rowSubqueryAtom(expr)
	if !ok {
		return nil, false, nil
	}
	value, resolved, err := e.evaluateRowSubqueryBody(kind, strings.TrimSpace(expr[open+1:len(expr)-1]), values)
	if err != nil {
		return nil, true, err
	}
	if !resolved {
		return nil, false, nil
	}
	return value, true, nil
}

// evaluateRowSubqueryBody is the row adapter shared by text and compiled
// subquery expressions. Only the row's statement context owns body execution:
// an operation context supplied for expression parsing is not a substitute.
// Without a statement context the expression remains unresolved. Body errors
// pass through unchanged, rather than being retried through another adapter.
func (e *StorageExecutor) evaluateRowSubqueryBody(kind, body string, values map[string]interface{}) (interface{}, bool, error) {
	ctx := rowStatementContext(values)
	if ctx == nil {
		return nil, false, nil
	}
	return e.rowSubqueryValue(ctx, kind, body, values)
}

// evaluateRowSubqueryValue evaluates EXISTS / COUNT / COLLECT { body } for a
// row, correlated with the row's values: EXISTS is whether the body has a row,
// COUNT how many rows it has, COLLECT the list of its single returned column.
// A body that is only a pattern is matched as MATCH <pattern>.
func (e *StorageExecutor) evaluateRowSubqueryValue(ctx context.Context, kind, body string, values map[string]interface{}) (interface{}, bool) {
	value, ok, err := e.rowSubqueryValue(ctx, kind, body, values)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, false
	}
	return value, ok
}

// rowSubqueryValue is evaluateRowSubqueryValue returning the subquery's error
// instead of recording it. It is the one evaluator of EXISTS / COUNT /
// COLLECT subqueries: the body runs as a pipeline, so its WHERE, ORDER BY,
// SKIP / LIMIT and RETURN all apply.
func (e *StorageExecutor) rowSubqueryValue(ctx context.Context, kind, body string, values map[string]interface{}) (interface{}, bool, error) {
	// A statement profiling its rows reports this body's program as the
	// occurrence of the expression that wrote it: two equal bodies in one
	// projection stay two operators, and one correlated body stays one however
	// many rows it runs for. The origin is where the writing expression starts
	// and the body starts at that origin, so the expression's own occurrence is
	// the subquery's. Only a row carrying a bound origin reports one, and the
	// first position of a text is an occurrence like any other: it replaces the
	// occurrence the context carried instead of reading as unknown.
	if rowExpressionOrigin(values).had {
		ctx = withProfileRuntimeSubqueryOccurrence(ctx, rowExpressionOccurrence(values, 0))
	}
	body = strings.TrimSpace(body)
	if body == "" {
		return nil, false, nil
	}
	ctx = mutationRelationshipDecisionContext(ctx)
	// EXISTS is whether the body has a row and COUNT how many: one
	// evaluation, so a body gives EXISTS and COUNT the same rows.
	if kind == "EXISTS" || kind == "COUNT" {
		if count, ok := e.boundNodeLookupCount(ctx, body, values, kind == "EXISTS"); ok {
			return rowCountValue(kind, count), true, nil
		}
		if count, ok := e.boundDegreeCount(ctx, body, values); ok {
			return rowCountValue(kind, count), true, nil
		}
		if count, ok := e.boundChainCount(ctx, body, values, kind == "EXISTS"); ok {
			return rowCountValue(kind, count), true, nil
		}
	}
	query, err := rowSubqueryQueryFor(ctx, kind, body, values)
	if err != nil {
		return nil, false, err
	}
	result, err := e.runCorrelatedSubquery(ctx, query, values)
	if err != nil {
		return nil, false, err
	}
	if result == nil {
		return nil, false, nil
	}
	queryStatsAccumulatorFromContext(ctx).add(result.Stats)
	if kind == "EXISTS" || kind == "COUNT" {
		return rowCountValue(kind, int64(len(result.Rows))), true, nil
	}
	// A COLLECT subquery collects one value per row: its RETURN has
	// exactly one column (Neo4j 5.26 rejects any other RETURN, #907).
	if err := collectProjectionError(len(result.Columns), false, observedCollectProjection); err != nil {
		return nil, false, err
	}
	collected := make([]interface{}, 0, len(result.Rows))
	for _, row := range result.Rows {
		if len(row) > 0 {
			collected = append(collected, row[0])
		}
	}
	return collected, true, nil
}

// rowCountValue is a subquery's value from its number of rows: EXISTS is
// whether it has one, COUNT the number.
func rowCountValue(kind string, rows int64) interface{} {
	if kind == "EXISTS" {
		return rows > 0
	}
	return rows
}

// rowSubqueryQueries are the queries of one EXISTS / COUNT / COLLECT body. Its
// text decides the query, except where Cypher 5 groups an aggregation by the
// names the row gives (cypher5ImportGrouping): then there is one for each set of
// names, and a body meets the same set in every row.
type rowSubqueryQueries struct {
	aggregates bool
	mu         sync.Mutex
	queries    []rowSubqueryQuery
}

type rowSubqueryQuery struct {
	names []string // nil for a query that no name changes
	text  string
	err   error
}

// rowSubqueryQueryFor returns the query that body runs for a row holding
// values: the body with its imports grouped, a bare pattern as a MATCH, and a
// RETURN where COUNT and EXISTS may leave it out.
func rowSubqueryQueryFor(ctx context.Context, kind, body string, values map[string]interface{}) (string, error) {
	analysis := clauseAnalysisSubqueryQueryCollect
	switch kind {
	case "EXISTS":
		analysis = clauseAnalysisSubqueryQueryExists
	case "COUNT":
		analysis = clauseAnalysisSubqueryQueryCount
	}
	cypher5 := cypherVersionFromContext(ctx) != "25"
	if err := ctx.Err(); err != nil && cypher5 {
		return "", err
	}
	kept := clauseAnalysisFor(ctx, analysis, body, func(body string) *rowSubqueryQueries {
		return &rowSubqueryQueries{aggregates: cypher5 && containsAggregateFunc(body)}
	})
	kept.mu.Lock()
	defer kept.mu.Unlock()
	for index := range kept.queries {
		if query := &kept.queries[index]; !kept.aggregates || query.givenBy(values) {
			return query.text, query.err
		}
	}
	query := rowSubqueryQuery{text: body}
	if kept.aggregates {
		query.names = make([]string, 0, len(values))
		for name := range values {
			if !strings.HasPrefix(name, "\x00") {
				query.names = append(query.names, name)
			}
		}
	}
	if cypher5 {
		query.text, query.err = cypher5ImportGrouping(ctx, body, values)
	}
	if query.err == nil {
		query.text = completeRowSubquery(ctx, kind, query.text)
	}
	if len(kept.queries) < 8 && ctx.Err() == nil {
		kept.queries = append(kept.queries, query)
	}
	return query.text, query.err
}

// givenBy reports whether values holds the names the query was made for and no
// other. The evaluator's own keys aren't names.
func (q *rowSubqueryQuery) givenBy(values map[string]interface{}) bool {
	count := 0
	for name := range values {
		if !strings.HasPrefix(name, "\x00") {
			count++
		}
	}
	if count != len(q.names) {
		return false
	}
	for _, name := range q.names {
		if _, given := values[name]; !given {
			return false
		}
	}
	return true
}

func completeRowSubquery(ctx context.Context, kind, body string) string {
	query := strings.TrimSpace(body)
	if startsPattern(query) {
		query = "MATCH " + query
	}
	if topLevelKeywordIndex(ctx, query, "RETURN") < 0 {
		switch kind {
		case "COUNT":
			query += " RETURN 1 AS __count"
		case "EXISTS":
			query += " RETURN 1 AS __exists LIMIT 1"
		}
	}
	return query
}

// unionSplit is a query's top-level UNION (parseTopLevelUnionBranches), and
// whether the query may have a WITH.
type unionSplit struct {
	branches          []string
	union, all, mixed bool
	mayWith           bool
}

// unionSplitFor returns the statement's split of query, which its callers only
// read.
func unionSplitFor(ctx context.Context, query string) unionSplit {
	return clauseAnalysisFor(ctx, clauseAnalysisUnionBranches, query, func(query string) unionSplit {
		split := unionSplit{mayWith: indexASCIIFold(query, "with") >= 0}
		split.branches, split.all, split.mixed, split.union = parseTopLevelUnionBranches(ctx, query)
		return split
	})
}

// runCorrelatedSubquery runs a subquery body for a row: as a pipeline
// correlated with the row's values, and through the full executor with those
// values bound when the pipeline declines the body (a CALL subquery or a
// procedure call in it, …). EXISTS, COUNT and COLLECT all run their bodies
// here, so a body gives the same rows whichever of them wraps it.
func (e *StorageExecutor) runCorrelatedSubquery(ctx context.Context, query string, values map[string]interface{}) (*ExecuteResult, error) {
	// Correlated expression imports remain visible across a WITH horizon. The
	// existing context masks them when a nested CALL selects its own imports.
	// Without a WITH there is no dropping horizon and the row already owns them.
	shape := unionSplitFor(ctx, query)
	if shape.mayWith {
		imports := pipelineRow(values)
		for name := range values {
			if strings.HasPrefix(name, "$") || strings.HasPrefix(name, "\x00") {
				imports = make(pipelineRow, len(values))
				for variable, value := range values {
					if !strings.HasPrefix(variable, "$") && !strings.HasPrefix(variable, "\x00") {
						imports[variable] = value
					}
				}
				break
			}
		}
		ctx = withPipelineImports(ctx, imports)
	}
	// The expression's current lexical row owns its imports. A traversal's
	// ambient context may still bind the same name to an earlier endpoint;
	// it must not replace a quantifier/comprehension/reduce local in the body.
	// Without an ambient value scope the correlated executor already seeds
	// the pipeline from values, so it needs no additional context allocation.
	if len(valueBindingsFromContext(ctx)) != 0 {
		ctx = withValueBindings(ctx, values)
	}
	// A UNION body: each branch runs for the row, and the shared UNION
	// combiner (executeUnion) joins them, as for a top-level UNION.
	if shape.union {
		return e.executeUnion(ctx, query, shape.all, func(ctx context.Context, branch string) (*ExecuteResult, error) {
			return e.runCorrelatedSubquery(ctx, branch, values)
		})
	}
	correlated := e.correlatedSubqueryExecutor(ctx, values)
	outcome := correlated.executePipeline(ctx, query)
	if outcome.terminal() {
		return outcome.result, outcome.err
	}
	return correlated.executeInternal(ctx, query, getParamsFromContext(ctx))
}

// boundNodeLookupCount counts the rows of a body that is one labelled node
// pattern with a property map, MATCH (v:L {k: <expression>}) [WHERE …],
// whose variable the row doesn't bind, as Neo4j plans [NOT] EXISTS over it:
// SemiApply over a node index seek. The map's values are evaluated against
// the row, the candidates are the pipeline's own (its index seek, or its
// label scan), each is checked as the pipeline's node match checks it, and
// the WHERE runs on the row with the node, through the predicate plan
// already built for its text. EXISTS stops at the first match. It replaces
// a correlated pipeline run per row, which plans the WHERE's text again for
// every row; ok is false for any other body, a value of the map the row
// can't resolve, and under a temporal viewport. Execution failures are
// recorded and handled: callers must not retry a failed read as a new plan.
func (e *StorageExecutor) boundNodeLookupCount(ctx context.Context, body string, values map[string]interface{}, first bool) (int64, bool) {
	shape := clauseAnalysisFor(ctx, clauseAnalysisBoundNode, body, func(text string) boundNodeShape { return parseBoundNodeShape(ctx, text) })
	return e.countNodeLookup(ctx, shape, values, first, nil)
}

// countNodeLookup counts each matching node, or the matching paths from
// that node when a single hop follows the lookup.
func (e *StorageExecutor) countNodeLookup(ctx context.Context, shape boundNodeShape, values map[string]interface{}, first bool, paths func(*storage.Node) int64) (int64, bool) {
	if !shape.ok {
		return 0, false
	}
	if viewport, ok := TemporalViewportFromContext(ctx); ok && viewport.Enabled() {
		return 0, false
	}
	if shape.variable != "" {
		if _, bound := values[shape.variable]; bound {
			return 0, false
		}
	}
	properties := make(map[string]interface{}, len(shape.keys))
	for index, key := range shape.keys {
		value, resolved, err := e.evaluateRowValue(ctx, shape.values[index], values)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return 0, true
		}
		if !resolved {
			return 0, false
		}
		properties[key] = normalizePropValue(value)
	}
	pattern := nodePatternInfo{variable: shape.variable, labels: shape.labels, properties: properties}
	nodes, _, err := e.collectPipelineInitialNodeCandidates(ctx, pattern, "", pipelineMatchPhysicalHint{})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return 0, true
	}
	// The candidates and the set that drops duplicates count while the
	// semi-join runs (#1343).
	memory := memoryScopeFromContext(ctx)
	mark := memory.mark()
	defer memory.releaseSince(mark)
	if err := memory.grow(int64(len(nodes)) * (entityReferenceBytes + mapEntryBytes + stringHeaderBytes)); err != nil {
		recordExpressionFailure(ctx, err)
		return 0, true
	}
	hideSystemNodes := shouldHideSystemNodes(e.storage)
	seen := make(map[storage.NodeID]struct{}, len(nodes))
	var row map[string]interface{}
	var count int64
	for _, node := range nodes {
		if node == nil || (hideSystemNodes && isSystemNode(node)) {
			continue
		}
		if _, duplicate := seen[node.ID]; duplicate {
			continue
		}
		seen[node.ID] = struct{}{}
		if !mergeNodeHasLabels(node, pattern.labels) || !e.nodeMatchesProps(node, pattern.properties) {
			continue
		}
		if shape.where != "" {
			if row == nil {
				row = make(map[string]interface{}, len(values)+1)
				for name, value := range values {
					row[name] = value
				}
			}
			if shape.variable != "" {
				row[shape.variable] = node
			}
			if !e.evaluateRowPredicate(ctx, shape.where, row) {
				continue
			}
		}
		if paths == nil {
			count++
		} else {
			count += paths(node)
			if getExpressionFailure(ctx) != nil {
				return 0, true
			}
		}
		if first && count != 0 {
			return count, true
		}
	}
	return count, true
}

// boundNodeShape is the text part of boundNodeLookupCount: the node
// pattern's variable, labels and map (keys and value expressions), and the
// body's WHERE.
type boundNodeShape struct {
	variable string
	labels   []string
	keys     []string
	values   []string
	where    string
	ok       bool
}

func parseBoundNodeShape(ctx context.Context, body string) boundNodeShape {
	pattern := strings.TrimSpace(body)
	if hasPrefixFold(pattern, "MATCH ") {
		pattern = strings.TrimSpace(pattern[len("MATCH"):])
	}
	if clauses, ok := splitPipelineClauses(ctx, "MATCH "+pattern); !ok || len(clauses) != 1 || clauses[0].kind != pipelineClauseMatch {
		return boundNodeShape{}
	}
	where := ""
	if index := topLevelKeywordIndex(ctx, pattern, "WHERE"); index >= 0 {
		where = strings.TrimSpace(pattern[index+len("WHERE"):])
		pattern = strings.TrimSpace(pattern[:index])
	}
	if !strings.HasPrefix(pattern, "(") || findMatchingParen(pattern, 0) != len(pattern)-1 || containsRelationshipPattern(pattern) ||
		extractPathAssignmentVariable(pattern) != "" || indexASCIIFold(body, "shortestpath") >= 0 || indexASCIIFold(body, repeatableElementsFunction) >= 0 {
		return boundNodeShape{}
	}
	head, props := splitNodePatternProperties(pattern)
	// Plain labels only: a label expression, a dynamic label or an inline
	// WHERE is the pipeline's.
	if props == "" || strings.ContainsAny(head, "|&!%$()") || indexASCIIFold(head, "WHERE") >= 0 || indexASCIIFold(head, " IS ") >= 0 {
		return boundNodeShape{}
	}
	variable, labels, labelErr := parseNodeHead(head)
	if labelErr != nil || len(labels) == 0 {
		return boundNodeShape{}
	}
	inner, enclosed := stripEnclosingRowDelimiter(strings.TrimSpace(props), '{', '}')
	if !enclosed || strings.TrimSpace(inner) == "" {
		return boundNodeShape{}
	}
	shape := boundNodeShape{variable: variable, labels: labels, where: where, ok: true}
	seen := map[string]bool{}
	for _, pair := range splitTopLevelComma(inner) {
		separator := findTopLevelMapKeyValueSeparator(pair)
		if separator <= 0 {
			return boundNodeShape{}
		}
		key := normalizePropertyKey(strings.TrimSpace(pair[:separator]))
		value := strings.TrimSpace(pair[separator+1:])
		if key == "" || value == "" || seen[key] {
			return boundNodeShape{}
		}
		seen[key] = true
		shape.keys = append(shape.keys, key)
		shape.values = append(shape.values, value)
	}
	return shape
}

// boundChainReadPlan retains only syntax. Traversal state, graph reads and
// row/parameter-dependent property maps remain owned by each evaluation.
type boundChainReadPlan struct {
	pattern  string
	where    string
	matches  *TraversalMatch
	lookup   *boundNodeShape
	prune    *chainPrefixPrune
	admitted bool
}

// A labelled lookup followed by one fixed hop can reuse both the node
// candidate reader and the bound-chain visitor. Retain syntax only. More
// complex property expressions, additional maps and dynamic patterns must
// keep the correlated pipeline's binding and evaluation order.
func (e *StorageExecutor) planLookupChain(ctx context.Context, pattern, where string) boundChainReadPlan {
	end := findMatchingParen(pattern, 0)
	if end < 0 || strings.ContainsAny(pattern[end+1:], "{$*|&!%") || indexASCIIFold(pattern[end+1:], "WHERE") >= 0 {
		return boundChainReadPlan{}
	}
	lookup := parseBoundNodeShape(ctx, pattern[:end+1])
	if !lookup.ok || lookup.variable == "" || len(lookup.values) != 1 {
		return boundChainReadPlan{}
	}
	source, _, ok := rowPropertyChainShape(lookup.values[0])
	if !ok || source == lookup.variable {
		return boundChainReadPlan{}
	}
	match := e.parseTraversalPatternStructure(ctx, pattern)
	if match == nil || match.IsChained || match.Relationship.VariableLength ||
		match.Relationship.Variable != "" || len(match.Relationship.Types) != 1 ||
		match.EndNode.variable == "" || match.EndNode.variable == lookup.variable || match.EndNode.variable == source {
		return boundChainReadPlan{}
	}
	// The node lookup checks the row's actual property value. The traversal
	// must not compare it to the structure reader's placeholder.
	match.StartNode.properties = nil
	return boundChainReadPlan{where: where, lookup: &lookup, matches: match, admitted: true}
}

// boundChainCount evaluates a chain from a bound start or a single-hop
// property lookup. EXISTS stops at the first qualifying path. Unsupported
// shapes stay with the traversal kernel or correlated pipeline.
func (e *StorageExecutor) boundChainCount(ctx context.Context, body string, values map[string]interface{}, first bool) (int64, bool) {
	shape := clauseAnalysisFor(ctx, clauseAnalysisBoundChain, body, func(text string) boundChainReadPlan {
		pattern := strings.TrimSpace(text)
		if hasPrefixFold(pattern, "MATCH ") {
			pattern = strings.TrimSpace(pattern[len("MATCH"):])
		}
		if clauses, ok := splitPipelineClauses(ctx, "MATCH "+pattern); !ok || len(clauses) != 1 || clauses[0].kind != pipelineClauseMatch {
			return boundChainReadPlan{}
		}
		where := ""
		if index := topLevelKeywordIndex(ctx, pattern, "WHERE"); index >= 0 {
			where = strings.TrimSpace(pattern[index+len("WHERE"):])
			pattern = strings.TrimSpace(pattern[:index])
		}
		if !strings.HasPrefix(pattern, "(") || len(splitTopLevelComma(pattern)) != 1 || !containsRelationshipPattern(pattern) || len(edgeEndpointVariables(pattern)) > 0 ||
			extractPathAssignmentVariable(pattern) != "" ||
			indexASCIIFold(text, "shortestpath") >= 0 || indexASCIIFold(text, repeatableElementsFunction) >= 0 {
			return boundChainReadPlan{}
		}
		if !patternMapsAreConstant(pattern) {
			return e.planLookupChain(ctx, pattern, where)
		}
		shape := boundChainReadPlan{pattern: pattern, where: where, admitted: true}
		// Property maps and dynamic syntax must bind the current parameters,
		// including rewritten parameters of correlated internal statements.
		// Only value-free structure is immutable across this statement's rows.
		if !strings.ContainsAny(pattern, "{$") {
			shape.matches = e.parseTraversalPattern(ctx, pattern)
			shape.admitted = shape.matches != nil
		}
		if where != "" {
			// Prefix admission retains syntax only, including for property maps
			// whose values must be rebound by the full parser on every row.
			structure := shape.matches
			if structure == nil {
				structure = e.parseTraversalPatternStructure(ctx, pattern)
			}
			if structure != nil && structure.IsChained {
				prefix := *structure
				prefix.pruneWhere = where
				shape.prune = e.newChainPrefixPrune(ctx, &prefix)
				if shape.prune == nil {
					// Prepared but no conjunct is safe to evaluate early.
					shape.prune = &chainPrefixPrune{}
				}
			}
		}
		return shape
	})
	if !shape.admitted {
		return 0, false
	}
	matches := shape.matches
	if matches == nil {
		matches = e.parseTraversalPattern(ctx, shape.pattern)
	}
	if matches == nil || !chainVariablesBindEntities(matches, values) {
		return 0, false
	}
	if shape.lookup != nil {
		if _, bound := values[matches.EndNode.variable]; bound || e.fineGrainedGraph != nil || profileRuntimeFromContext(ctx) != nil {
			return 0, false
		}
		return e.countNodeLookup(ctx, *shape.lookup, values, first, func(seed *storage.Node) int64 {
			return e.countBoundPaths(ctx, shape, matches, seed, values, first)
		})
	}
	seed, _ := values[matches.StartNode.variable].(*storage.Node)
	if seed == nil {
		return 0, false
	}
	return e.countBoundPaths(ctx, shape, matches, seed, values, first), true
}

func (e *StorageExecutor) countBoundPaths(ctx context.Context, shape boundChainReadPlan, matches *TraversalMatch, seed *storage.Node, values map[string]interface{}, first bool) int64 {
	where := shape.where
	end, _ := values[matches.EndNode.variable].(*storage.Node)
	if end != nil || shape.prune != nil {
		// The retained structural plan is immutable; only this row binds its
		// endpoint. Carry it into the storage request rather than reading every
		// same-type relationship and deciding the pair's absence afterward.
		bound := *matches
		if end != nil {
			bound.boundEndNodeID = storage.NodeID(end.IdentityKey())
		}
		bound.preparedPrune = shape.prune
		matches = &bound
	}
	// Traversal already fixes the seed and enforces repeated node identity.
	// Only WHERE or another outer entity needs a materialized binding map.
	needsBindings := where != ""
	if !needsBindings {
		for name, value := range values {
			if name == matches.StartNode.variable {
				continue
			}
			switch value.(type) {
			case *storage.Node, *storage.Edge:
				needsBindings = true
			}
		}
	}
	qualifies := func(path PathResult) bool {
		if !needsBindings {
			return true
		}
		inner := e.buildPathContext(path, matches)
		correlated := true
		for name, node := range inner.nodes {
			if bound, isNode := values[name].(*storage.Node); isNode && (bound == nil || node == nil || bound.ID != node.ID) {
				correlated = false
				break
			}
		}
		for name, relationship := range inner.rels {
			if !correlated {
				break
			}
			if bound, isRel := values[name].(*storage.Edge); isRel && (bound == nil || relationship == nil || bound.ID != relationship.ID) {
				correlated = false
				break
			}
		}
		if !correlated {
			return false
		}
		if where != "" {
			// The WHERE sees the row's values with the path's bindings.
			row := make(map[string]interface{}, len(values)+len(inner.nodes)+len(inner.rels))
			for name, value := range values {
				row[name] = value
			}
			for name, node := range inner.nodes {
				row[name] = node
			}
			for name, relationship := range inner.rels {
				row[name] = relationship
			}
			if !e.evaluateRowPredicate(ctx, where, row) {
				return false
			}
		}
		return true
	}

	var count int64
	visit := func(path PathResult) bool {
		if qualifies(path) {
			count++
			return !first
		}
		return true
	}
	if matches.IsChained && len(matches.Segments) > 1 {
		e.traverseChainedGraphYield(ctx, matches, []*storage.Node{seed}, visit)
	} else {
		e.traverseFromNodeYield(ctx, seed, matches, visit)
	}
	return count
}

// patternMapsAreConstant reports whether every property map in a node or
// relationship pattern of pattern holds only literals and parameters
// ((n {id: 1}), ()-[:R {k: $k}]->()): boundChainCount's traversal matches
// those maps only. A map value that reads a variable ((n {id: r.prop}),
// (n {id: i + 1})) goes to the kernel or the pipeline, which evaluate it.
func patternMapsAreConstant(pattern string) bool {
	// With no map delimiter there is no value phase to classify. Keep this
	// common admission case out of the syntax-plan cache entirely.
	if !strings.Contains(pattern, "{") {
		return true
	}
	if constant, cached := patternMapsConstant.get(pattern); cached {
		return constant
	}
	constant := patternMapsAreConstantText(pattern)
	patternMapsConstant.put(pattern, constant)
	return constant
}

// patternMapsConstant caches patternMapsAreConstant by pattern text: a
// pattern is read once, not once per row.
var patternMapsConstant = newBoundedCache[string, bool](1024, boundedCacheStringShardIndex)

func patternMapsAreConstantText(pattern string) bool {
	depth := 0
	for index := 0; index < len(pattern); index++ {
		switch c := pattern[index]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			index = skipCypherQuotedText(pattern, index, c) - 1
		case '(', '[':
			depth++
		case ')', ']':
			depth--
		case '{':
			if depth <= 0 {
				continue
			}
			close := cyphertext.FindMatchingDelimiter(pattern, index, '{', '}', cyphertext.OpeningDelimiter)
			if close < 0 {
				return false
			}
			for _, pair := range splitTopLevelComma(pattern[index+1 : close]) {
				separator := findTopLevelMapKeyValueSeparator(pair)
				if separator <= 0 || !isConstantMapValue(pair[separator+1:]) {
					return false
				}
			}
			index = close
		}
	}
	return true
}

// isConstantMapValue reports a property map value that is a literal or a
// parameter.
func isConstantMapValue(value string) bool {
	value = strings.TrimSpace(value)
	if len(value) > 1 && value[0] == '$' && cyphertext.IsIdentifier(value[1:]) {
		return true
	}
	if inner, list := stripEnclosingRowDelimiter(value, '[', ']'); list {
		if strings.TrimSpace(inner) == "" {
			return true
		}
		for _, item := range splitTopLevelComma(inner) {
			if !isConstantMapValue(item) {
				return false
			}
		}
		return true
	}
	_, literal := parseLiteralValueFromComputedRow(value)
	return literal
}

// chainVariablesBindEntities reports whether every node and relationship
// variable of a parsed chain that the row binds holds an entity of that kind:
// boundChainCount compares the traversal with the row's nodes and
// relationships only.
func chainVariablesBindEntities(matches *TraversalMatch, values map[string]interface{}) bool {
	node := func(info nodePatternInfo) bool {
		if info.variable == "" {
			return true
		}
		value, bound := values[info.variable]
		if !bound {
			return true
		}
		_, isNode := value.(*storage.Node)
		return isNode
	}
	relationship := func(pattern RelationshipPattern) bool {
		if pattern.Variable == "" {
			return true
		}
		value, bound := values[pattern.Variable]
		if !bound {
			return true
		}
		_, isEdge := value.(*storage.Edge)
		return isEdge
	}
	if !node(matches.StartNode) || !node(matches.EndNode) || !relationship(matches.Relationship) {
		return false
	}
	for _, info := range matches.IntermediateNodes {
		if !node(info) {
			return false
		}
	}
	for _, segment := range matches.Segments {
		if !node(segment.FromNode) || !node(segment.ToNode) || !relationship(segment.Relationship) {
			return false
		}
	}
	return true
}

// entityRow is the row an expression evaluated over node and relationship
// bindings sees, as its subqueries see it: the value scope of ctx (the row's
// other values, a comprehension's or quantifier's variable) with the nodes
// and relationships, which shadow it. Every subquery the node and
// relationship evaluator runs reads its row from here.
func entityRow(ctx context.Context, nodes map[string]*storage.Node, rels map[string]*storage.Edge) pipelineRow {
	values := pipelineRow(valueBindingsLayer(ctx, len(nodes)+len(rels)))
	for name, node := range nodes {
		values[name] = node
	}
	for name, relationship := range rels {
		values[name] = relationship
	}
	return values
}

// entityRowWithPaths is entityRow with the path variables bound too, as a
// path is in a pipeline row.
func (e *StorageExecutor) entityRowWithPaths(ctx context.Context, nodes map[string]*storage.Node, rels map[string]*storage.Edge, paths map[string]*PathResult) pipelineRow {
	values := entityRow(ctx, nodes, rels)
	for name, path := range paths {
		if path != nil {
			values[name] = e.pathContextRowValue(ctx, path)
		}
	}
	return values
}

// entityBindings splits a row's node and relationship values out of it.
func entityBindings(values map[string]interface{}) (map[string]*storage.Node, map[string]*storage.Edge) {
	nodes := make(map[string]*storage.Node)
	rels := make(map[string]*storage.Edge)
	for name, value := range values {
		switch entity := value.(type) {
		case *storage.Node:
			if entity != nil {
				nodes[name] = entity
			}
		case *storage.Edge:
			if entity != nil {
				rels[name] = entity
			}
		}
	}
	return nodes, rels
}

// containsIdentifierWord reports whether name occurs in text as a whole word.
func containsIdentifierWord(text, name string) bool {
	if name == "" {
		return false
	}
	for from := 0; from < len(text); {
		index := strings.Index(text[from:], name)
		if index < 0 {
			return false
		}
		start := from + index
		end := start + len(name)
		if (start == 0 || !cyphertext.NamePartAt(text, start-1)) && (end == len(text) || !cyphertext.NamePartAt(text, end)) {
			return true
		}
		from = start + 1
	}
	return false
}

// boundDegreePattern is a COUNT body that is one directed hop from a bound
// node to an anonymous, unlabelled node with no properties and no WHERE:
// [MATCH] (v)-[:T|U]->(), (v)<-[:T]-(), ()-[:T]->(v), with the arrows in
// either spelling (-->, -[r]->). The hop's inside is read as CREATE, MERGE
// and MATCH read it (relationshipDeclarationOf), so its types are the
// identities they were created with; its count is the node's degree, unless
// the relationship variable is bound in the row (boundDegreeCount).
var boundDegreePattern = regexp.MustCompile(`^(?i:MATCH\s+)?(?:\(\s*([A-Za-z_]\w*)\s*\)\s*(<?)-(\[[^\[\]]*\])?-(>?)\s*\(\s*\)|\(\s*\)\s*(<?)-(\[[^\[\]]*\])?-(>?)\s*\(\s*([A-Za-z_]\w*)\s*\))\s*$`)

// boundDegreeShape is a parsed boundDegreePattern body: the bound variable,
// the hop's direction from it and its relationship types. ok is false for any
// other body.
type boundDegreeShape struct {
	variable     string
	relationship string // the hop's relationship variable, or ""
	outgoing     bool
	types        []string
	ok           bool
}

// boundDegreeShapes caches parsed COUNT bodies; a body is parsed once, not
// once per row.
var boundDegreeShapes = newBoundedCache[string, boundDegreeShape](1024, boundedCacheStringShardIndex)

// parseBoundDegreeShape parses body as a boundDegreePattern (cached).
func parseBoundDegreeShape(body string) boundDegreeShape {
	if shape, cached := boundDegreeShapes.get(body); cached {
		return shape
	}
	shape := parseBoundDegreeShapeText(body)
	boundDegreeShapes.put(body, shape)
	return shape
}

// parseBoundDegreeShapeText reads a boundDegreePattern body. The hop's
// relationship inside is relationshipDeclarationOf's, so a type keeps the
// identity it was created with: a '|' inside a backtick-quoted type is part of
// that type and not an alternation, and a doubled backtick is one backtick
// (#1486). A length, a property map, a dynamic type or a declaration naming no
// type is not a degree, and the traversal kernel applies it.
func parseBoundDegreeShapeText(body string) boundDegreeShape {
	trimmed := strings.TrimSpace(body)
	if len(trimmed) == 0 || strings.ContainsAny(trimmed, "{*,") {
		return boundDegreeShape{}
	}
	match := boundDegreePattern.FindStringSubmatchIndex(trimmed)
	if match == nil {
		return boundDegreeShape{}
	}
	// Keep captures as source spans: materializing the regexp's string-slice
	// duplicates every capture even though the degree shape retains only two.
	capture := func(group int) string {
		start, end := match[2*group], match[2*group+1]
		if start < 0 {
			return ""
		}
		return trimmed[start:end]
	}
	variable, declaration := capture(1), capture(3)
	outgoing := capture(2) == "" && capture(4) == ">"
	incoming := capture(2) == "<" && capture(4) == ""
	if variable == "" {
		// ()-[:T]->(v) is an incoming hop of v.
		variable, declaration = capture(8), capture(6)
		outgoing = capture(5) == "<" && capture(7) == ""
		incoming = capture(5) == "" && capture(7) == ">"
	}
	if outgoing == incoming {
		return boundDegreeShape{}
	}
	shape := boundDegreeShape{variable: variable, outgoing: outgoing, ok: true}
	if declaration == "" {
		return shape
	}
	read := relationshipDeclarationOf(declaration[1 : len(declaration)-1])
	if read.hasLength || read.lengthInvalid || read.properties != "" ||
		read.invalidType != "" || hasDynamicToken(read.typeText) ||
		read.hasColon && len(read.types) == 0 ||
		read.variable != "" && !cyphertext.IsIdentifier(read.variable) {
		return boundDegreeShape{}
	}
	shape.relationship = read.variable
	shape.types = read.types
	return shape
}

// boundDegreeCount counts COUNT { (v)-[:T]->() } for a node bound in values
// from its adjacency, without the traversal kernel. It takes only the exact
// boundDegreePattern shape: a far end with a label, properties or a WHERE,
// more hops, or an undirected hop go through the kernel, which applies them.
func (e *StorageExecutor) boundDegreeCount(ctx context.Context, body string, values map[string]interface{}) (int64, bool) {
	shape := parseBoundDegreeShape(body)
	if !shape.ok {
		return 0, false
	}
	node, ok := values[shape.variable].(*storage.Node)
	if !ok || node == nil {
		return 0, false
	}
	if shape.relationship != "" {
		// A relationship variable bound in the row restricts the hop to
		// that relationship: not a degree (#1055).
		if _, bound := values[shape.relationship]; bound {
			return 0, false
		}
	}
	return e.nodeDegreeCount(ctx, node, shape), true
}

// nodeDegreeCount is the degree of node along shape's direction and types.
func (e *StorageExecutor) nodeDegreeCount(ctx context.Context, node *storage.Node, shape boundDegreeShape) int64 {
	store := e.getStorage(ctx)
	var edges []*storage.Edge
	var err error
	if shape.outgoing {
		edges, err = readMutationAdjacentEdges(ctx, store, statementAdjacentRead(ctx, storage.AdjacentEdgeRead{Node: node.ID, Types: shape.types}))
	} else {
		edges, err = readMutationAdjacentEdges(ctx, store, statementAdjacentRead(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: node.ID, Types: shape.types}))
	}
	if err != nil {
		recordExpressionFailure(ctx, err)
		return 0
	}
	// This fast path stands in for (node)-->() or (node)<--(). An
	// adjacency terminating at a relationship cannot bind the empty ().
	var count int64
	for _, edge := range edges {
		other := edge.EndNode
		if !shape.outgoing {
			other = edge.StartNode
		}
		if _, relationship := storage.ParseEdgeEndpointID(other); !relationship {
			count++
		}
	}
	return count
}

// collectProjectionOrigin preserves the established diagnostics of a declared
// projection and an observed result while both enforce one COLLECT contract.
type collectProjectionOrigin uint8

const (
	declaredCollectProjection collectProjectionOrigin = iota
	observedCollectProjection
)

func collectProjectionError(columns int, wildcard bool, origin collectProjectionOrigin) error {
	if !wildcard && columns == 1 {
		return nil
	}
	message := localization.CypherSubqueriesCollectProjection()
	if origin == observedCollectProjection && !wildcard {
		message = localization.CypherSubqueriesCollectSingleColumn(columns)
	}
	return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidCollectSubquery", message)
}
