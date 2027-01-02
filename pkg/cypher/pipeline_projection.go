package cypher

// Pipeline projection owns WITH/RETURN plans, aggregation, ordering and result windows.

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"slices"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// withClausePlan is what the projection operator reads from a WITH that groups,
// orders or cuts its rows.
type withClausePlan struct {
	text       string
	order      []orderByTerm
	where      string
	distinct   bool
	wildcard   bool // WITH * and no item beside it
	items      []projectionItemSource
	projection *returnProjectionPlan
}

func readWithClausePlan(ctx context.Context, clause pipelineClause) *withClausePlan {
	// The clause is scanned with its keyword, which tells a keyword-named
	// first item from a clause (WITH with WHERE with = 3, #894).
	body := strings.TrimSpace(clause.text)
	plan := &withClausePlan{text: body, order: parseOrderByTerms(ctx, body),
		items: projectionItemsFromSyntax(clause.syntax), projection: projectionPlanFromSyntax(clause.syntax)}
	if where := topLevelKeywordIndex(ctx, body, "WHERE"); where >= 0 {
		plan.where = strings.TrimSpace(body[where+len("WHERE"):])
		body = strings.TrimSpace(body[:where])
	}
	for _, keyword := range []string{"ORDER BY", "SKIP", "LIMIT"} {
		if index := topLevelKeywordIndex(ctx, body, keyword); index >= 0 {
			body = strings.TrimSpace(body[:index])
		}
	}
	body, plan.distinct = cutDistinct(pipelineClauseBody(body, "WITH"))
	plan.wildcard = strings.TrimSpace(body) == "*"
	return plan
}

// pipelineApplyWith drops / renames binding keys according to a WITH clause.
// Supports:
//   - plain variables:     `WITH a, b`            carries each forward
//   - map placeholder:     `WITH o, {}`           drops the {} projection
//   - variable → alias:    `WITH a AS b`          renames
//   - expression → alias:  `WITH a.name AS n`     evaluates a row expression
//   - aggregate pass-thru: `WITH count(*) AS c`   counts current rows
//
// Projection expressions use the same row-expression operator as WHERE,
// RETURN, and ORDER BY so list, map, property, and postfix operations cannot
// diverge between pipeline clauses.
//
// A nil source means the rows are already materialized, so the row source is
// derived from them; a caller with a replayable source passes it explicitly.
func (e *StorageExecutor) pipelineApplyWith(ctx context.Context, rows []pipelineRow, clause pipelineClause, source pipelineRowSource, rowsValidated bool) ([]pipelineRow, bool) {
	windowed := false
	if source == nil {
		if rows, windowed = e.openWithWindow(ctx, clause, rows); !windowed && getExpressionFailure(ctx) != nil {
			return nil, false
		}
	}
	return e.pipelineApplyOpenedWith(ctx, rows, clause, source, rowsValidated, windowed)
}

// openWithWindow is openReturnWindow for a WITH over collected rows: without
// ORDER BY, DISTINCT and aggregation it returns the rows of the clause's window,
// and true. The clause is then applied without its window.
func (e *StorageExecutor) openWithWindow(ctx context.Context, clause pipelineClause, rows []pipelineRow) ([]pipelineRow, bool) {
	if pipelinePaginationExpression(ctx, clause.text, "SKIP") == "" && pipelinePaginationExpression(ctx, clause.text, "LIMIT") == "" {
		return rows, false
	}
	plan := pipelineClauseProjection(ctx, clause)
	if plan == nil || !plan.valid {
		return rows, false
	}
	follows := plan.windowFollowsProjection(ctx)
	if follows && !stableWindow(ctx, clause.text) {
		return rows, false // the clause draws it once, behind its projection
	}
	window, ok := e.clauseWindow(ctx, clause.text, rows)
	if !ok || follows && !plan.asksForNothing(ctx, window) {
		return rows, false
	}
	return sliceRows(rows, window.skip, window.limit), !follows
}

// pipelineApplyOpenedWith is pipelineApplyWith for rows that openWithWindow has
// cut to the clause's window when windowed is set.
func (e *StorageExecutor) pipelineApplyOpenedWith(ctx context.Context, rows []pipelineRow, clause pipelineClause, source pipelineRowSource, rowsValidated, windowed bool) ([]pipelineRow, bool) {
	if source == nil {
		source = pipelineRowsSource(rows)
	}
	if plan, ok := parsePipelineRowWith(ctx, clause); ok {
		plan.retainRows, plan.skipValidation = true, true
		out := make([]pipelineRow, 0, len(rows))
		if !e.pipelineWithRowSource(ctx, pipelineRowsSource(rows), plan)(func(projected pipelineRow) bool {
			out = append(out, projected)
			return true
		}) {
			return nil, false
		}

		return out, true
	}
	plan := clauseTailFor(ctx, []pipelineClause{clause}).withPlan(ctx)
	orderTerms := plan.order
	window, ok := rowWindow{limit: -1}, true
	if !windowed {
		if window, ok = e.clauseWindow(ctx, plan.text, rows); !ok {
			return nil, false
		}
	}
	if window.limit == 0 && len(orderTerms) == 0 {
		return []pipelineRow{}, true // no row, not even that of an aggregate over none
	}
	withSkip, withLimit := window.skip, window.limit
	postWithWhere := plan.where
	// WITH … [ORDER BY …] SKIP / LIMIT n WHERE p filters the rows SKIP /
	// LIMIT keep, as Neo4j does ("take the first n, then filter"). Without
	// SKIP / LIMIT the filter can run per row, before ordering: the result is
	// the same.
	windowedWhere := ""
	if postWithWhere != "" && (withSkip > 0 || withLimit >= 0) {
		windowedWhere, postWithWhere = postWithWhere, ""
	}
	withDistinct := plan.distinct
	if plan.wildcard {
		out := make([]pipelineRow, 0, len(rows))
		for _, row := range rows {
			projected := make(pipelineRow, len(row))
			for name, value := range row {
				projected[name] = value
			}
			out = append(out, projected)
		}
		if withDistinct {
			// WITH DISTINCT * keeps one row per distinct set of the
			// variables in scope (#883).
			out = deduplicatePipelineRows(memoryScopeFromContext(ctx), out, pipelineWildcardColumns(out))
		}
		out = e.filterPipelineRows(ctx, out, postWithWhere)
		if !e.orderPipelineRows(ctx, out, orderTerms) {
			return nil, false
		}
		return e.filterPipelineRows(ctx, sliceRows(out, withSkip, withLimit), windowedWhere), true
	}
	// The clause's items are the ones its retained syntax owns: the *, every
	// alias and each aggregate/distinct product come from that occurrence, not
	// from a recomposed RETURN item (#883).
	items := plan.items
	if len(items) == 0 {
		return rows, true
	}
	retained := plan.projection
	if !retained.valid {
		return nil, false
	}
	explicit := items
	if explicit[0].star {
		explicit = explicit[1:]
	}
	if retained.star {
		// WITH *, items: the * is every variable in scope (#883).
		retained = retained.withStarExpanded(pipelineWildcardColumns(rows))
	}

	type withProjection struct {
		expr            string
		alias           string
		aggregate       bool
		aggregateName   string
		aggregateExpr   string
		distinct        bool
		expressionStart int
	}
	projections := make([]withProjection, 0, len(retained.projections))
	projectionAliases := make([]string, 0, len(retained.projections))
	hasAggregate := false
	explicitStart := len(retained.projections) - len(explicit)
	for index, item := range retained.projections {
		rawItem := ""
		if index >= explicitStart {
			rawItem = strings.TrimSpace(explicit[index-explicitStart].syntax.Text())
			if rawItem == "" || rawItem == "{}" {
				continue
			}
		}
		if item.expr == "" {
			return nil, false
		}
		if item.isAggr && (index < explicitStart || explicit[index-explicitStart].as < 0) {
			return nil, false
		}
		projections = append(projections, withProjection{item.expr, item.alias, item.isAggr, item.aggregateName, item.aggregateExpr, item.distinct, item.expressionStart})
		projectionAliases = append(projectionAliases, item.alias)
		hasAggregate = hasAggregate || item.isAggr
	}
	if hasAggregate {
		aggregates := make([]returnProjection, len(projections))
		for index, projection := range projections {
			// The item's retained expression origin travels with the
			// aggregation, as it does on the row plan below: an aggregating
			// projection reports a program at the occurrence that was written.
			aggregates[index] = returnProjection{expr: projection.expr, alias: projection.alias, isAggr: projection.aggregate, expressionStart: projection.expressionStart}
		}
		groups, ok := e.pipelineAggregateGroups(ctx, source, aggregates, rowsValidated)
		if !ok {
			return nil, false
		}
		if len(orderTerms) > 0 {
			expressions := make([]string, len(projections))
			for index, projection := range projections {
				expressions[index] = projection.expr
			}
			orderTerms = alignOrderTerms(orderTerms, expressions)
		}

		out := make([]pipelineRow, 0, len(groups))
		needsOrderScopes := len(orderTerms) > 0 || postWithWhere != "" || withDistinct || windowedWhere != ""
		var orderScopes []pipelineRow
		if needsOrderScopes {
			orderScopes = make([]pipelineRow, 0, len(groups))
		}
		for _, group := range groups {
			newRow := pipelineRow{}
			var projectedExpressions pipelineRow
			if needsOrderScopes {
				projectedExpressions = make(pipelineRow, len(projections))
			}
			for name, value := range group.first {
				if strings.HasPrefix(name, "$") {
					newRow[name] = value
				}
			}
			for index, projection := range projections {
				value, ok := group.value(ctx, e, index, projection.expressionStart)
				if !ok {
					pipelineItemUnevaluable(ctx, projection.expr)
					return nil, false
				}
				newRow[projection.alias] = value
				if needsOrderScopes {
					projectedExpressions[projection.expr] = value
				}
			}
			carryPipelineRowImports(newRow, group.first, pipelineImports(ctx))
			if !needsOrderScopes {
				out = append(out, newRow)
				continue
			}
			orderScope := scopeAfterProjection(make(pipelineRow, len(group.first)+len(projectedExpressions)+len(newRow)), group.first, newRow)
			for expression, value := range projectedExpressions {
				nameProjectedExpression(orderScope, newRow, expression, value)
			}
			if postWithWhere != "" && !e.evaluateWithWhereCondition(ctx, postWithWhere, orderScope) {
				continue
			}
			out = append(out, newRow)
			orderScopes = append(orderScopes, orderScope)
		}
		if withDistinct {
			out, orderScopes = deduplicatePipelineRowsWithScopes(memoryScopeFromContext(ctx), out, orderScopes, projectionAliases)
		}
		if !e.orderPipelineRowsWithScopes(ctx, out, orderScopes, orderTerms) {
			return nil, false
		}
		return e.filterPipelineWindow(ctx, out, orderScopes, withSkip, withLimit, windowedWhere), true
	}

	orderedExpressions := orderedProjectionExpressions(orderTerms, len(projections), func(index int) (string, string) {
		return projections[index].expr, projections[index].alias
	})
	out := make([]pipelineRow, 0, len(rows))
	needsOrderScopes := len(orderTerms) > 0 || withDistinct || windowedWhere != ""
	var orderScopes []pipelineRow
	if needsOrderScopes {
		orderScopes = make([]pipelineRow, 0, len(rows))
	}
	rowPlan := pipelineRowWith{where: postWithWhere, imports: pipelineImports(ctx)}
	for _, projection := range projections {
		rowPlan.projections = append(rowPlan.projections, pipelineRowProjection{expression: projection.expr, alias: projection.alias, expressionStart: projection.expressionStart})
	}
	rowPlan.retainRows, rowPlan.skipValidation = true, true
	if needsOrderScopes {
		rowPlan.observeScope = func(newRow, scope pipelineRow) {
			for _, ordered := range orderedExpressions {
				nameProjectedExpression(scope, newRow, ordered.expression, newRow[ordered.alias])
			}
			orderScopes = append(orderScopes, scope)
		}
	}
	if !e.pipelineWithRowSource(ctx, pipelineRowsSource(rows), rowPlan)(func(newRow pipelineRow) bool {
		out = append(out, newRow)
		return true
	}) {
		return nil, false
	}

	if withDistinct {
		out, orderScopes = deduplicatePipelineRowsWithScopes(memoryScopeFromContext(ctx), out, orderScopes, projectionAliases)
	}
	if !e.orderPipelineRowsWithScopes(ctx, out, orderScopes, orderTerms) {
		return nil, false
	}
	return e.filterPipelineWindow(ctx, out, orderScopes, withSkip, withLimit, windowedWhere), true
}

// filterPipelineWindow applies SKIP / LIMIT to rows, then keeps the rows of
// the window whose scope (the row's projected and incoming values) satisfies
// whereClause: the WHERE after WITH … SKIP / LIMIT.
func (e *StorageExecutor) filterPipelineWindow(ctx context.Context, rows, scopes []pipelineRow, skip, limit int, whereClause string) []pipelineRow {
	if whereClause == "" {
		return sliceRows(rows, skip, limit)
	}
	start, end := 0, len(rows)
	if skip > 0 {
		start = skip
		if start > end {
			start = end
		}
	}
	if limit >= 0 && limit < end-start {
		end = start + limit
	}
	filtered := make([]pipelineRow, 0, end-start)
	for index := start; index < end; index++ {
		if e.evaluateWithWhereCondition(ctx, whereClause, map[string]interface{}(scopes[index])) {
			filtered = append(filtered, rows[index])
		}
	}
	return filtered
}

func pipelinePaginationExpression(ctx context.Context, body, keyword string) string {
	read := clauseAnalysisFor(ctx, clauseAnalysisPagination, body, func(text string) (read struct{ skip, limit string }) {
		if containsFold(text, "SKIP") {
			read.skip = readPaginationExpression(ctx, text, "SKIP")
		}
		if containsFold(text, "LIMIT") {
			read.limit = readPaginationExpression(ctx, text, "LIMIT")
		}
		return read
	})
	if keyword == "SKIP" {
		return read.skip
	}
	return read.limit
}

func readPaginationExpression(ctx context.Context, body, keyword string) string {
	index := topLevelKeywordIndex(ctx, body, keyword)
	if index < 0 {
		return ""
	}
	expression := strings.TrimSpace(body[index+len(keyword):])
	end := len(expression)
	// WITH … SKIP / LIMIT n WHERE p: the WHERE isn't part of n.
	for _, nextKeyword := range []string{"SKIP", "LIMIT", "ORDER BY", "WHERE"} {
		if nextIndex := topLevelKeywordIndex(ctx, expression, nextKeyword); nextIndex >= 0 && nextIndex < end {
			end = nextIndex
		}
	}
	return strings.TrimSpace(expression[:end])
}

func (e *StorageExecutor) evaluatePipelinePagination(ctx context.Context, keyword, expression string, rows []pipelineRow) (int, bool) {
	// SKIP / LIMIT see the statement's parameters ($l) whatever the
	// projection kept in the row.
	values := e.parameterRow(ctx)
	if len(rows) > 0 {
		for name, value := range rows[0] {
			values[name] = value
		}
	}
	value, evaluated := e.evaluateRowExpressionWithContext(ctx, expression, values)
	integer, err := checkedPaginationValue(keyword, value, evaluated)
	if err != nil {
		// Stable bounds also reach speculative cardinality checks before a
		// transactional CALL. Their owner reports errors when the operator
		// opens. Only volatile bounds bypass that validation.
		if !stablePagination(ctx, expression) {
			recordExpressionFailure(ctx, err)
		}
		return 0, false
	}
	return integer, true
}

// orderPipelineRows applies every ORDER BY term lexicographically. WITH has
// already materialized its projection at this point, so aliases and retained
// entity properties resolve from the same scope exposed to the next clause.
func (e *StorageExecutor) orderPipelineRows(ctx context.Context, rows []pipelineRow, terms []orderByTerm) bool {
	return e.orderPipelineRowsWithScopes(ctx, rows, rows, terms)
}

// orderedProjection is a projection expression an ORDER BY term repeats, with
// the alias of the projected column.
type orderedProjection struct {
	expression string
	alias      string
}

// nameProjectedExpression lets the text of a projected expression, which ORDER BY can
// repeat, stand for its value in scope. A name that the clause projects keeps its own.
func nameProjectedExpression(scope, projected pipelineRow, expression string, value interface{}) {
	if _, named := projected[expression]; !named {
		scope[expression] = value
	}
}

// orderedProjectionExpressions returns the projection items (count of them,
// read by item) whose expression an ORDER BY term repeats, as in
// RETURN size(n.s) AS n ORDER BY size(n.s). Neo4j orders such a term by the
// projected column even when an alias shadows a variable of the expression,
// so the order scope maps the expression text to the projected value, as the
// aggregating WITH does. Nil when no term repeats one.
func orderedProjectionExpressions(terms []orderByTerm, count int, item func(index int) (expression, alias string)) []orderedProjection {
	var ordered []orderedProjection
	for _, term := range terms {
		column := strings.TrimSpace(term.column)
		for index := 0; index < count; index++ {
			expression, alias := item(index)
			if expression != alias && strings.TrimSpace(expression) == column {
				ordered = append(ordered, orderedProjection{expression: column, alias: alias})
				break
			}
		}
	}
	return ordered
}

// alignOrderTerms respells the aggregate calls of ORDER BY terms as the
// projection expressions (expressions) spell them, and a term that is a
// projection expression up to that spelling and whitespace as that
// expression: COUNT(*) DESC after RETURN k, count(*) AS c reads count(*).
// The order scope maps a projection's text to its value, so the term then
// reads the projected value, as in Neo4j, where a function name's case and
// the whitespace between tokens don't change an expression. Terms are
// returned unchanged (not copied) when nothing differs.
func alignOrderTerms(terms []orderByTerm, expressions []string) []orderByTerm {
	spellings := aggregateCallSpellings(expressions)
	var aligned []orderByTerm
	for index, term := range terms {
		column := respellAggregateCalls(term.column, spellings)
		key := stripExpressionWhitespace(column)
		for _, expression := range expressions {
			if expression != column && stripExpressionWhitespace(expression) == key {
				column = expression
				break
			}
		}
		if column == term.column {
			continue
		}
		if aligned == nil {
			aligned = append([]orderByTerm(nil), terms...)
		}
		aligned[index].column = column
	}
	if aligned == nil {
		return terms
	}
	return aligned
}

// aggregateCallSpellings maps the key (aggregateCallKey) of each aggregate
// call in expressions to its text there. Nil when there is none.
func aggregateCallSpellings(expressions []string) map[string]string {
	var spellings map[string]string
	for _, expression := range expressions {
		for _, call := range semanticAggregateCalls(expression) {
			if spellings == nil {
				spellings = make(map[string]string)
			}
			spellings[aggregateCallKey(call)] = call
		}
	}
	return spellings
}

// respellAggregateCalls writes each aggregate call of text that spellings
// holds as spellings spells it: COUNT(distinct n) as count(DISTINCT n).
func respellAggregateCalls(text string, spellings map[string]string) string {
	for _, call := range semanticAggregateCalls(text) {
		if spelling, ok := spellings[aggregateCallKey(call)]; ok && spelling != call {
			text = strings.Replace(text, call, spelling, 1)
		}
	}
	return text
}

// aggregateCallKey is an aggregate call with its function name and a
// leading DISTINCT upper-cased and whitespace outside quotes removed: two
// calls with one key are one expression. call is a call semanticAggregateCalls
// found: a name, then its parenthesized arguments.
func aggregateCallKey(call string) string {
	open := strings.IndexByte(call, '(')
	arguments := strings.TrimSpace(call[open+1:])
	if len(arguments) > len("DISTINCT") && strings.EqualFold(arguments[:len("DISTINCT")], "DISTINCT") && !cyphertext.NamePartAt(arguments, len("DISTINCT")) {
		arguments = "DISTINCT " + arguments[len("DISTINCT"):]
	}
	return upperASCII(strings.TrimSpace(call[:open])) + "(" + stripExpressionWhitespace(arguments)
}

// stripExpressionWhitespace removes the whitespace outside quoted text, but
// for one space between two identifier characters, so NOT a stays apart
// from NOTa.
func stripExpressionWhitespace(expression string) string {
	expression = strings.TrimSpace(expression)
	if strings.IndexFunc(expression, cyphertext.IsWhitespace) < 0 {
		return expression
	}
	var stripped strings.Builder
	stripped.Grow(len(expression))
	for index := 0; index < len(expression); index++ {
		if end, quoted := skipCypherLexicalToken(expression, index); quoted {
			stripped.WriteString(expression[index:end])
			index = end - 1
			continue
		}
		current := expression[index]
		switch {
		case cyphertext.IsWhitespaceAt(expression, index):
			next := index + 1
			for next < len(expression) && cyphertext.IsWhitespaceAt(expression, next) {
				next++
			}
			if cyphertext.NamePartAt(expression, index-1) && cyphertext.NamePartAt(expression, next) {
				stripped.WriteByte(' ')
			}
			index = next - 1
			continue
		}
		stripped.WriteByte(current)
	}
	return stripped.String()
}

// pipelineMaterializedCancelCheck is the number of rows, or sorted entries,
// between caller-cancellation observations in a materialized operator: the
// work stays interruptible without a context lookup per copied value.
const pipelineMaterializedCancelCheck = 1024

// orderPipelineRowsWithScopes is orderPipelineRows with each row's terms
// evaluated in scopes[i]. A term the row evaluator can't resolve returns
// false; when an operator of it failed (1/0, a runtime TypeError) that failure
// is recorded as the statement's error, as for a projection item.
//
// The keys, the ordering and the rows' copy-back observe the caller's
// cancellation and stop with it, recording its error: a materialized ORDER BY
// never keeps sorting rows its caller no longer waits for.
func (e *StorageExecutor) orderPipelineRowsWithScopes(ctx context.Context, rows, scopes []pipelineRow, terms []orderByTerm) bool {
	if len(terms) == 0 || len(rows) == 0 {
		return true
	}
	if len(rows) != len(scopes) {
		return false
	}
	if err := ctx.Err(); err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	type orderValue struct {
		values []interface{}
		row    pipelineRow
		scope  pipelineRow
	}
	// Keep the row and its expression scope together: a windowed WITH WHERE
	// must filter the same binding that ordering selected. Charge both refs
	// along with the slice header and keys before allocating the entries.
	if memoryScopeFromContext(ctx).grow(int64(len(rows))*(sliceHeaderBytes+2*pipelineRowExtraBytes+int64(len(terms))*valueSlotBytes)) != nil {
		return false
	}
	ordered := make([]orderValue, 0, len(rows))
	for index, row := range rows {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return false
		}
		values := make([]interface{}, len(terms))
		for termIndex, term := range terms {
			// The projections' evaluator: subquery values (COUNT { … }) and
			// recorded failures behave as in a RETURN item.
			value, ok := e.evaluateRowExpressionWithContext(ctx, term.column, scopes[index])
			if !ok {
				return false
			}
			values[termIndex] = value
		}
		ordered = append(ordered, orderValue{values: values, row: row, scope: scopes[index]})
	}
	less := func(left, right orderValue) bool {
		return comparePipelineOrderKeys(left.values, right.values, terms) < 0
	}
	changed, ok := stablePipelineOrder(ctx, len(ordered), func(left, right int) bool {
		return less(ordered[left], ordered[right])
	}, func(left, right int) {
		ordered[left], ordered[right] = ordered[right], ordered[left]
	})
	if !ok || !changed {
		return ok
	}
	for index := range rows {
		if index%pipelineMaterializedCancelCheck == 0 {
			if err := ctx.Err(); err != nil {
				recordExpressionFailure(ctx, err)
				return false
			}
		}
		rows[index] = ordered[index].row
		scopes[index] = ordered[index].scope
	}
	return true
}

// stablePipelineOrder leaves an already sorted input in place. Otherwise tied
// rows keep their incoming order and cancellation stops the comparer and moves.
func stablePipelineOrder(ctx context.Context, count int, less func(int, int) bool, swap func(int, int)) (changed, ok bool) {
	check := func() bool {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return false
		}
		return true
	}
	if !check() {
		return false, false
	}
	for index := 1; index < count; index++ {
		if index%pipelineMaterializedCancelCheck == 0 && !check() {
			return false, false
		}
		if less(index, index-1) {
			sorter := inPlaceStableSort{less: less, swap: swap, check: check, budget: pipelineMaterializedCancelCheck}
			return true, sorter.stable(count)
		}
	}
	return false, true
}

func comparePipelineOrderValue(left, right interface{}, descending bool) int {
	order := compareValuesForSort(left, right)
	if descending {
		return -order
	}
	return order
}

func comparePipelineOrderKeys(left, right []interface{}, terms []orderByTerm) int {
	for i, term := range terms {
		if order := comparePipelineOrderValue(left[i], right[i], term.descending); order != 0 {
			return order
		}
	}
	return 0
}

func (e *StorageExecutor) filterPipelineRows(ctx context.Context, rows []pipelineRow, whereClause string) []pipelineRow {
	if whereClause == "" {
		return rows
	}
	filtered := rows[:0]
	for _, row := range rows {
		if e.evaluateWithWhereCondition(ctx, whereClause, map[string]interface{}(row)) {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func deduplicatePipelineRows(memory *memoryScope, rows []pipelineRow, columns []string) []pipelineRow {
	unique, _ := deduplicatePipelineRowsWithScopes(memory, rows, rows, columns)
	return unique
}

// deduplicatePipelineRowsWithScopes keeps the first row of each distinct
// tuple of columns; each kept tuple counts against memory's limit, and going
// over stops the deduplication (the statement fails with the limit's
// error, #1343).
func deduplicatePipelineRowsWithScopes(memory *memoryScope, rows, scopes []pipelineRow, columns []string) ([]pipelineRow, []pipelineRow) {
	account := memoryAccount{scope: memory}
	defer account.close()
	var seen cypherValueIndex
	unique := make([]pipelineRow, 0, len(rows))
	uniqueScopes := make([]pipelineRow, 0, len(rows))
	values := make([]interface{}, len(columns))
	for rowIndex, row := range rows {
		for i, column := range columns {
			values[i] = row[column]
		}
		if _, exists := seen.addTupleByContract(values, cypherEquivalenceContract); exists {
			continue
		}
		if account.growTuple(values, mapEntryBytes) != nil {
			break
		}
		unique = append(unique, row)
		uniqueScopes = append(uniqueScopes, scopes[rowIndex])
	}
	return unique, uniqueScopes
}

// parsePipelineAggregate recognizes the standard Cypher aggregate functions
// and separates their input expression from an optional DISTINCT modifier.
func parsePipelineAggregate(expr string) (name, inner string, distinct, ok bool) {
	// An aggregate is one whole function call, and its name is the canonical
	// callable reader's: an escaped name (`count`(x)) is the same call as
	// count(x). Without a parenthesis there is none.
	var facts functionCallFacts
	if !inspectFunctionCall(expr, qualifiedFunctionCall, "", &facts) || !aggregateCallName(facts.name) {
		return "", "", false, false
	}
	name = lowerASCII(facts.name)
	inner = strings.TrimSpace(facts.inner)
	argumentSource := cyphertext.ReadFunctionArgumentSource(inner, cyphertext.DistinctArgumentModifier, distinctFollowsAsName)
	inner = inner[argumentSource.Arguments.Start:argumentSource.Arguments.End]
	distinct = argumentSource.Modifier == cyphertext.DistinctArgumentModifier
	if inner == "" {
		return "", "", false, false
	}
	return name, inner, distinct, true
}

func pipelineExpressionContainsAggregate(expr string) bool {
	if strings.IndexByte(expr, '(') < 0 {
		return false
	}
	return len(findAggregateSpans(strings.TrimSpace(expr))) > 0
}

func (e *StorageExecutor) evaluatePipelineAggregateExpression(rows []pipelineRow, expr string) (interface{}, bool) {
	return e.evaluatePipelineAggregateExpressionWithContext(context.Background(), rows, expr)
}

func (e *StorageExecutor) evaluatePipelineAggregateExpressionWithContext(ctx context.Context, rows []pipelineRow, expr string) (interface{}, bool) {
	expr = strings.TrimSpace(expr)
	if name, inner, distinct, ok := parsePipelineAggregate(expr); ok {
		return e.evaluatePipelineAggregateWithContext(ctx, rows, name, inner, distinct)
	}
	if inner, enclosed := stripEnclosingRowDelimiter(expr, '{', '}'); enclosed {
		result := make(map[string]interface{})
		if inner == "" {
			return result, true
		}
		for _, pair := range splitTopLevelComma(inner) {
			separator := findTopLevelMapKeyValueSeparator(pair)
			if separator <= 0 {
				return nil, false
			}
			key := normalizePropertyKey(strings.TrimSpace(pair[:separator]))
			value, ok := e.evaluatePipelineAggregateExpressionWithContext(ctx, rows, pair[separator+1:])
			if !ok {
				return nil, false
			}
			result[key] = value
		}
		return result, true
	}
	if inner, enclosed := stripEnclosingRowDelimiter(expr, '[', ']'); enclosed {
		if inner == "" {
			return []interface{}{}, true
		}
		if _, _, _, _, comprehension := parseListComprehension(inner, nil); !comprehension {
			result := make([]interface{}, 0)
			for _, item := range splitTopLevelComma(inner) {
				value, ok := e.evaluatePipelineAggregateExpressionWithContext(ctx, rows, item)
				if !ok {
					return nil, false
				}
				result = append(result, value)
			}
			return result, true
		}
	}
	if spans := findAggregateSpans(expr); len(spans) > 0 {
		values := make(pipelineRow, len(spans))
		// Mixed aggregate expressions are evaluated after isolating aggregate
		// calls, but their non-aggregate terms still resolve against the group's
		// grouping row. Preserve that scope in the shared row evaluator instead
		// of adding operator-specific aggregate paths.
		if len(rows) > 0 {
			values = make(pipelineRow, len(rows[0])+len(spans))
			for name, value := range rows[0] {
				values[name] = value
			}
		}
		var rewritten strings.Builder
		last := 0
		for index, span := range spans {
			name, inner, distinct, ok := parsePipelineAggregate(expr[span.start:span.end])
			if !ok {
				return nil, false
			}
			value, ok := e.evaluatePipelineAggregateWithContext(ctx, rows, name, inner, distinct)
			if !ok {
				return nil, false
			}
			placeholder := traversalAggPlaceholder(index)
			rewritten.WriteString(expr[last:span.start])
			rewritten.WriteString(placeholder)
			values[placeholder] = value
			last = span.end
		}
		rewritten.WriteString(expr[last:])
		return e.evaluateRowExpressionWithContext(ctx, rewritten.String(), values)
	}
	if len(rows) == 0 {
		return e.evaluateRowExpressionWithContext(ctx, expr, pipelineRow{})
	}
	return e.evaluateRowExpressionWithContext(ctx, expr, rows[0])
}

// evaluatePipelineAggregate applies an aggregate to one logical group. Null
// inputs are ignored by every standard aggregate, including collect().
func (e *StorageExecutor) evaluatePipelineAggregate(rows []pipelineRow, name, expr string, distinct bool) (interface{}, bool) {
	return e.evaluatePipelineAggregateWithContext(context.Background(), rows, name, expr, distinct)
}

func (e *StorageExecutor) evaluatePipelineAggregateWithContext(ctx context.Context, rows []pipelineRow, name, expr string, distinct bool) (interface{}, bool) {
	if name == "percentilecont" || name == "percentiledisc" {
		return e.evaluatePipelinePercentile(ctx, rows, name, expr, distinct)
	}
	state := pipelineAggregateState{name: name, expression: expr, distinct: distinct, memory: memoryAccount{scope: memoryScopeFromContext(ctx)}}
	for _, row := range rows {
		if !state.add(ctx, e, row) {
			return nil, false
		}
	}
	return state.result(ctx, e)
}

func pipelineAggregateNumber(value interface{}) (float64, int64, bool, bool) {
	number, ok := valueconvert.ReadNumber(value)
	if !ok {
		return 0, 0, false, false
	}
	integer, exact := number.Int64(valueconvert.IntegerOnly)
	return number.Float64(), integer, exact, true
}

// pipelineOriginalReturnText is the text the statement gave the RETURN
// clause at idx, before rewrites, or "".
func pipelineOriginalReturnText(originalClauses []pipelineClause, idx int) string {
	if idx < len(originalClauses) && originalClauses[idx].kind == pipelineClauseReturn {
		return originalClauses[idx].text
	}
	return ""
}

// pipelineApplyReturn projects each binding row through the RETURN list.
// Supports:
//   - `count(*)` / `count(var)` (aggregate — collapses all rows to one)
//   - bare variable              (`RETURN node`)
//   - property access            (`RETURN m.name`)
//   - aliased forms              (`RETURN m.name AS probeName`)
//   - literal scalar             (`RETURN 42 AS answer`)
//
// Returns (nil, false) if any item can't be projected, so the caller falls
// back to the established RETURN projection.
func (e *StorageExecutor) pipelineApplyReturn(ctx context.Context, rows []pipelineRow, clause string) (*ExecuteResult, bool) {
	return e.pipelineApplyReturnSource(ctx, rows, clause, pipelineRowsSource(rows), false)
}

func (e *StorageExecutor) pipelineApplyReturnSource(ctx context.Context, rows []pipelineRow, clause string, source pipelineRowSource, rowsValidated bool, preparedGroups ...[]*pipelineAggregateGroup) (*ExecuteResult, bool) {
	return e.pipelineApplyReturnPlan(ctx, rows, returnProjectionPlanFor(ctx, clause), source, rowsValidated, preparedGroups...)
}

func (e *StorageExecutor) pipelineApplyReturnPlan(ctx context.Context, rows []pipelineRow, plan *returnProjectionPlan, source pipelineRowSource, rowsValidated bool, preparedGroups ...[]*pipelineAggregateGroup) (*ExecuteResult, bool) {
	if !plan.valid {
		return nil, false
	}
	// The columns of * are the names of the rows, also of those that SKIP and LIMIT
	// leave out.
	var starColumns []string
	if plan.star && rows != nil {
		starColumns = pipelineWildcardColumns(rows)
	}
	plan, rows, source = e.openReturnWindow(ctx, plan, nil, false, rows, source)
	if rows == nil && source != nil && (plan.star || (!plan.hasAggregate && (plan.modifiers != "" || plan.distinct))) {
		var materialized bool
		rows, materialized = materializePipelineSource(ctx, source)
		if !materialized {
			return nil, false
		}
		if plan.star {
			starColumns = pipelineWildcardColumns(rows)
		}
	}
	modifiers, returnDistinct := plan.modifiers, plan.distinct
	window := rowWindow{limit: -1}
	if modifiers != "" {
		window = *plan.window
	}
	if plan.star && len(plan.starItems) > 0 {
		return e.pipelineApplyReturnPlan(ctx, rows, plan.withStarExpanded(starColumns), source, rowsValidated)
	}
	if plan.star {
		columns := starColumns
		result := &ExecuteResult{Columns: columns, Rows: make([][]interface{}, 0, len(rows))}
		for rowIndex, row := range rows {
			if rowIndex%pipelineMaterializedCancelCheck == 0 {
				if err := ctx.Err(); err != nil {
					recordExpressionFailure(ctx, err)
					return nil, false
				}
			}
			projected := make([]interface{}, len(columns))
			for index, column := range columns {
				projected[index] = row[column]
			}
			result.Rows = append(result.Rows, projected)
		}
		if returnDistinct {
			result.Rows = deduplicatePipelineResultRows(result.Rows)
		}
		result, err := e.applyResultWindow(ctx, result, modifiers, window)
		return result, err == nil
	}
	if plan.isPlainReturn() {
		return e.pipelinePlainReturn(ctx, plan, rows, source)
	}
	projs, hasAggregate := plan.projections, plan.hasAggregate
	// A result without rows has an empty list of them, also where no group is made.
	result := &ExecuteResult{Columns: append([]string(nil), plan.columns...), Rows: [][]interface{}{}}

	if hasAggregate {
		var groups []*pipelineAggregateGroup
		if len(preparedGroups) > 0 {
			groups = preparedGroups[0]
		} else if modifiers != "" && plan.asksForNothing(ctx, window) {
			groups = nil // no row, not even that of an aggregate over none
		} else {
			var ok bool
			groups, ok = e.pipelineAggregateGroups(ctx, source, projs, rowsValidated)
			if !ok {
				return nil, false
			}
		}

		// ORDER BY reads a group's grouping keys, its projected columns, and
		// a projection's expression text as its value (count(*) in
		// RETURN k, count(*) AS c ORDER BY count(*) DESC, k), as after an
		// aggregating WITH.
		orderTerms := orderTermsFor(ctx, modifiers)
		if len(orderTerms) > 0 {
			expressions := make([]string, len(projs))
			for index, projection := range projs {
				expressions[index] = projection.expr
			}
			orderTerms = alignOrderTerms(orderTerms, expressions)
		}
		var columnOrder []int
		metadata, readOnly := statementReadsMetadata(ctx)
		if metadata && readOnly && !returnDistinct && memoryScopeFromContext(ctx) == nil {
			columnOrder = projectedOrderColumns(result.Columns, orderTerms)
		}
		var projectedRows, orderScopes []pipelineRow
		for _, group := range groups {
			if err := ctx.Err(); err != nil {
				recordExpressionFailure(ctx, err)
				return nil, false
			}
			outRow := make([]interface{}, 0, len(projs))
			for index, projection := range projs {
				value, ok := group.value(ctx, e, index, projection.expressionStart)
				if !ok {
					pipelineItemUnevaluable(ctx, projection.expr)
					return nil, false
				}
				outRow = append(outRow, value)
			}
			if len(orderTerms) == 0 || columnOrder != nil {
				result.Rows = append(result.Rows, outRow)
				continue
			}
			projected := make(pipelineRow, len(projs))
			for index, column := range result.Columns {
				projected[column] = outRow[index]
			}
			scope := scopeAfterProjection(make(pipelineRow, len(group.first)+2*len(projs)), group.first, projected)
			for index, projection := range projs {
				nameProjectedExpression(scope, projected, projection.expr, outRow[index])
			}
			projectedRows = append(projectedRows, projected)
			orderScopes = append(orderScopes, scope)
		}
		if columnOrder != nil {
			var ok bool
			result.Rows, ok = orderProjectedWindow(ctx, result.Rows, columnOrder, orderTerms, window)
			if !ok {
				return nil, false
			}
			return result, true
		}
		if len(orderTerms) > 0 {
			return e.finishPipelineReturn(ctx, result, projectedRows, orderScopes, orderTerms, window, returnDistinct)
		}
		if returnDistinct {
			result.Rows = deduplicatePipelineResultRows(result.Rows)
		}
		result, err := e.applyResultWindow(ctx, result, modifiers, window)
		return result, err == nil
	}

	// ORDER BY and DISTINCT see the incoming row with the projection over
	// it; the merged scope is built only when one of them needs it.
	orderTerms := orderTermsFor(ctx, modifiers)
	metadata, readOnly := statementReadsMetadata(ctx)
	if metadata && readOnly && !returnDistinct && memoryScopeFromContext(ctx) == nil {
		if columnOrder := projectedOrderColumns(result.Columns, orderTerms); columnOrder != nil {
			result.Rows = make([][]interface{}, 0, len(rows))
			projected, completed := e.pipelineProjectPlainReturn(ctx, projs, rows, source, &result.Rows, nil)
			if !projected || !completed {
				return nil, false
			}
			var ok bool
			result.Rows, ok = orderProjectedWindow(ctx, result.Rows, columnOrder, orderTerms, window)
			if !ok {
				return nil, false
			}
			return result, true
		}
	}
	orderedExpressions := orderedProjectionExpressions(orderTerms, len(projs), func(index int) (string, string) {
		return projs[index].expr, projs[index].alias
	})
	needsOrderScopes := len(orderTerms) > 0
	projectedRows := make([]pipelineRow, 0, len(rows))
	var orderScopes []pipelineRow
	if needsOrderScopes {
		orderScopes = make([]pipelineRow, 0, len(rows))
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return nil, false
		}
		projected := make(pipelineRow, len(projs))
		for _, p := range projs {
			// A PROFILE statement binds the item's retained expression origin
			// for this row; any other statement binds nothing.
			saved, bound := rowExpressionOriginBinding{}, false
			if rowExpressionOriginsEnabled(ctx) {
				saved, bound = bindRowExpressionOrigin(row, p.expressionStart)
			}
			val, ok := e.evaluateRowExpressionWithContext(ctx, p.expr, row)
			if bound {
				restoreRowExpressionOrigin(row, saved)
			}
			if !ok {
				pipelineItemUnevaluable(ctx, p.expr)
				return nil, false
			}
			projected[p.alias] = val
		}
		projectedRows = append(projectedRows, projected)
		if !needsOrderScopes {
			continue
		}
		scope := scopeAfterProjection(make(pipelineRow, len(row)+len(projected)+len(orderedExpressions)), row, projected)
		for _, ordered := range orderedExpressions {
			nameProjectedExpression(scope, projected, ordered.expression, projected[ordered.alias])
		}
		orderScopes = append(orderScopes, scope)
	}
	// Unordered DISTINCT needs the projected tuples as its associated scopes.
	if returnDistinct && len(orderTerms) == 0 {
		orderScopes = projectedRows
	}
	return e.finishPipelineReturn(ctx, result, projectedRows, orderScopes, orderTerms, window, returnDistinct)
}

// finishPipelineReturn applies DISTINCT, ORDER BY (each row's terms read in
// orderScopes[i]), SKIP and LIMIT to a RETURN's projected rows and writes
// them to result in its column order.
func (e *StorageExecutor) finishPipelineReturn(ctx context.Context, result *ExecuteResult, projectedRows, orderScopes []pipelineRow, orderTerms []orderByTerm, window rowWindow, returnDistinct bool) (*ExecuteResult, bool) {
	if returnDistinct {
		projectedRows, orderScopes = deduplicatePipelineRowsWithScopes(memoryScopeFromContext(ctx), projectedRows, orderScopes, result.Columns)
	}
	if !e.orderPipelineRowsWithScopes(ctx, projectedRows, orderScopes, orderTerms) {
		return nil, false
	}
	projectedRows = sliceRows(projectedRows, window.skip, window.limit)
	result.Rows = make([][]interface{}, 0, len(projectedRows))
	for rowIndex, projected := range projectedRows {
		if rowIndex%pipelineMaterializedCancelCheck == 0 {
			if err := ctx.Err(); err != nil {
				recordExpressionFailure(ctx, err)
				return nil, false
			}
		}
		outRow := make([]interface{}, len(result.Columns))
		for index, column := range result.Columns {
			outRow[index] = projected[column]
		}
		result.Rows = append(result.Rows, outRow)
	}
	return result, true
}

// pipelineProjectPlainReturn projects the rows of a RETURN without DISTINCT,
// ORDER BY, SKIP, LIMIT or aggregation: rows, or source's rows when rows is
// nil. Each projected row is appended to *out, or handed to emit when emit
// is set, which stops the projection by returning false. projected is false
// when a row could not be projected (the expression error, if any, is
// recorded); completed is false when source declined its shape.
// isPlainReturn reports a projection that can emit rows directly.
func (plan *returnProjectionPlan) isPlainReturn() bool {
	return plan.valid && !plan.star && !plan.hasAggregate && plan.modifiers == "" && !plan.distinct
}

// pipelinePlainReturn projects directly into the result without per-row maps
// or a sort scope. A standalone RETURN can lend its single row on the stack.
func (e *StorageExecutor) pipelinePlainReturn(ctx context.Context, plan *returnProjectionPlan, rows []pipelineRow, source pipelineRowSource) (*ExecuteResult, bool) {
	result := &ExecuteResult{Columns: append([]string(nil), plan.columns...), Rows: make([][]interface{}, 0, len(rows))}
	projected, completed := e.pipelineProjectPlainReturn(ctx, plan.projections, rows, source, &result.Rows, nil)
	if !completed {
		return nil, false
	}
	if !projected {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return nil, false
		}
		if failure := getExpressionFailure(ctx); failure == nil || newPipelineDispatchOutcome(nil, true, failure).state == pipelineDispatchParseRejected {
			return nil, false
		}
		return result, false
	}
	return result, true
}

func (e *StorageExecutor) pipelineProjectPlainReturn(ctx context.Context, projs []returnProjection, rows []pipelineRow, source pipelineRowSource, out *[][]interface{}, emit func([]interface{}) bool) (projected, completed bool) {
	profiling := rowExpressionOriginsEnabled(ctx)
	if rows == nil && source != nil {
		// A local the closure captures, so the rows path below doesn't pay
		// for a captured result variable.
		sourceProjected := true
		sourceCompleted := source(func(row pipelineRow) bool {
			values, evaluated := e.pipelineProjectReturnRow(ctx, projs, row, profiling)
			if !evaluated {
				sourceProjected = false
				return false
			}
			if emit != nil {
				return emit(values)
			}
			*out = append(*out, values)
			return true
		})
		return sourceProjected, sourceCompleted
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return false, true
		}
		values, evaluated := e.pipelineProjectReturnRow(ctx, projs, row, profiling)
		if !evaluated {
			return false, true
		}
		if emit == nil {
			*out = append(*out, values)
		} else if !emit(values) {
			break
		}
	}
	return true, true
}

// pipelineStreamReturn runs the statement's RETURN into stream (#939), for
// an admitted RETURN: its rows go to the stream as they are
// projected. A RETURN that ends before the stream started returns its
// rows, as usual (nil after streaming). Its errors and declines are the
// usual RETURN's until the stream started (a decline is handled false and
// no error, pipelineDecline); after, a decline is an error, since the
// client already has rows and no other route may run the statement again.
func (e *StorageExecutor) pipelineStreamReturn(ctx context.Context, stream *ResultStream, rows []pipelineRow, source pipelineRowSource, clauses, originalClauses []pipelineClause, idx int, scope map[string]struct{}, wrote bool) (columns []string, out [][]interface{}, handled bool, err error) {
	clause := clauses[idx]
	original := clause
	if idx < len(originalClauses) {
		original = originalClauses[idx]
	}
	plan := returnProjectionPlanFor(ctx, original.text, original)
	if plan == nil {
		return nil, nil, true, unresolvedStatementError()
	}
	if plan.star {
		plan = plan.withStarExpanded(pipelineScopeColumns(scope))
	}
	// The statement only reads, so no row holds an entity it deleted,
	// and the RETURN does not aggregate. The argument checks run on each
	// row as it arrives, as WITH's do: a row that fails them fails the
	// statement where the row is, as in Neo4j. The expression-only results
	// of those checks are compiled once here and reused for every row.
	validationPlans := compileProjectionValidationPlans(ctx, projectionExpressions(ctx, clause, "RETURN"))
	if err := e.validateProjectionValidationPlans(ctx, rows, validationPlans); err != nil {
		return nil, nil, true, err
	}
	var validationErr error
	if rows == nil && source != nil && strings.ContainsAny(clause.text, "([") {
		input := source
		source = func(yield func(pipelineRow) bool) bool {
			return input(func(row pipelineRow) bool {
				if err := e.validateProjectionValidationPlans(ctx, []pipelineRow{row}, validationPlans); err != nil {
					validationErr = err
					return false
				}
				return yield(row)
			})
		}
	}
	named := &ExecuteResult{Columns: append([]string(nil), plan.columns...)}

	stream.begin(named.Columns, len(rows))
	collector := profileRuntimeFromContext(ctx)
	stopped := false
	projected, completed := e.pipelineProjectPlainReturn(ctx, plan.projections, rows, source, nil, func(values []interface{}) bool {
		if !stream.emit(ctx, e, values) {
			stopped = true
			return false
		}
		profileRuntimeClauseOutputRows(ctx, collector, 1)
		return true
	})
	failure := validationErr
	if failure == nil && !stopped && !(projected && completed) {
		failure = getExpressionFailure(ctx)
	}
	if failure != nil {
		stream.fail(ctx)
	}
	buffered, streamed := stream.end(ctx)
	switch {
	case stopped:
		return nil, nil, true, ctx.Err()
	case validationErr != nil:
		stream.discard()
		return nil, nil, true, validationErr
	case projected && completed:
		if streamed {
			return named.Columns, nil, true, nil
		}
		if buffered == nil {
			buffered = [][]interface{}{}
		}
		return named.Columns, buffered, true, nil
	case !streamed:
		stream.discard()
		_, handled, err := pipelineDecline(ctx, wrote, clause.text)
		return nil, nil, handled, err
	}
	if failure != nil {
		return nil, nil, true, failure
	}
	return nil, nil, true, localizedError(localization.CypherInvariantsPipelineDeclinedAfterStreaming(clause.text), nil)
}

func deduplicatePipelineResultRows(rows [][]interface{}) [][]interface{} {
	var seen cypherValueIndex
	unique := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		if _, exists := seen.addTupleByContract(row, cypherEquivalenceContract); exists {
			continue
		}
		unique = append(unique, row)
	}
	return unique
}

func pipelineWildcardColumns(rows []pipelineRow) []string {
	seen := make(map[string]struct{})
	for _, row := range rows {
		for column := range row {
			if strings.HasPrefix(column, "$") || isGeneratedVariable(column) {
				continue
			}
			seen[column] = struct{}{}
		}
	}
	columns := make([]string, 0, len(seen))
	for column := range seen {
		columns = append(columns, column)
	}
	sort.Strings(columns)
	return columns
}

func pipelineScopeColumns(scope map[string]struct{}) []string {
	columns := make([]string, 0, len(scope))
	for column := range scope {
		if !strings.HasPrefix(column, "$") && !isGeneratedVariable(column) {
			columns = append(columns, column)
		}
	}
	sort.Strings(columns)
	return columns
}

// projectFromRow resolves a RETURN / WITH expression against a single
// binding row. Returns (value, true) on success, (nil, false) otherwise.
func projectFromRow(row pipelineRow, expr string) (interface{}, bool) {
	expr = strings.TrimSpace(expr)
	if val, ok := row[expr]; ok {
		return val, true
	}
	upperExpr := upperASCII(expr)
	if strings.HasPrefix(upperExpr, "SIZE(") && strings.HasSuffix(expr, ")") {
		value, ok := projectFromRow(row, strings.TrimSpace(expr[len("size("):len(expr)-1]))
		if !ok {
			return nil, false
		}
		return int64(len(toAnySlice(value))), true
	}
	if dot := strings.Index(expr, "."); dot > 0 {
		base := strings.TrimSpace(expr[:dot])
		field := strings.TrimSpace(expr[dot+1:])
		if baseVal, ok := row[base]; ok {
			if node, isNode := baseVal.(*storage.Node); isNode && node != nil {
				return node.Properties[field], true
			}
			if edge, isEdge := baseVal.(*storage.Edge); isEdge && edge != nil {
				return edge.Properties[field], true
			}
			if m, isMap := toStringAnyMap(baseVal); isMap {
				return m[field], true
			}
		}
	}
	if v, ok := parseLiteralScalarForPipeline(expr); ok {
		return v, true
	}
	return nil, false
}

// projectedOrderColumns admits ordering by simple output aliases. Other terms
// keep their original group expression scope.
func projectedOrderColumns(columns []string, terms []orderByTerm) []int {
	if len(terms) == 0 {
		return nil
	}
	for i, column := range columns {
		if slices.Contains(columns[:i], column) {
			return nil
		}
	}
	indexes := make([]int, 0, len(terms))
	for _, term := range terms {
		index := slices.Index(columns, term.column)
		if index < 0 || isLiteralKeyword(term.column) || simpleSemanticIdentifier(term.column) != term.column {
			return nil
		}
		indexes = append(indexes, index)
	}
	return indexes
}

func orderProjectedWindow(ctx context.Context, rows [][]interface{}, indexes []int, terms []orderByTerm, window rowWindow) ([][]interface{}, bool) {
	compare := func(left, right []interface{}) int {
		for i, index := range indexes {
			a, b := cypherfn.RuntimeValue(left[index]), cypherfn.RuntimeValue(right[index])
			if order := comparePipelineOrderValue(a, b, terms[i].descending); order != 0 {
				return order
			}
		}
		return 0
	}

	// A small result window needs only its stable prefix. Reject candidates
	// outside that prefix in one comparison and place qualifying rows after
	// their earlier ties. Larger windows use the full stable sort.
	const maxOrderedPrefix = 32
	if window.limit > 0 && window.skip >= 0 && window.skip <= maxOrderedPrefix &&
		window.limit <= maxOrderedPrefix-window.skip && len(rows) >= 4*maxOrderedPrefix {
		size := window.skip + window.limit
		prefix := make([][]interface{}, 0, size)
		for i, row := range rows {
			if i%pipelineMaterializedCancelCheck == 0 {
				if err := ctx.Err(); err != nil {
					recordExpressionFailure(ctx, err)
					return nil, false
				}
			}
			if len(prefix) == size && compare(row, prefix[size-1]) >= 0 {
				continue
			}
			position := sort.Search(len(prefix), func(i int) bool { return compare(row, prefix[i]) < 0 })
			if len(prefix) < size {
				prefix = append(prefix, nil)
			}
			copy(prefix[position+1:], prefix[position:])
			prefix[position] = row
		}
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			return nil, false
		}
		return sliceRows(prefix, window.skip, window.limit), true
	}
	_, ok := stablePipelineOrder(ctx, len(rows), func(left, right int) bool {
		return compare(rows[left], rows[right]) < 0
	}, func(left, right int) {
		rows[left], rows[right] = rows[right], rows[left]
	})
	if !ok {
		return nil, false
	}
	return sliceRows(rows, window.skip, window.limit), true
}
