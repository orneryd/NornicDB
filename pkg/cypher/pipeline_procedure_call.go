package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: procedure headers are read from their registration.

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineProcedureCallsAreClauses reports whether every CALL in the statement
// is a top-level procedure call. Unknown procedures are admitted so execution
// can report their classified lookup error even when no rows reach the call.
func pipelineProcedureCallsAreClauses(ctx context.Context, cypher string) bool {
	if !containsFold(cypher, "CALL") || hasCallSubqueryPattern(ctx, cypher) {
		return false
	}
	ensureBuiltInProceduresRegistered()
	for _, position := range findAllTopLevelPipelineKeywordPositions(ctx, cypher, "CALL") {
		name, err := extractProcedureName(ctx, cypher[position:])
		if err != nil {
			// A clause whose own parse ended before its name was read is not
			// established as a top-level procedure clause; the owner that runs
			// it reports the error.
			return false
		}
		procedure, found := globalProcedureRegistry.Get(name)
		if found && procedure.Spec.Mode != ProcedureModeRead && !procedure.Spec.writes() && procedure.Spec.Mode != ProcedureModeDBMS && !(procedure.User && procedure.Spec.Mode == "") {
			return false
		}
	}
	topLevel := len(findAllTopLevelPipelineKeywordPositions(ctx, cypher, "CALL"))
	total := 0
	for offset := 0; offset < len(cypher); {
		index := findKeywordIndex(ctx, cypher[offset:], "CALL")
		if index < 0 {
			break
		}
		total++
		offset += index + len("CALL")
	}
	return topLevel > 0 && topLevel == total
}

// pagedSearchProcedures yield their rows by score, best first, and read no more of
// their hits than a page behind the call needs (procedureNodeDemand.page).
var pagedSearchProcedures = map[string]bool{
	"db.index.fulltext.queryNodes":         true,
	"db.index.fulltext.queryRelationships": true,
	"db.index.vector.queryNodes":           true,
	"db.index.vector.queryRelationships":   true,
	"db.retrieve":                          true,
	"db.rretrieve":                         true,
}

// searchProcedureTailLimit is how many rows of call, one of pagedSearchProcedures, the
// page of the clauses behind it can use, 0 for all of them: it admits a page only when
// the procedure supplies the final order and no intervening predicate, aggregation, or
// distinct projection can discard rows before the LIMIT.
func (e *StorageExecutor) searchProcedureTailLimit(ctx context.Context, call string, remaining []pipelineClause) int {
	if len(remaining) != 1 || remaining[0].kind != pipelineClauseReturn {
		return 0
	}
	ret := remaining[0].text
	for _, keyword := range []string{"SKIP", "LIMIT"} {
		// The projection reads the bound again, so it has to be the same then.
		if !stablePagination(ctx, pipelinePaginationExpression(ctx, ret, keyword)) {
			return 0
		}
	}
	limit, ok := e.parseIntModifier(ctx, ret, "LIMIT")
	if !ok || limit <= 0 {
		return 0
	}
	yield := parseYieldClause(ctx, call)
	if yield == nil || yield.hasModifiers() {
		return 0
	}
	body := strings.TrimSpace(ret[len("RETURN"):])
	if _, distinct := cutDistinct(body); distinct {
		return 0
	}
	returnItems := e.parseReturnItems(ctx, body)
	for _, item := range returnItems {
		if pipelineExpressionContainsAggregate(item.expr) {
			return 0
		}
	}
	if order := topLevelKeywordIndex(ctx, ret, "ORDER BY"); order >= 0 {
		terms := parseOrderByClause(ctx, ret[order+len("ORDER BY"):])
		if len(terms) != 1 || terms[0].column != "score" || !terms[0].descending {
			return 0
		}
		// ORDER BY a renamed or computed score is not the order supplied by
		// the procedure. A prefix of its rows would then be the wrong page.
		originalScore := yield.yieldAll
		for _, item := range yield.items {
			originalScore = originalScore || item.name == "score" && (!item.aliased || item.alias == "score")
		}
		projectedScore := false
		for _, item := range returnItems {
			if item.alias == "score" {
				if item.expr != "score" {
					return 0
				}
				projectedScore = true
			}
		}
		if !originalScore || !projectedScore {
			return 0
		}
	}
	skip, _ := e.parseIntModifier(ctx, ret, "SKIP")
	if skip < 0 || skip > int(^uint(0)>>1)-limit {
		return 0
	}
	return skip + limit
}

// pipelineApplyProcedureCall runs CALL proc(args) YIELD items [WHERE p] for
// every input row, as Neo4j does: the arguments are evaluated in the row's
// scope, each yielded record extends a copy of the row with the yielded
// (aliased) columns, and the YIELD's WHERE filters the extended rows, so it
// can compare yielded columns with the row's variables. A row whose call
// yields nothing produces no row. The clauses after the call then see every
// row at once, so aggregation, ORDER BY and SKIP / LIMIT apply to all of
// them.
//
// Void calls without YIELD preserve input rows; non-void calls require YIELD.
// Explicit arguments are evaluated as typed values in the canonical invocation.
func (e *StorageExecutor) pipelineApplyProcedureCall(ctx context.Context, rows []pipelineRow, clause string, totals *QueryStats) ([]pipelineRow, []string, bool, error) {
	yieldIndex := findKeywordIndexInContext(ctx, clause, "YIELD")
	invocation := strings.TrimSpace(clause)
	if yieldIndex >= 0 {
		invocation = strings.TrimSpace(clause[:yieldIndex])
	}
	name, err := extractProcedureName(ctx, invocation)
	if err != nil {
		return nil, nil, true, err
	}
	procedure, found := globalProcedureRegistry.Get(name)
	if !found {
		return nil, nil, true, unknownProcedureError(name)
	}
	if yieldIndex < 0 && len(procedure.Spec.Returns) > 0 {
		return nil, nil, true, newSemanticError("Neo.ClientError.Statement.SyntaxError", "InvalidSyntax", "procedure calls inside a query must name results explicitly using YIELD")
	}
	if err := validateProcedureCallArguments(ctx, invocation); err != nil {
		return nil, nil, true, err
	}
	yieldBody := ""
	if yieldIndex >= 0 {
		yieldBody = strings.TrimSpace(clause[yieldIndex+len("YIELD"):])
	}
	where := ""
	if whereIndex := topLevelKeywordIndex(ctx, yieldBody, "WHERE"); whereIndex >= 0 {
		where = strings.TrimSpace(yieldBody[whereIndex+len("WHERE"):])
		yieldBody = strings.TrimSpace(yieldBody[:whereIndex])
	}
	yieldText := ""
	if yieldIndex >= 0 {
		yieldText = "YIELD " + yieldBody
	}

	arguments := explicitProcedureArgumentTexts(ctx, invocation)
	if err := validateProcedureInvocation(procedure.Spec, arguments, true); err != nil {
		return nil, nil, true, err
	}
	rowDependent := false
	for _, argument := range arguments {
		if len(rows) > 0 && argumentUsesRowVariable(argument, rows[0]) {
			rowDependent = true
			break
		}
	}

	var yielded []string
	if yieldIndex >= 0 {
		yield := parseYieldClause(ctx, clause)
		if err := validateProcedureYieldBindings(yield, true); err != nil {
			return nil, nil, true, err
		}
		if err := e.validateYieldModifiers(ctx, yield, true); err != nil {
			return nil, nil, true, err
		}
		for _, item := range yield.items {
			yielded = append(yielded, item.column())
		}
		if err := validateDeclaredProcedureYield(procedure.Spec, yield); err != nil {
			return nil, nil, true, err
		}
	}
	var shared *ExecuteResult
	out := make([]pipelineRow, 0, len(rows))
	calls := e.callRowsFor(ctx, rows, e.procedureCallMayWrite(ctx, procedure, clause))
	defer calls.end()
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return nil, nil, true, err
		}
		result := shared
		if result == nil {
			calls.call(row)
			var err error
			result, err = e.executeProcedureCall(withValueBindings(ctx, row), invocation+" "+yieldText, true)
			if err != nil {
				return nil, nil, true, err
			}
			// Count executions, not yielded rows or shared result reuse.
			if result != nil {
				addQueryStats(totals, result.Stats)
			}
			if !rowDependent && procedure.Spec.Mode == ProcedureModeRead {
				shared = result
			}
		}
		if yieldIndex < 0 {
			calls.made(row)
			out = append(out, row)
			continue
		}
		if result == nil {
			continue
		}
		if yielded == nil {
			yielded = append([]string(nil), result.Columns...)
		}
		extended := make([]pipelineRow, 0, len(result.Rows))
		for _, record := range result.Rows {
			next := make(pipelineRow, len(row)+len(result.Columns))
			for key, value := range row {
				next[key] = value
			}
			for i, column := range result.Columns {
				if i < len(record) {
					next[column] = record[i]
				}
			}
			extended = append(extended, next)
		}
		if where != "" {
			extended = e.filterPipelineRows(ctx, extended, where)
		}
		calls.made(extended...)
		out = append(out, extended...)
	}
	return out, yielded, true, nil
}

// procedureCallMayWrite reports whether a call can write: its procedure is
// declared to, or declares nothing, or it runs a text. A text that is written
// out in the call, or that a parameter gives, says itself what it does.
func (e *StorageExecutor) procedureCallMayWrite(ctx context.Context, procedure registeredProcedure, call string) bool {
	if procedure.Spec.writes() || procedure.Spec.Mode == "" {
		return true
	}
	if !procedure.Spec.ExecutesStatements {
		return false
	}
	arguments := explicitProcedureArgumentTexts(ctx, call)
	if procedure.User || len(arguments) == 0 {
		return true
	}
	written := strings.TrimSpace(arguments[0])
	text := decodeCypherStringLiteral(written)
	if name, parameter := strings.CutPrefix(written, "$"); parameter {
		text, _ = getParamsFromContext(ctx)[name].(string)
	}
	if text == "" || text == written {
		return true
	}
	info, err := e.analyzer.Analyze(ctx, text)
	return err != nil || info.Writes()
}

// withCallSources is ctx for a statement that begins with a procedure call, or
// is one. When the procedure or a clause after it writes, what the call reads
// is recorded from its arguments on; end is called after the last record.
func (e *StorageExecutor) withCallSources(ctx context.Context, spec ProcedureSpec, statement string) (_ context.Context, end func(context.Context) error) {
	end = func(context.Context) error { return nil }
	if e.writesApart(spec) {
		return ctx, end
	}
	clauses, split := pipelineClausesFor(ctx, statement)
	if split && !e.pipelineClausesRequestMutationSources(ctx, clauses) {
		return ctx, end
	}
	if !split {
		if info, err := e.analyzer.Analyze(ctx, statement); err == nil && !info.Writes() {
			return ctx, end
		}
	}
	store := e.getStorage(ctx)
	ctx = withPipelineMutationSources(ctx, store)
	if recorder, ok := store.(storage.MutationSourceRecorder); ok {
		end = beginMutationReads(ctx, recorder)
	}
	if split {
		ctx = withMutationClause(withClauseReadScope(withMutationStatement(ctx, clauses), clauses[0]), clauses[0])
	}
	return ctx, end
}

// argumentUsesRowVariable reports whether a procedure argument refers to a
// variable bound in the row (parameters are already substituted).
func argumentUsesRowVariable(argument string, row pipelineRow) bool {
	return !forEachSemanticExpressionReference(argument, func(variable, _ string, _ bool, _ int) bool {
		_, bound := row[variable]
		return !bound
	})
}
