// CALL procedure implementations for NornicDB.
// This file contains all CALL procedures for Neo4j compatibility and NornicDB extensions.
//
// Core procedure implementation.
// =======================================
//
// Critical Neo4j-compatible procedures:
//   - db.index.vector.queryNodes - Vector similarity search with cosine/euclidean
//   - db.index.fulltext.queryNodes - Full-text search with BM25-like scoring
//   - apoc.path.subgraphNodes - Graph traversal with depth/filter control
//   - apoc.path.expand - Path expansion with relationship filters
//
// These procedures are essential for:
//   - Semantic search (vector similarity)
//   - Text search (full-text indexing)
//   - Knowledge graph traversal
//   - Memory relationship discovery

package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers come from procedure_result_columns.go.

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/collection"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/buildinfo"
	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/cypher/resultmetadata"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// toFloat32Slice is a package-level alias to convert.ToFloat32Slice for internal use.
func toFloat32Slice(v interface{}) []float32 {
	return convert.ToFloat32Slice(v)
}

// yieldClause is a procedure call's YIELD: the yielded columns with their
// aliases, and the WHERE, ORDER BY, SKIP and LIMIT that may follow them, in
// that order (YIELD items [WHERE p] [ORDER BY o] [SKIP s] [LIMIT l]). They
// see the aliases, as a WITH's do. A RETURN after the YIELD isn't part of it:
// it starts the query's tail.
type yieldClause struct {
	items    []yieldItem // List of yielded items (possibly with aliases)
	yieldAll bool        // YIELD * - return all columns
	where    string      // WHERE predicate, "" when absent
	orderBy  string      // ORDER BY items, "" when absent
	skip     string      // SKIP expression, "" when absent
	limit    string      // LIMIT expression, "" when absent
	// misplacedWhere is a WHERE after ORDER BY / SKIP / LIMIT, which Cypher
	// rejects.
	misplacedWhere bool
}

// hasModifiers reports whether the YIELD filters, orders or pages its rows.
func (y *yieldClause) hasModifiers() bool {
	return y.where != "" || y.orderBy != "" || y.skip != "" || y.limit != ""
}

// yieldItem represents a single item in a YIELD clause
type yieldItem struct {
	name    string // Original column name from procedure
	alias   string // Decoded alias, which may be empty
	aliased bool   // An AS clause is present, independently of its value
}

type callSplit struct {
	callOnly string
	tail     string
}

func splitCallAndTail(ctx context.Context, source string) callSplit {
	clause, ok := canonicalQueryClause(ctx, source)
	if !ok {
		return callSplit{callOnly: source}
	}
	if clause.Rule() != cypherantlr.CypherParserRULE_queryCallSt && clause.Rule() != cypherantlr.CypherParserRULE_standaloneCall && clause.Rule() != cypherantlr.CypherParserRULE_callSubquery {
		return callSplit{callOnly: source}
	}
	start, end := clause.Span()
	return callSplit{callOnly: source[start:end], tail: strings.TrimSpace(source[end:])}
}
func buildCallTailPredicateInjection(ctx context.Context, tail string, predicates []string) string {
	if len(predicates) == 0 {
		return strings.TrimSpace(tail)
	}
	injected := strings.Join(predicates, " AND ")
	trimmed := strings.TrimSpace(tail)

	whereIdx := findKeywordIndexInContext(ctx, trimmed, "WHERE")
	if whereIdx != -1 {
		endIdx := len(trimmed)
		for _, kw := range []string{"WITH", "RETURN", "ORDER", "SKIP", "LIMIT", "UNWIND", "SET", "REMOVE", "DELETE", "DETACH", "MERGE", "CREATE"} {
			if idx := findKeywordIndexInContext(ctx, trimmed, kw); idx != -1 && idx > whereIdx && idx < endIdx {
				endIdx = idx
			}
		}
		left := strings.TrimSpace(trimmed[:endIdx])
		right := strings.TrimSpace(trimmed[endIdx:])
		if right == "" {
			return left + " AND " + injected
		}
		return left + " AND " + injected + " " + right
	}

	insertIdx := len(trimmed)
	for _, kw := range []string{"WITH", "RETURN", "ORDER", "SKIP", "LIMIT", "UNWIND", "SET", "REMOVE", "DELETE", "DETACH", "MERGE", "CREATE"} {
		if idx := findKeywordIndexInContext(ctx, trimmed, kw); idx != -1 && idx < insertIdx {
			insertIdx = idx
		}
	}
	if insertIdx >= len(trimmed) {
		return trimmed + " WHERE " + injected
	}
	left := strings.TrimSpace(trimmed[:insertIdx])
	right := strings.TrimSpace(trimmed[insertIdx:])
	return left + " WHERE " + injected + " " + right
}

func tailStartsWithMatchClause(tail string) bool {
	trimmed := upperASCII(strings.TrimSpace(tail))
	return strings.HasPrefix(trimmed, "MATCH ") || strings.HasPrefix(trimmed, "OPTIONAL MATCH ")
}

func (e *StorageExecutor) executeCallTail(ctx context.Context, seed *ExecuteResult, tail string) (result *ExecuteResult, err error) {
	// Every tail route consumes the same seed once, including projections,
	// empty row sets and write tails. Pass-through results already own its stats.
	defer func() {
		if err == nil && result != nil && seed != nil && result != seed {
			mergeOptimisticMetadata(result, seed)
			if result.Stats != seed.Stats {
				if result.Stats == nil || *result.Stats == (QueryStats{}) {
					result.Stats = seed.Stats
				} else {
					result.Stats = mergeQueryStats(result.Stats, seed.Stats)
				}
			}
		}
	}()
	if seed == nil {
		return nil, localizedError(localization.CypherCommandRoutingCallTailSeedRequired(), nil)
	}
	if strings.TrimSpace(tail) == "" {
		return seed, nil
	}
	if _, all, _, union := parseTopLevelUnionBranches(ctx, tail); union {
		first := true
		return e.executeUnion(ctx, tail, all, func(ctx context.Context, branch string) (*ExecuteResult, error) {
			if first {
				first = false
				return e.executeCallTail(ctx, seed, branch)
			}
			return e.executeInternal(ctx, branch, nil)
		})
	}
	if projected, ok, err := e.projectCallTailReturnAll(ctx, seed, tail); ok || err != nil {
		return projected, err
	}
	info, err := e.analyzer.Analyze(ctx, tail)
	if err != nil {
		return nil, err
	}
	writeTail := info.Writes()
	// A tail that doesn't start with MATCH (WITH, UNWIND, RETURN, a chained
	// CALL, …) runs as one pipeline over every yielded row, so aggregation,
	// ORDER BY and SKIP / LIMIT see all of them. MATCH tails keep their fused
	// operators below and reach the pipeline before the per-row fallback.
	// Write tails use the pipeline too, so a WITH's LIMIT, DISTINCT or
	// collect scopes the rows before any write runs.
	if !tailStartsWithMatchClause(tail) {
		if !writeTail {
			// WITH … [WHERE] RETURN … projections keep their compiled row
			// projection, which declines aggregation, DISTINCT and SKIP / LIMIT
			// expressions.
			if projected, ok, err := e.tryExecuteCallTailProjectionFilter(ctx, seed, tail, nil); ok || err != nil {
				return projected, err
			}
		}
		if pipelined, ok, err := e.executeCallTailPipeline(ctx, seed, tail); ok || err != nil {
			return pipelined, err
		}
	}
	if pipelined, ok, err := e.tryExecuteCallTailProcedurePipeline(ctx, seed, tail); ok || err != nil {
		return pipelined, err
	}
	if len(seed.Rows) == 0 {
		// Empty input still runs projection operators: their declared fields
		// and aggregate rows are available without a metadata analysis pass.
		if projected, ok, err := e.executeCallTailPipeline(ctx, seed, tail); ok || err != nil {
			return projected, err
		}
		columns, err := e.ResultColumns(ctx, tail, resultmetadata.KnownScope(seed.Columns), cypherVersionFromContext(ctx) == "25", AcceptedSource)
		if err != nil {
			return nil, err
		}
		return &ExecuteResult{Columns: columns, Rows: [][]interface{}{}}, nil
	}

	expectedCols := knownResultColumns(e.CachedResultColumns(ctx, tail, seed.Columns))
	usedCols := make([]int, 0, len(seed.Columns))
	for i, col := range seed.Columns {
		if isIdentifierReferenced(tail, col) {
			usedCols = append(usedCols, i)
		}
	}

	// Fast path: execute the full tail once with all seed rows bound via UNWIND
	// or batched IN. This avoids per-row tail re-execution and preserves global
	// ORDER/LIMIT scope. Read-only projection plans stay ahead of the pipeline;
	// write tails (SET/CREATE/DELETE/MERGE/REMOVE) use it too and reach the
	// per-row fallback only when the pipeline declines.
	if !writeTail {
		if projected, ok, err := e.tryExecuteCallTailRelationshipMatchProjection(ctx, seed, tail, expectedCols); ok || err != nil {
			return projected, err
		}
		if projected, ok, err := e.tryExecuteCallTailProjectionFilter(ctx, seed, tail, expectedCols); ok || err != nil {
			return projected, err
		}
	}
	if pipelined, ok, err := e.executeCallTailPipeline(ctx, seed, tail); ok || err != nil {
		return pipelined, err
	}
	// Fallback fast path for read-only tails the pipeline declines: execute
	// per-row tails concurrently. It runs the tail once per yielded row, so it
	// can't aggregate across rows.
	if len(seed.Rows) > 1 && !writeTail {
		if parallel, ok, err := e.executeCallTailParallel(ctx, seed, tail, usedCols, expectedCols); ok || err != nil {
			return parallel, err
		}
	}

	results := make([]callTailRowResult, len(seed.Rows))
	for i, row := range seed.Rows {
		res, err := e.executeCallTailSingleRow(ctx, seed.Columns, row, tail, usedCols, expectedCols)
		results[i] = callTailRowResult{idx: i, res: res, err: err}
		if err != nil {
			break
		}
	}
	return combineCallTailRowResults(results, expectedCols)
}

// callTailSourcesKey holds what a leading CALL read, in its arguments and in its
// procedure, for the rows its tail starts from.
type callTailSourcesKey struct{}

// executeCallTailPipeline runs the clauses after CALL … YIELD as one pipeline
// (runPipelineClauses) whose input rows are the procedure's yielded rows. It
// declines (ok false) when a tail clause isn't a pipeline clause.
func (e *StorageExecutor) executeCallTailPipeline(ctx context.Context, seed *ExecuteResult, tail string) (*ExecuteResult, bool, error) {
	clauses, ok := pipelineClausesFor(ctx, tail)
	if !ok || len(clauses) == 0 {
		return nil, false, nil
	}
	rows := make([]pipelineRow, 0, len(seed.Rows))
	received, _ := ctx.Value(callTailSourcesKey{}).([]pipelineEntitySource)
	tracked := pipelineMutationSourcesEnabled(ctx)
	for _, row := range seed.Rows {
		seeded := callTailRow(ctx, seed, row)
		if tracked {
			pipelineAttachGateObservations(seeded, "CALL", received)
			pipelineAttachYieldedSources(seeded, row)
		}
		rows = append(rows, seeded)
	}
	scope := make(map[string]struct{}, len(seed.Columns))
	for _, column := range seed.Columns {
		scope[column] = struct{}{}
	}
	if tracked {
		ctx = withTailReadScope(ctx)
	}
	result, ok, err := e.runPipelineClauseRows(ctx, rows, scope, clauses, clauses, nil, nil)
	if ok {
		e.markCallTailPipelineUsed()
	}
	return result, ok, err
}

func (e *StorageExecutor) tryExecuteCallTailProcedurePipeline(
	ctx context.Context,
	seed *ExecuteResult,
	tail string,
) (*ExecuteResult, bool, error) {
	callIndex := findKeywordIndexInContext(ctx, tail, "CALL")
	if callIndex <= 0 {
		return nil, false, nil
	}
	prefix := strings.TrimSpace(tail[:callIndex])
	if !hasPrefixFoldASCII(prefix, "WITH ") {
		return nil, false, nil
	}

	rows := make([]pipelineRow, 0, len(seed.Rows))
	for _, row := range seed.Rows {
		rows = append(rows, callTailRow(ctx, seed, row))
	}
	projected, ok := e.pipelineApplyWith(ctx, rows, composedPipelineClause(ctx, pipelineClauseWith, prefix), nil, false)
	if !ok {
		return nil, false, nil
	}
	prefixColumns, ok := callTailWithProjectionColumns(ctx, prefix)
	if !ok {
		return nil, false, nil
	}

	callParts := splitChainedProcedureCall(ctx, strings.TrimSpace(tail[callIndex:]))
	if strings.TrimSpace(callParts.tail) == "" {
		return nil, false, nil
	}
	combined := &ExecuteResult{Columns: append([]string(nil), prefixColumns...)}
	for _, bindings := range projected {
		procedureResult, err := e.executeProcedureCall(e.withProcedureNodeDemand(ctx, callParts.callOnly, nil), callParts.callOnly, true)
		if err != nil {
			return nil, true, err
		}
		combined.Stats = mergeQueryStats(combined.Stats, procedureResult.Stats)
		if len(combined.Columns) == len(prefixColumns) {
			combined.Columns = append(combined.Columns, procedureResult.Columns...)
		}
		for _, procedureRow := range procedureResult.Rows {
			row := make([]interface{}, 0, len(prefixColumns)+len(procedureRow))
			for _, column := range prefixColumns {
				row = append(row, bindings[column])
			}
			row = append(row, procedureRow...)
			combined.Rows = append(combined.Rows, row)
		}
	}

	result, err := e.executeCallTail(ctx, combined, callParts.tail)
	return result, true, err
}

func splitChainedProcedureCall(ctx context.Context, source string) callSplit {
	return splitCallAndTail(ctx, source)
}
func (e *StorageExecutor) projectCallTailReturnAll(ctx context.Context, seed *ExecuteResult, tail string) (*ExecuteResult, bool, error) {

	node, valid := canonicalQueryClause(ctx, tail)
	if !valid || node.Rule() != cypherantlr.CypherParserRULE_returnSt {
		return nil, false, nil
	}
	_, end := node.Span()
	if strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(tail[end:]), ";")) != "" {
		return nil, false, nil
	}
	plan := projectionPlanFromSyntax(node)
	if !plan.valid || !plan.star || plan.distinct || len(plan.starProjections) != 0 {
		return nil, false, nil
	}
	columns := append([]string{}, seed.Columns...)
	sort.Strings(columns)
	expanded := plan.withStarExpanded(columns)
	positions := make(map[string]int, len(seed.Columns))
	for index, name := range seed.Columns {
		positions[name] = index
	}
	result := &ExecuteResult{Columns: expanded.columns, Rows: make([][]interface{}, len(seed.Rows)), Stats: seed.Stats}
	for index, row := range seed.Rows {
		projected := make([]interface{}, len(columns))
		for target, name := range columns {
			if position := positions[name]; position < len(row) {
				projected[target] = row[position]
			}
		}
		result.Rows[index] = projected
	}
	if plan.modifiers == "" {
		return result, true, nil
	}
	result, err := e.applyResultModifiers(ctx, result, plan.modifiers)
	return result, true, err
}

type callTailRowResult struct {
	idx int
	res *ExecuteResult
	err error
}

func (e *StorageExecutor) executeCallTailParallel(
	ctx context.Context,
	seed *ExecuteResult,
	tail string,
	usedCols []int,
	expectedCols []string,
) (*ExecuteResult, bool, error) {
	if len(usedCols) == 0 || len(seed.Rows) <= 1 {
		return nil, false, nil
	}
	workers := runtime.GOMAXPROCS(0)
	if workers < 2 {
		workers = 2
	}
	if workers > 8 {
		workers = 8
	}
	if workers > len(seed.Rows) {
		workers = len(seed.Rows)
	}
	type job struct {
		idx int
		row []interface{}
	}
	jobs := make(chan job, len(seed.Rows))
	results := make(chan callTailRowResult, len(seed.Rows))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				res, err := e.executeCallTailSingleRow(ctx, seed.Columns, j.row, tail, usedCols, expectedCols)
				results <- callTailRowResult{idx: j.idx, res: res, err: err}
			}
		}()
	}
	for i, row := range seed.Rows {
		jobs <- job{idx: i, row: row}
	}
	close(jobs)
	wg.Wait()
	close(results)

	ordered := make([]callTailRowResult, len(seed.Rows))
	for rr := range results {
		ordered[rr.idx] = rr
	}
	combined, err := combineCallTailRowResults(ordered, expectedCols)
	return combined, true, err
}

// combineCallTailRowResults concatenates per-row CALL-tail results in row
// order, for the sequential and the parallel per-row paths alike (#547): the
// first failing row's error (in row order, so the parallel path reports the
// same one), and the tail's columns when no row produced any.
func combineCallTailRowResults(results []callTailRowResult, expectedCols []string) (*ExecuteResult, error) {
	var combined *ExecuteResult
	for _, result := range results {
		if result.err != nil {
			return nil, result.err
		}
		if result.res == nil {
			continue
		}
		if combined == nil {
			combined = &ExecuteResult{
				Columns: append([]string{}, result.res.Columns...),
				Rows:    make([][]interface{}, 0, len(result.res.Rows)),
			}
		}
		combined.Stats = mergeQueryStats(combined.Stats, result.res.Stats)
		combined.Rows = append(combined.Rows, result.res.Rows...)
	}
	if combined == nil {
		return &ExecuteResult{Columns: append([]string{}, expectedCols...), Rows: [][]interface{}{}}, nil
	}
	return combined, nil
}

func (e *StorageExecutor) executeCallTailSingleRow(
	ctx context.Context,
	seedCols []string,
	row []interface{},
	tail string,
	usedCols []int,
	expectedCols []string,
) (*ExecuteResult, error) {
	params := map[string]interface{}{}
	prefix := make([]string, 0, len(usedCols)+2)
	withBindings := make([]string, 0, len(usedCols))
	predicates := make([]string, 0, len(usedCols))
	tailIsMatch := tailStartsWithMatchClause(tail)

	for _, i := range usedCols {
		if i >= len(row) {
			continue
		}
		col := seedCols[i]
		val := row[i]
		if node, ok := val.(*storage.Node); ok {
			pname := "seed_id_" + col
			if node != nil {
				params[pname] = string(node.ID)
			} else {
				params[pname] = nil
			}
			if tailIsMatch {
				predicates = append(predicates, fmt.Sprintf("id(%s) = $%s", col, pname))
			} else {
				prefix = append(prefix, fmt.Sprintf("MATCH (%s) WHERE id(%s) = $%s", col, col, pname))
				withBindings = append(withBindings, col)
			}
			continue
		}
		pname := "seed_" + col
		params[pname] = val
		withBindings = append(withBindings, fmt.Sprintf("$%s AS %s", pname, col))
	}

	query := buildCallTailPredicateInjection(ctx, tail, predicates)
	if len(withBindings) > 0 {
		prefix = append(prefix, "WITH "+strings.Join(withBindings, ", "))
	}
	if len(prefix) > 0 {
		query = strings.Join(prefix, " ") + " " + query
	}

	inner, err := e.executeInternal(ctx, query, params)
	if err != nil {
		return nil, err
	}
	if len(expectedCols) > 0 && len(expectedCols) == len(inner.Columns) {
		inner.Columns = append([]string{}, expectedCols...)
	}
	return inner, nil
}

// callTailProjectionPlan is a CALL tail that is exactly WITH … [WHERE …]
// RETURN …, run over the yielded rows by the pipeline's WITH and RETURN
// appliers without the general pipeline's routing.
type callTailProjectionPlan struct {
	// relationship is the optional MATCH admission that precedes WITH.
	relationship *callTailRelationshipMatchPlan
	withClause   string
	returnClause string
	// limitToken / skipToken are the RETURN's LIMIT / SKIP, a literal or a
	// parameter, checked per execution (the parameter's value can change).
	limitToken string
	skipToken  string
	// passThroughWith is a WITH whose items are all row variables under
	// their own names, with no ORDER BY / SKIP / LIMIT / DISTINCT: it only
	// filters (withWhere). The plan then filters the rows with the pipeline's
	// row filter instead of rebuilding each one; the RETURN (never *) reads
	// only the variables the WITH keeps.
	passThroughWith bool
	withWhere       string
}

// Parsed CALL-tail plans, cached by tail text: a nil plan (a tail the plan
// doesn't cover) is cached too.
var (
	callTailProjectionPlans        = newBoundedCache[string, *callTailProjectionPlan](1024, boundedCacheStringShardIndex)
	callTailRelationshipMatchPlans = newBoundedCache[string, *callTailProjectionPlan](1024, boundedCacheStringShardIndex)
)

// callTailRelationshipMatchPlan is a CALL tail MATCH (a)-[r:T {key: y.p}]->(b)
// [WHERE …] WITH … RETURN … over a yielded relationship y: r is bound to y
// itself when its type and key property match, and a and b to its end nodes.
type callTailRelationshipMatchPlan struct {
	startVar       string
	startLabel     string
	relVar         string
	relType        string
	propertyKey    string
	propertyExpr   string
	propertySource string
	endVar         string
	endLabel       string
	whereClause    string
}

type callTailRelationshipPatternParts struct {
	startVar     string
	startLabel   string
	relVar       string
	relType      string
	propertyKey  string
	propertyExpr string
	endVar       string
	endLabel     string
	rest         string
}

func (e *StorageExecutor) tryExecuteCallTailProjectionFilter(
	ctx context.Context,
	seed *ExecuteResult,
	tail string,
	expectedCols []string,
) (*ExecuteResult, bool, error) {
	plan, ok, err := e.parseCallTailProjectionPlan(ctx, tail)
	if err != nil {
		return nil, true, err
	}
	if !ok || plan.relationship != nil {
		return nil, false, nil
	}
	rows := make([]pipelineRow, 0, len(seed.Rows))
	for _, seedRow := range seed.Rows {
		rows = append(rows, callTailRow(ctx, seed, seedRow))
	}
	result, ok := e.executeCallTailProjectionPlan(ctx, plan, rows, expectedCols)
	if !ok {
		return nil, false, nil
	}
	e.markCallTailProjectionFastPathUsed()
	return result, true, nil
}

// executeCallTailProjectionPlan applies the plan's WITH (and its WHERE), then
// its RETURN with ORDER BY / SKIP / LIMIT, with the pipeline's appliers. ok is
// false when an applier declines; nothing has been written then.
func (e *StorageExecutor) executeCallTailProjectionPlan(
	ctx context.Context,
	plan *callTailProjectionPlan,
	rows []pipelineRow,
	expectedCols []string,
) (*ExecuteResult, bool) {
	var projected []pipelineRow
	if plan.passThroughWith {
		projected = e.filterPipelineRows(ctx, rows, plan.withWhere)
	} else {
		var ok bool
		projected, ok = e.pipelineApplyWith(ctx, rows, composedPipelineClause(ctx, pipelineClauseWith, plan.withClause), nil, false)
		if !ok {
			return nil, false
		}
	}
	result, ok := e.pipelineApplyReturn(ctx, projected, plan.returnClause)
	if !ok {
		return nil, false
	}
	if len(expectedCols) > 0 && len(expectedCols) == len(result.Columns) {
		result.Columns = append([]string{}, expectedCols...)
	}
	return result, true
}

func (e *StorageExecutor) tryExecuteCallTailRelationshipMatchProjection(
	ctx context.Context,
	seed *ExecuteResult,
	tail string,
	expectedCols []string,
) (*ExecuteResult, bool, error) {
	projection, ok, err := e.parseCallTailProjectionPlan(ctx, tail)
	if err != nil {
		return nil, true, err
	}
	if !ok || projection.relationship == nil {
		return nil, false, nil
	}
	plan := projection.relationship
	rows := make([]pipelineRow, 0, len(seed.Rows))
	nodes := make(map[storage.NodeID]*storage.Node)
	getNode := func(id storage.NodeID) (*storage.Node, error) {
		if node := nodes[id]; node != nil {
			return node, nil
		}
		node, err := e.getQueryNode(ctx, e.storage, id)
		if err == nil && node != nil {
			nodes[id] = node
		}
		return node, err
	}
	for _, seedRow := range seed.Rows {
		values := callTailRow(ctx, seed, seedRow)
		relationship, ok := values[plan.propertySource].(*storage.Edge)
		if !ok || relationship == nil {
			continue
		}
		if plan.relType != "" && relationship.Type != plan.relType {
			continue
		}
		expected, _ := e.evaluateRowExpressionWithContext(ctx, plan.propertyExpr, values)
		if expected == nil || !e.compareEqual(relationship.Properties[plan.propertyKey], expected) {
			continue
		}
		startNode, err := getNode(relationship.StartNode)
		if err != nil || startNode == nil {
			continue
		}
		endNode, err := getNode(relationship.EndNode)
		if err != nil || endNode == nil {
			continue
		}
		if plan.startLabel != "" && !containsString(startNode.Labels, plan.startLabel) {
			continue
		}
		if plan.endLabel != "" && !containsString(endNode.Labels, plan.endLabel) {
			continue
		}
		matched := make(pipelineRow, util.SafePreallocSum(len(values), 3))
		for key, value := range values {
			matched[key] = value
		}
		matched[plan.startVar] = startNode
		matched[plan.relVar] = relationship
		matched[plan.endVar] = endNode
		if plan.whereClause != "" && !e.evaluateRowPredicate(ctx, plan.whereClause, matched) {
			continue
		}
		rows = append(rows, matched)
	}
	result, ok := e.executeCallTailProjectionPlan(ctx, projection, rows, expectedCols)
	if !ok {
		return nil, false, nil
	}
	e.markCallTailProjectionFastPathUsed()
	return result, true, nil
}

func parseCallTailRelationshipPattern(tail string) (callTailRelationshipPatternParts, bool) {
	var parts callTailRelationshipPatternParts
	rest := strings.TrimSpace(tail)
	if !hasPrefixFoldASCII(rest, "MATCH") {
		return parts, false
	}
	rest = strings.TrimSpace(rest[len("MATCH"):])
	startVar, startLabel, rest, ok := parseCallTailNodeToken(rest)
	if !ok {
		return parts, false
	}
	rest = strings.TrimLeftFunc(rest, cyphertext.IsWhitespace)
	if !strings.HasPrefix(rest, "-") {
		return parts, false
	}
	rest = strings.TrimSpace(rest[1:])
	relInside, rest, ok := parseCallTailDelimited(rest, '[', ']')
	if !ok {
		return parts, false
	}
	relVar, relType, propertyKey, propertyExpr, ok := parseCallTailRelationshipToken(relInside)
	if !ok {
		return parts, false
	}
	rest = strings.TrimSpace(rest)
	if !strings.HasPrefix(rest, "->") {
		return parts, false
	}
	rest = strings.TrimSpace(rest[2:])
	endVar, endLabel, rest, ok := parseCallTailNodeToken(rest)
	if !ok {
		return parts, false
	}
	parts.startVar = startVar
	parts.startLabel = startLabel
	parts.relVar = relVar
	parts.relType = relType
	parts.propertyKey = propertyKey
	parts.propertyExpr = propertyExpr
	parts.endVar = endVar
	parts.endLabel = endLabel
	parts.rest = rest
	return parts, true
}

func parseCallTailNodeToken(input string) (variable, label, rest string, ok bool) {
	inside, rest, ok := parseCallTailDelimited(strings.TrimSpace(input), '(', ')')
	if !ok {
		return "", "", "", false
	}
	variable, label, ok = parseCallTailIdentifierAndOptionalType(inside)
	if !ok || variable == "" {
		return "", "", "", false
	}
	return variable, label, rest, true
}

func parseCallTailRelationshipToken(input string) (variable, relType, propertyKey, propertyExpr string, ok bool) {
	rest := strings.TrimSpace(input)
	variable, rest, ok = parseCallTailIdentifier(rest)
	if !ok || variable == "" {
		return "", "", "", "", false
	}
	rest = strings.TrimSpace(rest)
	if strings.HasPrefix(rest, ":") {
		rest = strings.TrimSpace(rest[1:])
		relType, rest, ok = parseCallTailIdentifier(rest)
		if !ok || relType == "" {
			return "", "", "", "", false
		}
		rest = strings.TrimSpace(rest)
	}
	if rest == "" {
		return variable, relType, "", "", true
	}
	if !strings.HasPrefix(rest, "{") {
		return "", "", "", "", false
	}
	propertyKey, propertyExpr, rest, ok = parseCallTailSinglePropertyMap(rest)
	if !ok || strings.TrimSpace(rest) != "" {
		return "", "", "", "", false
	}
	return variable, relType, propertyKey, propertyExpr, true
}

func parseCallTailIdentifierAndOptionalType(input string) (variable, label string, ok bool) {
	rest := strings.TrimSpace(input)
	variable, rest, ok = parseCallTailIdentifier(rest)
	if !ok || variable == "" {
		return "", "", false
	}
	rest = strings.TrimSpace(rest)
	if rest == "" {
		return variable, "", true
	}
	if !strings.HasPrefix(rest, ":") {
		return "", "", false
	}
	rest = strings.TrimSpace(rest[1:])
	label, rest, ok = parseCallTailIdentifier(rest)
	if !ok || label == "" || strings.TrimSpace(rest) != "" {
		return "", "", false
	}
	return variable, label, true
}

func parseCallTailIdentifier(input string) (string, string, bool) {
	return parseIdentifierToken(input)
}

func parseCallTailDelimited(input string, open, close byte) (inside, rest string, ok bool) {
	return extractDelimitedSection(strings.TrimSpace(input), rune(open), rune(close))
}

func parseCallTailSinglePropertyMap(input string) (key, expr, rest string, ok bool) {
	inside, rest, ok := parseCallTailDelimited(input, '{', '}')
	if !ok {
		return "", "", "", false
	}
	parts := splitTopLevelComma(inside)
	if len(parts) != 1 {
		return "", "", "", false
	}
	inside = parts[0]
	colonIdx := findTopLevelMapKeyValueSeparator(inside)
	if colonIdx <= 0 {
		return "", "", "", false
	}
	key = strings.TrimSpace(inside[:colonIdx])
	expr = strings.TrimSpace(inside[colonIdx+1:])
	if !cyphertext.IsIdentifier(key) || expr == "" {
		return "", "", "", false
	}
	return key, expr, rest, true
}

func resolveOptionalIntLiteralOrParam(ctx context.Context, raw string) (int, bool) {
	if strings.TrimSpace(raw) == "" {
		return -1, true
	}
	return resolveIntLiteralOrParam(ctx, raw)
}

func resolveIntLiteralOrParam(ctx context.Context, raw string) (int, bool) {
	raw = strings.TrimSpace(raw)
	if strings.HasPrefix(raw, "$") {
		value, ok := getParamsFromContext(ctx)[strings.TrimPrefix(raw, "$")]
		if !ok {
			return 0, false
		}
		return convert.ToInt(value, convert.IntegerFloat)
	}
	integer, err := strconv.Atoi(raw)
	return integer, err == nil
}

// callTailPlanClauseKeywords start the clauses that can follow a CALL's (or
// a SHOW command's) YIELD, ending its YIELD items and segments; a compiled
// CALL-tail projection plan can't hold them between its WITH and RETURN.
var callTailPlanClauseKeywords = []string{
	"MATCH", "OPTIONAL", "UNWIND", "CALL", "WITH", "CREATE", "MERGE",
	"SET", "DELETE", "DETACH", "REMOVE", "FOREACH", "LOAD", "UNION",
	// Cypher 25's clauses (#907).
	"FILTER", "LET", "FOR", "FINISH", "INSERT",
}

// parseCallTailProjectionPlan returns the tail's projection plan, parsed once
// per tail text, when its LIMIT / SKIP resolve to integers for this execution.
func (e *StorageExecutor) parseCallTailProjectionPlan(ctx context.Context, tail string) (*callTailProjectionPlan, bool, error) {
	info, err := e.analyzer.Analyze(ctx, tail)
	if err != nil {
		return nil, false, err
	}
	if info.Writes() {
		return nil, false, nil
	}
	cache := callTailProjectionPlans
	if hasPrefixFoldASCII(strings.TrimSpace(tail), "MATCH ") {
		cache = callTailRelationshipMatchPlans
	}
	plan, cached := cache.get(tail)
	if !cached {
		plan = e.planCallTailProjection(ctx, tail)
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		cache.put(tail, plan)
	}
	if plan == nil || !callTailPlanTokensResolve(ctx, plan) {
		return nil, false, nil
	}
	return plan, true, nil
}

// callTailPlanTokensResolve reports whether the plan's LIMIT and SKIP are a
// literal or a bound integer parameter; other forms are the pipeline's.
func callTailPlanTokensResolve(ctx context.Context, plan *callTailProjectionPlan) bool {
	if _, ok := resolveOptionalIntLiteralOrParam(ctx, plan.limitToken); !ok {
		return false
	}
	_, ok := resolveOptionalIntLiteralOrParam(ctx, plan.skipToken)
	return ok
}

// planCallTailProjection parses WITH … [WHERE …] RETURN …, optionally
// preceded by a relationship MATCH over a yielded relationship, or returns nil.
func (e *StorageExecutor) planCallTailProjection(ctx context.Context, tail string) *callTailProjectionPlan {
	trimmed := strings.TrimSpace(tail)
	if hasPrefixFoldASCII(trimmed, "MATCH ") {
		parts, ok := parseCallTailRelationshipPattern(trimmed)
		if !ok {
			return nil
		}
		rest := strings.TrimSpace(parts.rest)
		withIdx := topLevelKeywordIndex(ctx, rest, "WITH")
		if withIdx < 0 {
			return nil
		}
		whereClause := strings.TrimSpace(rest[:withIdx])
		if whereClause != "" {
			if !hasPrefixFoldASCII(whereClause, "WHERE ") {
				return nil
			}
			whereClause = strings.TrimSpace(whereClause[len("WHERE "):])
		}
		projection := e.planCallTailProjection(ctx, strings.TrimSpace(rest[withIdx:]))
		if projection == nil {
			return nil
		}
		propertyExpr := strings.TrimSpace(parts.propertyExpr)
		propertySource := ""
		if dotIdx := strings.Index(propertyExpr, "."); dotIdx > 0 {
			propertySource = strings.TrimSpace(propertyExpr[:dotIdx])
		}
		if parts.propertyKey == "" || propertySource == "" {
			return nil
		}
		projection.relationship = &callTailRelationshipMatchPlan{
			startVar:       parts.startVar,
			startLabel:     parts.startLabel,
			relVar:         parts.relVar,
			relType:        parts.relType,
			propertyKey:    parts.propertyKey,
			propertyExpr:   propertyExpr,
			propertySource: propertySource,
			endVar:         parts.endVar,
			endLabel:       parts.endLabel,
			whereClause:    whereClause,
		}
		return projection
	}
	if !hasPrefixFoldASCII(trimmed, "WITH ") {
		return nil
	}
	withIdx := len("WITH ")
	returnIdx := topLevelKeywordIndex(ctx, trimmed, "RETURN")
	if returnIdx < 0 {
		return nil
	}
	beforeReturn := strings.TrimSpace(trimmed[withIdx:returnIdx])
	returnAndModifiers := strings.TrimSpace(trimmed[returnIdx+len("RETURN"):])
	if beforeReturn == "" || returnAndModifiers == "" {
		return nil
	}
	// The plan covers exactly WITH … [WHERE …] RETURN …; a tail with another
	// clause between them (WITH label MATCH (n) RETURN …) is the pipeline's.
	for _, keyword := range callTailPlanClauseKeywords {
		if topLevelKeywordIndex(ctx, beforeReturn, keyword) >= 0 {
			return nil
		}
	}

	withProjection := beforeReturn
	if whereIdx := topLevelKeywordIndex(ctx, beforeReturn, "WHERE"); whereIdx >= 0 {
		withProjection = strings.TrimSpace(beforeReturn[:whereIdx])
	}
	if withProjection == "" {
		return nil
	}
	returnProjection, orderBy, limitToken, skipToken := splitCallTailProjectionModifiers(ctx, returnAndModifiers)
	if returnProjection == "" {
		return nil
	}
	// The plan projects row by row: aggregation, DISTINCT and SKIP / LIMIT
	// expressions (LIMIT 0 + 1) are the pipeline's (executeCallTailPipeline).
	if startsWithDistinct(withProjection) || startsWithDistinct(returnProjection) ||
		containsAggregateFunc(withProjection) || containsAggregateFunc(returnProjection) || containsAggregateFunc(orderBy) {
		return nil
	}
	withItems := e.parseReturnItems(ctx, withProjection)
	returnItems := e.parseReturnItems(ctx, returnProjection)
	if len(withItems) == 0 || len(returnItems) == 0 || hasStarReturnItem(withItems) || hasStarReturnItem(returnItems) {
		return nil
	}
	plan := &callTailProjectionPlan{
		withClause:   "WITH " + beforeReturn,
		returnClause: "RETURN " + returnAndModifiers,
		limitToken:   limitToken,
		skipToken:    skipToken,
	}
	plan.passThroughWith = true
	for _, keyword := range []string{"ORDER BY", "SKIP", "LIMIT"} {
		if topLevelKeywordIndex(ctx, beforeReturn, keyword) >= 0 {
			plan.passThroughWith = false
		}
	}
	for _, item := range withItems {
		if !cyphertext.IsIdentifier(item.expr) || item.alias != item.expr {
			plan.passThroughWith = false
		}
	}
	if whereIdx := topLevelKeywordIndex(ctx, beforeReturn, "WHERE"); whereIdx >= 0 {
		plan.withWhere = strings.TrimSpace(beforeReturn[whereIdx+len("WHERE"):])
	}
	return plan
}

func cloneStringInterfaceMap(values map[string]interface{}) map[string]interface{} {
	out := make(map[string]interface{}, len(values))
	for key, value := range values {
		out[key] = value
	}
	return out
}

func hasStarReturnItem(items []returnItem) bool {
	for _, item := range items {
		if strings.TrimSpace(item.expr) == "*" {
			return true
		}
	}
	return false
}

func splitCallTailProjectionModifiers(ctx context.Context, returnAndModifiers string) (projection, orderBy, limitToken, skipToken string) {
	projection = strings.TrimSpace(returnAndModifiers)
	modifierStart := len(projection)
	for _, kw := range []string{"ORDER BY", "SKIP", "LIMIT"} {
		if idx := topLevelKeywordIndex(ctx, projection, kw); idx >= 0 && idx < modifierStart {
			modifierStart = idx
		}
	}
	modifiers := ""
	if modifierStart < len(projection) {
		modifiers = strings.TrimSpace(projection[modifierStart:])
		projection = strings.TrimSpace(projection[:modifierStart])
	}
	if modifiers == "" {
		return projection, "", "", ""
	}
	if orderIdx := topLevelKeywordIndex(ctx, modifiers, "ORDER BY"); orderIdx >= 0 {
		end := len(modifiers)
		for _, kw := range []string{"SKIP", "LIMIT"} {
			if idx := topLevelKeywordIndex(ctx, modifiers[orderIdx:], kw); idx >= 0 {
				abs := orderIdx + idx
				if abs > orderIdx && abs < end {
					end = abs
				}
			}
		}
		orderBy = strings.TrimSpace(modifiers[orderIdx:end])
	}
	limitToken = extractCallTailModifierToken(ctx, modifiers, "LIMIT")
	skipToken = extractCallTailModifierToken(ctx, modifiers, "SKIP")
	return projection, orderBy, limitToken, skipToken
}

// extractCallTailModifierToken returns the whole value of keyword (SKIP or
// LIMIT) in modifiers, up to the next modifier: an expression such as
// LIMIT 0 + 1 stays whole, so the projection plan declines it instead of
// reading LIMIT 0 (#572).
func extractCallTailModifierToken(ctx context.Context, modifiers, keyword string) string {
	idx := topLevelKeywordIndex(ctx, modifiers, keyword)
	if idx < 0 {
		return ""
	}
	rest := modifiers[idx+len(keyword):]
	end := len(rest)
	for _, next := range []string{"ORDER BY", "SKIP", "LIMIT"} {
		if nextIdx := topLevelKeywordIndex(ctx, rest, next); nextIdx >= 0 && nextIdx < end {
			end = nextIdx
		}
	}
	return strings.TrimSpace(rest[:end])
}

func callTailHasRelationshipTypeConstraint(tail string) bool {
	for from := 0; from < len(tail); {
		open, close := readRelationshipBracket(tail, from, requireClosedRelationship)
		if open < 0 {
			return false
		}
		if findTopLevelOperator(tail[open+1:close], ":", false, true) >= 0 {
			return true
		}
		from = close + 1
	}
	return false
}

// callTailRow returns a yielded row as a pipeline row, with the statement's
// parameters bound as "$name" the way the statement pipeline binds them, so a
// typed parameter (a list or map the text substitution keeps typed) resolves
// in a CALL tail's WHERE and projections.
func callTailRow(ctx context.Context, seed *ExecuteResult, row []interface{}) pipelineRow {
	params := getParamsFromContext(ctx)
	values := make(pipelineRow, len(seed.Columns)+len(params))
	for i, col := range seed.Columns {
		if i < len(row) {
			values[col] = row[i]
		} else {
			values[col] = nil
		}
	}
	bindParameterRow(ctx, values)
	return values
}

// callTailRowSource hands on seed's rows as callTailRow makes them, in one map
// that is valid until the next row.
func callTailRowSource(ctx context.Context, seed *ExecuteResult) pipelineRowSource {
	return func(yield func(pipelineRow) bool) bool {
		var values pipelineRow
		for index, row := range seed.Rows {
			if index%pipelineMaterializedCancelCheck == 0 {
				if err := ctx.Err(); err != nil {
					recordExpressionFailure(ctx, err)
					return false
				}
			}
			if values == nil {
				values = callTailRow(ctx, seed, row)
			} else {
				for i, column := range seed.Columns {
					values[column] = nil
					if i < len(row) {
						values[column] = row[i]
					}
				}
			}
			if !yield(values) {
				return true
			}
		}
		return true
	}
}

func splitPathAssignment(patternPart string) (string, string, bool) {
	eqIdx := strings.Index(patternPart, "=")
	if eqIdx == -1 {
		return "", "", false
	}
	left := strings.TrimSpace(patternPart[:eqIdx])
	right := strings.TrimSpace(patternPart[eqIdx+1:])
	if left == "" || right == "" {
		return "", "", false
	}
	return left, right, true
}

// isIdentifierReferenced compares identifier tokens with a binding's decoded
// name. cyphertext.ScanIdentifier owns identifier decoding, including doubled
// backticks; matching raw query bytes loses those imported bindings.
// This is a conservative name check, not a scope or variable-role analysis.
func isIdentifierReferenced(query, identifier string) bool {
	if strings.TrimSpace(identifier) == "" {
		return false
	}
	for index := 0; index < len(query); {
		if isCypherStringQuoteByte(query[index]) {
			index = skipCypherQuotedText(query, index, query[index])
			continue
		}
		if end := queryCommentEnd(query, index); end > index {
			index = end
			continue
		}
		name, ok := cyphertext.ScanIdentifier(query, index)
		if !ok || (!isCypherBacktickByte(query[index]) && index > 0 && cyphertext.NamePartAt(query, index-1)) {
			index++
			continue
		}
		if name.Value == identifier {
			return true
		}
		index = name.End
	}
	return false
}

// findKeywordIndexInContext returns the index of keyword's first occurrence
// at the top level of s, or -1: topLevelKeywordIndex, the one scanner. A
// keyword inside parentheses, a list or braces (a function call's or list
// comprehension's WHERE, a subquery body) isn't the clause's; nor is one in a
// string, a quoted name or a comment, the WITH of STARTS WITH / ENDS WITH, or
// a clause keyword used as a name.
func findKeywordIndexInContext(ctx context.Context, s, keyword string) int {
	return topLevelKeywordIndex(ctx, s, keyword)
}

// applyYieldFilter applies a procedure call's YIELD to the procedure's rows.
// It selects and aliases the yielded columns, then filters the rows with the
// YIELD's WHERE and orders / pages them with its ORDER BY / SKIP / LIMIT the
// way a WITH does: through the pipeline, over the aliased rows, so the
// predicate sees the aliases and evaluates like any other WHERE (#530).
func (e *StorageExecutor) applyYieldFilter(ctx context.Context, result *ExecuteResult, yield *yieldClause) (*ExecuteResult, error) {
	if yield == nil {
		return result, nil
	}
	if err := validateYieldColumnsExist(result.Columns, yield); err != nil {
		return nil, err
	}

	// Apply column selection and aliasing (if not YIELD *)
	if !yield.yieldAll && len(yield.items) > 0 {
		colIndex := make(map[string]int, len(result.Columns))
		for i, col := range result.Columns {
			colIndex[col] = i
		}
		newColumns := make([]string, 0, len(yield.items))
		inPlace := len(yield.items) == len(result.Columns)
		for i, item := range yield.items {
			newColumns = append(newColumns, item.column())
			inPlace = inPlace && colIndex[item.name] == i
		}
		// Rows that already hold just the yielded columns, in their order, are
		// kept as they are.
		if !inPlace || slices.ContainsFunc(result.Rows, func(row []interface{}) bool { return len(row) != len(yield.items) }) {
			newRows := make([][]interface{}, 0, len(result.Rows))
			for index, row := range result.Rows {
				if index%pipelineMaterializedCancelCheck == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				newRow := make([]interface{}, len(yield.items))
				for i, item := range yield.items {
					if idx, ok := colIndex[item.name]; ok && idx < len(row) {
						newRow[i] = row[idx]
					}
				}
				newRows = append(newRows, newRow)
			}
			result.Rows = newRows
		}
		result.Columns = newColumns
	}
	if !yield.hasModifiers() {
		return result, nil
	}

	rows := make([]pipelineRow, 0, len(result.Rows))
	for _, row := range result.Rows {
		rows = append(rows, callTailRow(ctx, result, row))
	}
	rows = e.filterPipelineRows(ctx, rows, yield.where)
	if yield.orderBy != "" || yield.skip != "" || yield.limit != "" {
		var with strings.Builder
		with.WriteString("WITH *")
		if yield.orderBy != "" {
			with.WriteString(" ORDER BY " + yield.orderBy)
		}
		if yield.skip != "" {
			with.WriteString(" SKIP " + yield.skip)
		}
		if yield.limit != "" {
			with.WriteString(" LIMIT " + yield.limit)
		}
		ordered, ok := e.pipelineApplyWith(ctx, rows, composedPipelineClause(ctx, pipelineClauseWith, with.String()), nil, false)
		if !ok {
			// SKIP / LIMIT passed the compile-time checks (validateYieldModifiers),
			// so only a parameter can make them invalid here.
			return nil, localizedStatusError("Neo.ClientError.Statement.ArgumentError", "InvalidArgumentType",
				localization.CypherCoreYieldPaginationInvalid())
		}
		rows = ordered
	}
	result.Rows = make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		values := make([]interface{}, len(result.Columns))
		for i, column := range result.Columns {
			values[i] = row[column]
		}
		result.Rows = append(result.Rows, values)
	}
	return result, nil
}

func (e *StorageExecutor) executeCall(ctx context.Context, cypher string) (*ExecuteResult, error) {
	return e.executeProcedureCall(ctx, cypher, false)
}

// executeProcedureCall runs a procedure call and the tail after it. inQuery is
// true when the call is part of a larger query whose other clauses the caller
// runs (MATCH … CALL, a CALL in a tail): its YIELD may then filter, order and
// page, which a standalone call can't (validateYieldModifiers).
func (e *StorageExecutor) executeProcedureCall(ctx context.Context, cypher string, inQuery bool) (callResult *ExecuteResult, callErr error) {
	// A RETURN right after YIELD is the start of the tail, like any other
	// clause, so it runs over all yielded rows (executeCallTail): an aggregate
	// in it groups the rows, and ORDER BY / SKIP / LIMIT apply to all of them.
	parts := splitChainedProcedureCall(ctx, cypher)
	callCypher := parts.callOnly
	tailCypher := parts.tail

	// Parse YIELD clause for post-processing
	yield := parseYieldClause(ctx, callCypher)
	if err := e.validateYieldModifiers(ctx, yield, inQuery || strings.TrimSpace(tailCypher) != "" || endsInFinish(ctx, cypher)); err != nil {
		return nil, err
	}

	// Registry-first path: canonical procedure contract for built-ins and UDFs.
	ensureBuiltInProceduresRegistered()
	// The statement's procedure name, or the error the CALL fragment's own
	// parse produced: a context that ended after admission must keep its
	// cancellation instead of looking up the empty name a failed parse leaves.
	procName, err := extractProcedureName(ctx, callCypher)
	if err != nil {
		return nil, err
	}
	// A standalone CALL uses this owner instead of the composite pipeline.
	// Give a safe trailing page the same bounded entity read as that path.
	handlerCtx := ctx
	if !inQuery {
		var tail []pipelineClause
		if tailCypher != "" {
			if clauses, split := splitPipelineClausesAllowingProcedureCalls(ctx, tailCypher); split {
				tail = clauses
				if limit, bounded := e.fulltextProcedureTailLimit(ctx, callCypher, clauses); bounded {
					ctx = context.WithValue(ctx, fulltextResultLimitKey{}, limit)
				}
			}
		}
		// Only this call's handler learns it: the tail's own calls have theirs.
		handlerCtx = e.withProcedureNodeDemand(ctx, callCypher, tail)
	}
	if proc, found := globalProcedureRegistry.Get(procName); found {
		hasTail := strings.TrimSpace(tailCypher) != ""
		if err := validateProcedureArgumentPassingMode(proc.Spec, strings.Contains(callCypher, "("), inQuery || hasTail || yield != nil); err != nil {
			return nil, err
		}
		if err := validateProcedureYieldBindings(yield, hasTail); err != nil {
			return nil, err
		}
		if !inQuery {
			var end func(context.Context) error
			ctx, end = e.withCallSources(ctx, proc.Spec, cypher)
			defer func() {
				if endErr := end(ctx); endErr != nil && callErr == nil {
					callResult, callErr = nil, endErr
				}
			}()
		}
		tracked := pipelineMutationSourcesEnabled(ctx) && !e.writesApart(proc.Spec)
		argumentCtx, arguments := ctx, (*pipelineObservationScope)(nil)
		if tracked {
			argumentCtx, arguments = pipelineBeginObservationScope(ctx)
		}
		args, err := e.extractBoundProcedureInvocationArguments(argumentCtx, proc.Spec, callCypher)
		var read pipelineEntitySourceSet
		read.mergeUnique(arguments.finish())
		if err != nil {
			return nil, err
		}
		if yield == nil && strings.TrimSpace(tailCypher) != "" && len(proc.Spec.Returns) > 0 {
			for _, column := range proc.Spec.Returns {
				if referencesVariable(tailCypher, column.Name) {
					return nil, newSemanticError(
						"Neo.ClientError.Statement.SyntaxError",
						"UndefinedVariable",
						fmt.Sprintf("procedure output %s must be introduced with YIELD", column.Name),
					)
				}
			}
		}
		procedureCtx, finishProcedure := ctx, func() []pipelineEntitySource { return nil }
		if tracked {
			procedureCtx, finishProcedure = pipelineBeginProcedureScope(ctx)
		}
		procedureCtx, procedureExec := e.systemProcedureScope(procedureCtx)
		procedureCtx, procedureExec = procedureExec.bindBoostedFineGrainedProcedure(procedureCtx, procName)
		if proc.Spec.OwnsTransactions {
			if err := procedureExec.checkPeriodicTransactionScope(procedureCtx, procName); err != nil {
				return nil, err
			}
		}
		result, err := procedureExec.executeProcedureHandler(withProcedureReadScope(procedureCtx, procName), proc, callCypher, args)
		read.mergeUnique(finishProcedure())
		if err != nil {
			return nil, procedureRuntimeError(procName, err)
		}
		if tracked && e.procedureCallMayWrite(ctx, proc, callCypher) {
			if err := recordObservedSources(ctx, e.getStorage(ctx), read.list); err != nil {
				return nil, err
			}
		}
		if hasTail && len(read.list) != 0 {
			ctx = context.WithValue(ctx, callTailSourcesKey{}, read.list)
		}
		if proc.User {
			result = runtimeProcedureResult(result)
		}
		if yield != nil {
			result, err = e.applyYieldFilter(ctx, result, yield)
			if err != nil {
				return nil, err
			}
		}
		if strings.TrimSpace(tailCypher) != "" {
			if yield == nil && len(proc.Spec.Returns) == 0 {
				// A void procedure leaves the row it was called for as it
				// is: the clauses after it run once, as after any other
				// leading clause.
				seed := &ExecuteResult{Columns: []string{}, Rows: [][]interface{}{{}}}
				if result != nil {
					seed.Stats = result.Stats
					mergeOptimisticMetadata(seed, result)
				}
				result = seed
			}
			return e.executeCallTail(ctx, result, tailCypher)
		}
		return result, nil
	}

	// Terminal chokepoint of the converged procedure router: every built-in
	// procedure is registered, so an unrecognized name is rejected here.
	return nil, unknownProcedureError(procName)
}

// callDbLabels lists the distinct node labels the graph holds, in the schema
// token order.
func (e *StorageExecutor) callDbLabels(ctx context.Context) (*ExecuteResult, error) {
	labelSet := make(map[string]bool)
	if err := e.readGraphTokenKeys(ctx, graphTokenLabels, labelSet); err != nil {
		return nil, err
	}

	result := &ExecuteResult{
		Columns: columnNames(dbLabelsColumns),
		Rows:    make([][]interface{}, 0, len(labelSet)),
	}
	for _, label := range readSchemaTokenOrder(ctx, e.storage.GetSchema(), collection.SortedKeys(labelSet), false) {
		result.Rows = append(result.Rows, []interface{}{label})
	}
	return result, nil
}

// callDbRelationshipTypes lists the distinct relationship types the graph
// holds, in the schema token order.
func (e *StorageExecutor) callDbRelationshipTypes(ctx context.Context) (*ExecuteResult, error) {
	typeSet := make(map[string]bool)
	if err := e.readGraphTokenKeys(ctx, graphTokenRelationshipTypes, typeSet); err != nil {
		return nil, err
	}

	result := &ExecuteResult{
		Columns: columnNames(dbRelationshipTypesColumns),
		Rows:    make([][]interface{}, 0, len(typeSet)),
	}
	for _, relType := range readSchemaTokenOrder(ctx, e.storage.GetSchema(), collection.SortedKeys(typeSet), true) {
		result.Rows = append(result.Rows, []interface{}{relType})
	}
	return result, nil
}

// The schema catalogs db.indexes, db.index.stats and db.constraints read, and
// the population-state lookup a VECTOR index entry adds. Each record is one
// request the procedure actually made: Rows is the catalog population that
// request returned, never the rows the statement builds from it and never a
// planner's estimate, and Hits is the one acquisition, as the composite
// database's catalog listing reports its own.
const (
	// profileKindSchemaIndexCatalog is one acquisition of this database's
	// index catalog: Rows is the index entries it returned and Hits the one
	// acquisition.
	profileKindSchemaIndexCatalog = "SchemaIndexCatalog"
	// profileKindSchemaIndexStatsCatalog is one acquisition of the statistics
	// the schema owner derives for its indexes: Rows is the statistics entries
	// it returned, not the entries those statistics count.
	profileKindSchemaIndexStatsCatalog = "SchemaIndexStatsCatalog"
	// profileKindSchemaConstraintCatalog is one acquisition of the schema's
	// constraints: Rows is the constraint entries it returned.
	profileKindSchemaConstraintCatalog = queryprofile.KindSchemaConstraintCatalog
	// profileKindSchemaPropertyTypeConstraintCatalog is one acquisition of the
	// schema's property type constraints: the schema owner keeps them apart
	// from its other constraints, so the request is its own record.
	profileKindSchemaPropertyTypeConstraintCatalog = "SchemaPropertyTypeConstraintCatalog"
)

// readSchemaIndexCatalog records one acquisition before callers apply their
// distinct index filters. Empty catalogs still represent one actual request.
func readSchemaIndexCatalog(ctx context.Context, schema *storage.SchemaManager) []interface{} {
	indexes := schema.GetIndexes()
	queryprofile.Access(ctx, profileKindSchemaIndexCatalog, "").Add(int64(len(indexes)), 1)
	return indexes
}

// These acquisitions share one observation owner before CALL and SHOW apply
// their distinct projection/filter contracts. Returned catalog entries are not
// graph entities, and even an empty catalog requires one metadata request.
func readSchemaConstraintCatalog(ctx context.Context, schema *storage.SchemaManager) []storage.Constraint {
	entries := schema.GetAllConstraints()
	queryprofile.Access(ctx, profileKindSchemaConstraintCatalog, "").Add(int64(len(entries)), 1)
	return entries
}
func readSchemaPropertyTypeConstraintCatalog(ctx context.Context, schema *storage.SchemaManager) []storage.PropertyTypeConstraint {
	entries := schema.GetAllPropertyTypeConstraints()
	queryprofile.Access(ctx, profileKindSchemaPropertyTypeConstraintCatalog, "").Add(int64(len(entries)), 1)
	return entries
}
func readSchemaTokenOrder(ctx context.Context, schema *storage.SchemaManager, names []string, relationships bool) []string {
	ordered := schema.OrderTokens(names, relationships)
	detail := "node labels"
	if relationships {
		detail = "relationship types"
	}
	queryprofile.Access(ctx, "SchemaTokenOrder", detail).Add(int64(len(ordered)), 1)
	return ordered
}

func (e *StorageExecutor) callDbIndexes(ctx context.Context) (*ExecuteResult, error) {
	// Get indexes from schema manager
	schema := e.storage.GetSchema()
	indexes := readSchemaIndexCatalog(ctx, schema)

	rows := make([][]interface{}, 0, len(indexes))
	for _, idx := range indexes {
		idxMap := idx.(map[string]interface{})
		name := idxMap["name"]
		idxType := idxMap["type"]

		// Get labels/properties based on index type
		var labels interface{}
		var properties interface{}

		if l, ok := idxMap["label"]; ok {
			labels = []string{l.(string)}
		} else if ls, ok := idxMap["labels"]; ok {
			labels = ls
		}

		if p, ok := idxMap["property"]; ok {
			properties = []string{p.(string)}
		} else if ps, ok := idxMap["properties"]; ok {
			properties = ps
		}

		state := "ONLINE"
		if vectorName, ok := name.(string); ok && idxType == "VECTOR" {
			state, _, _ = e.vectorIndexShowState(ctx, vectorName)
		}
		rows = append(rows, []interface{}{name, idxType, labels, properties, state})
	}

	return &ExecuteResult{
		Columns: columnNames(dbIndexesColumns),
		Rows:    rows,
	}, nil
}

// callDbIndexStats returns statistics for all indexes.
// Syntax: CALL db.index.stats() YIELD name, type, totalEntries, uniqueValues, selectivity
func (e *StorageExecutor) callDbIndexStats(ctx context.Context) (*ExecuteResult, error) {
	schema := e.storage.GetSchema()
	stats := schema.GetIndexStats()
	// The statistics entries the schema owner returned: what this procedure
	// read, not the entry counts those statistics describe.
	queryprofile.Access(ctx, profileKindSchemaIndexStatsCatalog, "").Add(int64(len(stats)), 1)

	rows := make([][]interface{}, 0, len(stats))
	for _, s := range stats {
		rows = append(rows, []interface{}{
			s.Name,
			s.Type,
			s.Label,
			s.Property,
			s.TotalEntries,
			s.UniqueValues,
			s.Selectivity,
		})
	}

	return &ExecuteResult{
		Columns: columnNames(dbIndexStatsColumns),
		Rows:    rows,
	}, nil
}

// callDbConstraints returns all constraints in the database.
// Syntax: CALL db.constraints() YIELD name, type, labelsOrTypes, properties
// Returns constraints in Neo4j-compatible format.
func (e *StorageExecutor) callDbConstraints(ctx context.Context) (*ExecuteResult, error) {
	schema := e.storage.GetSchema()
	// A missing schema answers without acquiring a catalog, so this request is
	// not reported.
	if schema == nil {
		return &ExecuteResult{
			Columns: columnNames(dbConstraintsColumns),
			Rows:    [][]interface{}{},
		}, nil
	}

	// Get all constraints from schema
	allConstraints := readSchemaConstraintCatalog(ctx, schema)

	rows := make([][]interface{}, 0, len(allConstraints))
	for _, constraint := range allConstraints {
		// Format labelsOrTypes as []string (single label for node constraints)
		labelsOrTypes := []string{constraint.Label}

		// Format properties as []string
		properties := constraint.Properties

		// Convert constraint type to string
		constraintType := string(constraint.Type)

		rows = append(rows, []interface{}{
			constraint.Name,
			constraintType,
			labelsOrTypes,
			properties,
			nil,
		})
	}

	propertyTypeConstraints := readSchemaPropertyTypeConstraintCatalog(ctx, schema)
	for _, constraint := range propertyTypeConstraints {
		rows = append(rows, []interface{}{
			constraint.Name,
			string(storage.ConstraintPropertyType),
			[]string{constraint.Label},
			[]string{constraint.Property},
			string(constraint.ExpectedType),
		})
	}

	return &ExecuteResult{
		Columns: columnNames(dbConstraintsColumns),
		Rows:    rows,
	}, nil
}

func (e *StorageExecutor) callDbmsComponents() (*ExecuteResult, error) {
	// Wired to buildinfo so the reported version reflects the actual
	// running binary. The previous hard-coded "1.0.0" caused
	// CALL dbms.components() to under-report version on every release
	// past 1.0.0 (bug reported May 2026 alongside the mcp-neo4j-memory
	// regressions).
	return &ExecuteResult{
		Columns: columnNames(dbmsComponentsColumns),
		Rows: [][]interface{}{
			{"NornicDB", []string{buildinfo.Version()}, "community"},
		},
	}, nil
}

// NornicDB-specific procedures

func (e *StorageExecutor) callNornicDbVersion() (*ExecuteResult, error) {
	build := buildinfo.ShortCommit()
	if build == "" {
		build = "dev"
	}
	return &ExecuteResult{
		Columns: columnNames(nornicdbVersionColumns),
		Rows: [][]interface{}{
			{buildinfo.Version(), build, "community"},
		},
	}, nil
}

// profileKindNodeCountRequest names the node count request database info and
// statistics make: one logical request and the one count it returned, not the graph
// cardinality and not a physical count-store read.
const profileKindNodeCountRequest = "NodeCountRequest"

// profileKindRelationshipCountRequest names the one relationship count request
// nornicdb.stats makes, in the same request unit as the node count.
const profileKindRelationshipCountRequest = "RelationshipCountRequest"

// readGraphCounts owns the two scalar count requests shared by statistics
// and database identity. Counts are one API response each, not entity scans.
func (e *StorageExecutor) readGraphCounts(ctx context.Context) (int64, int64, error) {
	nodeCount, err := e.storage.NodeCount(ctx)
	if err != nil {
		return 0, 0, err
	}
	queryprofile.Access(ctx, profileKindNodeCountRequest, "").Add(1, 1)
	edgeCount, err := e.storage.EdgeCount(ctx)
	if err != nil {
		return 0, 0, err
	}
	queryprofile.Access(ctx, profileKindRelationshipCountRequest, "").Add(1, 1)
	return nodeCount, edgeCount, nil
}

func (e *StorageExecutor) callNornicDbStats(ctx context.Context) (*ExecuteResult, error) {
	nodeCount, edgeCount, err := e.readGraphCounts(ctx)
	if err != nil {
		return nil, err
	}

	// Both token counts are the population reads db.labels and
	// db.relationshipTypes make: a population that cannot be read fails the
	// call instead of reporting zero tokens for it.
	labelSet := make(map[string]bool)
	if err := e.readGraphTokenKeys(ctx, graphTokenLabels, labelSet); err != nil {
		return nil, err
	}
	typeSet := make(map[string]bool)
	if err := e.readGraphTokenKeys(ctx, graphTokenRelationshipTypes, typeSet); err != nil {
		return nil, err
	}

	return &ExecuteResult{
		Columns: columnNames(nornicdbStatsColumns),
		Rows: [][]interface{}{
			{nodeCount, edgeCount, len(labelSet), len(typeSet)},
		},
	}, nil
}

func (e *StorageExecutor) callNornicDbDecayInfo() (*ExecuteResult, error) {
	enabled := false
	if be := unwrapBadgerEngine(e.storage); be != nil {
		enabled = be.IsDecayEnabled()
	}

	return &ExecuteResult{
		Columns: columnNames(kpDecayInfoColumns),
		Rows: [][]interface{}{
			{enabled, "knowledge-layer scoring (decay profile bundles + bindings)", "CREATE DECAY PROFILE ... OPTIONS / CREATE DECAY PROFILE ... FOR ... APPLY DDL"},
		},
	}, nil
}

func (e *StorageExecutor) callNornicDbKnowledgePolicyInfo(ctx context.Context) (*ExecuteResult, error) {
	enabled := false
	if be := unwrapBadgerEngine(e.storage); be != nil {
		enabled = be.IsDecayEnabled()
	}

	var decayProfiles, decayBindings int
	var promotionProfiles, promotionPolicies int
	_, schema, err := e.knowledgePolicyContext(ctx, "")
	if err != nil {
		return nil, err
	}
	if schema != nil {
		bundles, bindings := readKnowledgePolicyDecayProfiles(ctx, schema)
		decayProfiles = len(bundles)
		decayBindings = len(bindings)
		promotionProfiles = len(readKnowledgePolicyPromotionProfiles(ctx, schema))
		promotionPolicies = len(readKnowledgePolicyPromotionPolicies(ctx, schema))
	}

	return &ExecuteResult{
		Columns: columnNames(kpInfoColumns),
		Rows: [][]interface{}{
			{
				enabled,
				"knowledge-layer scoring and promotion policy system",
				decayProfiles,
				decayBindings,
				promotionProfiles,
				promotionPolicies,
				"CREATE DECAY PROFILE ... OPTIONS / CREATE DECAY PROFILE ... FOR ... APPLY / CREATE PROMOTION PROFILE ... OPTIONS / CREATE PROMOTION POLICY ... APPLY DDL",
			},
		},
	}, nil
}

// Neo4j schema procedures

func (e *StorageExecutor) callDbSchemaVisualization() (*ExecuteResult, error) {
	return e.callDbSchemaVisualizationWithContext(context.Background())
}

func (e *StorageExecutor) callDbSchemaNodeProperties(ctx context.Context) (*ExecuteResult, error) {
	nodes, err := e.storage.AllNodes(ctx)
	if err != nil {
		return nil, err
	}
	queryprofile.EntityPopulation(ctx, profileKindAllNodesScan, "", nodes)

	// Collect properties per label
	labelProps := make(map[string]map[string]bool)
	for _, node := range nodes {
		for _, label := range node.Labels {
			if _, ok := labelProps[label]; !ok {
				labelProps[label] = make(map[string]bool)
			}
			for prop := range node.Properties {
				labelProps[label][prop] = true
			}
		}
	}

	result := &ExecuteResult{
		Columns: columnNames(dbSchemaNodePropertiesColumns),
		Rows:    [][]interface{}{},
	}

	for label, props := range labelProps {
		for prop := range props {
			result.Rows = append(result.Rows, []interface{}{label, prop, "ANY"})
		}
	}

	return result, nil
}

func (e *StorageExecutor) callDbSchemaRelProperties(ctx context.Context) (*ExecuteResult, error) {
	edges, err := e.storage.AllEdges(ctx)
	if err != nil {
		return nil, err
	}
	queryprofile.EntityPopulation(ctx, profileKindAllRelationshipsScan, "", edges)

	// Collect properties per relationship type
	typeProps := make(map[string]map[string]bool)
	for _, edge := range edges {
		if _, ok := typeProps[edge.Type]; !ok {
			typeProps[edge.Type] = make(map[string]bool)
		}
		for prop := range edge.Properties {
			typeProps[edge.Type][prop] = true
		}
	}

	result := &ExecuteResult{
		Columns: columnNames(dbSchemaRelPropertiesColumns),
		Rows:    [][]interface{}{},
	}

	for relType, props := range typeProps {
		for prop := range props {
			result.Rows = append(result.Rows, []interface{}{relType, prop, "ANY"})
		}
	}

	return result, nil
}

// callDbPropertyKeys lists every property key the graph holds. Both
// populations are the shared graph token read, so a population that fails
// fails the call instead of leaving the keys of the half of the graph the
// other population returned.
func (e *StorageExecutor) callDbPropertyKeys(ctx context.Context) (*ExecuteResult, error) {
	propSet := make(map[string]bool)
	if err := e.readGraphTokenKeys(ctx, graphTokenPropertyKeys, propSet); err != nil {
		return nil, err
	}

	result := &ExecuteResult{
		Columns: columnNames(dbPropertyKeysColumns),
		Rows:    make([][]interface{}, 0, len(propSet)),
	}
	for _, prop := range collection.SortedKeys(propSet) {
		result.Rows = append(result.Rows, []interface{}{prop})
	}

	return result, nil
}

func (e *StorageExecutor) callDbmsProcedures() (*ExecuteResult, error) {
	ensureBuiltInProceduresRegistered()
	registered := ListRegisteredProcedures()
	procedures := make([][]interface{}, 0, len(registered))
	for _, p := range registered {
		procedures = append(procedures, []interface{}{p.Name, p.Description, string(p.Mode), p.Signature})
	}

	return &ExecuteResult{
		Columns: columnNames(dbmsProceduresColumns),
		Rows:    procedures,
	}, nil
}

func (e *StorageExecutor) callDbmsFunctions() (*ExecuteResult, error) {
	functions := [][]interface{}{
		{"count", "Counts items", "Aggregating"},
		{"sum", "Sums numeric values", "Aggregating"},
		{"avg", "Averages numeric values", "Aggregating"},
		{"min", "Returns minimum value", "Aggregating"},
		{"max", "Returns maximum value", "Aggregating"},
		{"collect", "Collects values into a list", "Aggregating"},
		{"id", "Returns internal ID", "Scalar"},
		{"labels", "Returns labels of a node", "Scalar"},
		{"type", "Returns type of relationship", "Scalar"},
		{"properties", "Returns properties map", "Scalar"},
		{"keys", "Returns property keys", "Scalar"},
		{"coalesce", "Returns first non-null value", "Scalar"},
		{"toString", "Converts to string", "Scalar"},
		{"toInteger", "Converts to integer", "Scalar"},
		{"toFloat", "Converts to float", "Scalar"},
		{"toBoolean", "Converts to boolean", "Scalar"},
		{"size", "Returns size of list/string", "Scalar"},
		{"length", "Returns path length", "Scalar"},
		{"head", "Returns first list element", "List"},
		{"tail", "Returns list without first element", "List"},
		{"last", "Returns last list element", "List"},
		{"range", "Creates a range list", "List"},
	}

	return &ExecuteResult{
		Columns: columnNames(dbmsFunctionsColumns),
		Rows:    functions,
	}, nil
}
