package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// pipelineApplyInitialTraversalMatch adapts the shared streaming traversal
// operators to pipeline rows. It returns graph entities as bindings so every
// later WITH, mutation, and RETURN clause continues through the same executor.
func (e *StorageExecutor) pipelineApplyInitialTraversalMatch(ctx context.Context, rows []pipelineRow, clause *matchClauseShape, hint pipelineMatchPhysicalHint) ([]pipelineRow, bool, error) {
	if hint.distinctPrimary {
		// A relationship can expand one seed into several rows before RETURN
		// DISTINCT removes them. Capping those rows at the final LIMIT can
		// exclude a later seed with a different projected value.
		hint.limit = -1
		hint.earlyLimit = -1
		hint.orderExpr = ""
		hint.distinctPrimary = false
	}
	if source, supported, err := e.pipelineTraversalSource(ctx, pipelineRowsSource(rows), clause, hint); supported || err != nil {
		if err != nil {
			return nil, true, err
		}
		out, _ := materializePipelineSource(ctx, source)
		return out, true, getExpressionFailure(ctx)
	}
	return e.pipelineApplySeededTraversalMatch(ctx, rows, clause, hint)
}

// pipelineApplySeededTraversalMatch retains the existing selective access
// owners when a streaming input reveals a bound endpoint at execution time.
func (e *StorageExecutor) pipelineApplySeededTraversalMatch(ctx context.Context, rows []pipelineRow, clause *matchClauseShape, hint pipelineMatchPhysicalHint) ([]pipelineRow, bool, error) {
	if len(rows) == 0 {
		return rows, true, nil
	}
	pattern, whereClause := clause.pattern, clause.condition
	if !clause.relationship {
		return nil, false, nil
	}
	// A mixed comma-separated MATCH is a product of independent pattern
	// components. The single traversal operator cannot consume only one
	// component without losing rows; leave the complete product to the shared
	// multi-pattern operator.
	if len(clause.parts) != 1 {
		return nil, false, nil
	}

	variables := make([]string, 0)
	for _, variable := range extractNodeVariables(matchPatternStructure(ctx, pattern)) {
		variables = appendUniquePipelineBinding(variables, variable)
	}
	for _, variable := range extractRelationshipVariables(matchPatternStructure(ctx, pattern)) {
		variables = appendUniquePipelineBinding(variables, variable)
	}
	pathVariable := extractPathAssignmentVariable(pattern)
	if pathVariable != "" {
		variables = appendUniquePipelineBinding(variables, pathVariable)
	}
	const anonymousBinding = "__nornic_pipeline_traversal"
	returnItems := make([]returnItem, 0, len(variables)+1)
	for _, variable := range variables {
		returnItems = append(returnItems, returnItem{expr: variable, alias: variable})
	}
	if len(returnItems) == 0 {
		returnItems = append(returnItems, returnItem{expr: "1", alias: anonymousBinding})
	}

	// Streaming callers supply their invocation's memo. A materialized
	// single-row read has no repeated estimates to remove.
	if hint.statistics == nil && len(rows) > 1 {
		hint.statistics = &traversalSeedStatistics{}
	}
	store := e.getStorage(ctx)
	out := make([]pipelineRow, 0, len(rows))
	// The WHERE text is invocation-owned. Only the set of outer variable
	// names affects which conjuncts stay with the joined row. Retain no
	// input values and recompute that split if the row shape changes.
	var terms, bindingNames []string
	var physicalWhere, residualWhere string
	var rowWhere *preparedRowPredicate
	if whereClause != "" {
		terms = splitTopLevelAndConjuncts(ctx, whereClause)
	}
	for _, row := range rows {
		rowCtx, materializedPattern, prepareErr := e.bindPatternProperties(withValueBindings(ctx, row), pattern, row)
		if prepareErr != nil {
			return nil, true, prepareErr
		}
		// A required MATCH cannot rebind a pattern variable that this row
		// already bound to null. Reject it before ordered or seeded traversal.
		if pipelineNullPatternBinding(row, variables) {
			continue
		}
		if len(terms) != 0 && (bindingNames == nil || len(row) != len(bindingNames) || !pipelineGuardBindingsHeld(row, bindingNames)) {
			physicalWhere, residualWhere = pipelineTraversalPredicates(ctx, terms, row, variables)
			rowWhere = nil
			if residualWhere != "" {
				rowWhere = prepareRowPredicate(residualWhere)
			}
			if len(rows) > 1 {
				bindingNames = make([]string, 0, len(row))
				for name := range row {
					bindingNames = append(bindingNames, name)
				}
			}
		}
		rowHint := hint
		if physicalWhere != whereClause || pipelinePatternJoinsOuterBinding(row, variables) {
			// This row cannot use the pushed-down work, but it still reads the
			// invocation's statistics.
			rowHint = pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1, statistics: hint.statistics}
		}
		var result *ExecuteResult
		var handled bool
		var err error
		if rowHint.limit > 0 && rowHint.orderExpr != "" {
			result, handled, err = e.tryExecuteTraversalSeedOrderLimit(rowCtx, materializedPattern, physicalWhere, returnItems, pathVariable, rowHint.orderExpr, rowHint.limit, traversalStartSeed)
			if err == nil && !handled {
				result, handled, err = e.tryExecuteTraversalSeedOrderLimit(rowCtx, materializedPattern, physicalWhere, returnItems, pathVariable, rowHint.orderExpr, rowHint.limit, traversalEndSeed)
			}
		}
		if err != nil {
			return nil, true, err
		}
		if !handled {
			rowTerms := terms
			if residualWhere == "" {
				rowTerms = nil
			}
			startSeedNodes, endSeedNodes, seedRejected, seedErr := e.pipelineTraversalSeedNodes(rowCtx, materializedPattern, row, rowTerms, variables)
			if seedErr != nil {
				return nil, true, seedErr
			}
			if seedRejected {
				// A bound endpoint that fails its pattern, or an indexed
				// equality with no candidates, makes this row match nothing.
				continue
			}
			if len(rows) == 1 && whereClause == "" && len(startSeedNodes) == 1 && len(endSeedNodes) == 1 && hint.earlyLimit >= 0 && e.boundTraversalLimitSafe(rowCtx, materializedPattern, row, variables) {
				rowHint.earlyLimit = hint.earlyLimit
				rowHint.readTail = hint.readTail
			}
			var pinnedRelationship *storage.Edge
			{
				// A relationship pinned by id / elementId is the one this row
				// may walk, from its own endpoints. The predicate the traversal
				// keeps supplies the value; when the whole WHERE stays with the
				// outer row, the row bindings resolve it here instead, and the
				// row filter still evaluates it.
				rowHint.relationshipSeedWhere = whereClause
				if edge, none, pinned := e.relationshipIDSeedEdge(rowCtx, materializedPattern, whereClause, terms...); pinned {
					if none {
						continue
					}
					pinnedRelationship = edge
				}
			}
			result, err = e.executeMatchWithRelationshipsWithPathSeeded(rowCtx, materializedPattern, physicalWhere, returnItems, startSeedNodes, endSeedNodes, pinnedRelationship, pathVariable, rowHint)
			if err != nil {
				return nil, true, err
			}
		}
		e.normalizeSetMatchRowsToNodes(ctx, result, store)
		e.normalizeSetMatchRowsToEdges(ctx, result, store)
		for _, resultRow := range result.Rows {
			joined := make(pipelineRow, util.SafePreallocSum(len(row), len(result.Columns)))
			for name, value := range row {
				joined[name] = value
			}
			compatible := true
			for index, column := range result.Columns {
				if column == anonymousBinding || index >= len(resultRow) {
					continue
				}
				value := resultRow[index]
				if existing, bound := joined[column]; bound && !pipelineBindingValuesEqual(existing, value) {
					compatible = false
					break
				}
				joined[column] = value
			}
			if compatible && (rowWhere == nil || rowWhere.holds(e, ctx, map[string]interface{}(joined))) {
				out = append(out, joined)
			}
		}
	}
	return out, true, nil
}

// Each WHERE conjunct runs once, at traversal or after the outer-row join.
func pipelineTraversalPredicates(ctx context.Context, terms []string, row pipelineRow, localVariables []string) (string, string) {
	local := make(map[string]struct{}, len(localVariables))
	for _, variable := range localVariables {
		local[variable] = struct{}{}
	}
	pushable := make([]string, 0, len(terms))
	residual := make([]string, 0, len(terms))
	for _, term := range terms {
		term = strings.TrimSpace(term)
		if term == "" {
			continue
		}
		reads := textReferencesFor(ctx, term)
		dependsOnOuterBinding := false
		for name := range row {
			if _, isLocal := local[name]; isLocal || strings.HasPrefix(name, "$") {
				continue
			}
			if reads.has(name) {
				dependsOnOuterBinding = true
				break
			}
		}
		if !dependsOnOuterBinding {
			pushable = append(pushable, term)
		} else {
			residual = append(residual, term)
		}
	}
	return strings.Join(pushable, " AND "), strings.Join(residual, " AND ")
}

func pipelineNullPatternBinding(row pipelineRow, variables []string) bool {
	for _, variable := range variables {
		if value, bound := row[variable]; bound && value == nil {
			return true
		}
	}
	return false
}

func pipelinePatternJoinsOuterBinding(row pipelineRow, variables []string) bool {
	for _, variable := range variables {
		if _, bound := row[variable]; bound {
			return true
		}
	}
	return false
}

// pipelineTraversalSeedNodes uses a node bound by an earlier clause or an
// indexed start-property equality with an earlier row's scalar key. The
// caller can then seed executeMatchWithRelationshipsWithPathSeeded rather
// than expanding the whole pattern and joining the bound value afterward.
// Bound end-node seeds are available for single segments and fixed chains.
//
// The seeded endpoint skips the scan that would otherwise apply the pattern's
// labels and inline properties for that endpoint, so they are checked here:
// every label must be present and every inline property must match. When the
// bound node fails them, or a row-key equality has no indexed candidates,
// rejected is true and the row matches nothing.
func (e *StorageExecutor) pipelineTraversalSeedNodes(ctx context.Context, pattern string, row pipelineRow, terms, localVariables []string) (startSeedNodes, endSeedNodes []*storage.Node, rejected bool, err error) {
	matches := e.parseTraversalPattern(ctx, pattern)
	if matches == nil {
		return nil, nil, false, nil
	}
	if node, ok := pipelineBoundNode(row, matches.StartNode.variable); ok {
		if !e.matchesEndPattern(node, &matches.StartNode) {
			return nil, nil, true, nil
		}
		startSeedNodes = []*storage.Node{node}
	}
	if node, ok := pipelineBoundNode(row, matches.EndNode.variable); ok &&
		(!matches.IsChained || len(startSeedNodes) == 0 && matches.canSeedEnd()) {
		if !e.matchesEndPattern(node, &matches.EndNode) {
			return nil, nil, true, nil
		}
		endSeedNodes = []*storage.Node{node}
	}
	if len(startSeedNodes) == 0 && len(endSeedNodes) == 0 {
		// An equality with an outer row key is left in residual WHERE, because
		// evaluating it before the row join would change Cypher semantics. Its
		// indexed start candidates are nevertheless safe to use as a seed: the
		// original predicate still checks every joined path.
		if nodes, used, seekErr := e.pipelineTraversalOuterIndexSeeds(ctx, matches, row, terms, localVariables); seekErr != nil {
			return nil, nil, false, seekErr
		} else if used {
			return nodes, nil, len(nodes) == 0, nil
		}
	}
	return startSeedNodes, endSeedNodes, false, nil
}

// outerSeekTerm is the condition <variable>.<property> = <key>, in either order,
// whose key is a variable; without a key it is another condition.
type outerSeekTerm struct {
	variable, property, key string
}

func readOuterSeekTerm(term string) outerSeekTerm {
	left, right, equality := singleEqualityOperands(unwrapOuterParens(term))
	if !equality {
		return outerSeekTerm{}
	}
	property, leftOK := parseRowOperand(left, rowOperandSimple)
	key, rightOK := parseRowOperand(right, rowOperandSimple)
	if !leftOK || !rightOK {
		return outerSeekTerm{}
	}
	if property.kind != rowOperandPropertyChain {
		property, key = key, property
	}
	if !property.directProperty || key.kind != rowOperandVariable {
		return outerSeekTerm{}
	}
	return outerSeekTerm{variable: property.variable, property: property.chain, key: key.variable}
}

// pipelineTraversalOuterIndexSeeds uses a mandatory scalar equality from a
// preceding row as an indexed start pattern. The node-candidate planner owns
// index eligibility, FGAC admission and snapshot visibility; an unindexed or
// non-scalar equality keeps the ordinary traversal path.
func (e *StorageExecutor) pipelineTraversalOuterIndexSeeds(ctx context.Context, match *TraversalMatch, row pipelineRow, terms, localVariables []string) ([]*storage.Node, bool, error) {
	if match.StartNode.variable == "" || len(terms) == 0 {
		return nil, false, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if viewport, _ := TemporalViewportFromContext(ctx); viewport.Enabled() {
		// Current property postings cannot prove a historical node absent.
		return nil, false, nil
	}
	for _, term := range terms {
		seek := clauseAnalysisFor(ctx, clauseAnalysisOuterSeek, term, readOuterSeekTerm)
		if seek.key == "" || seek.variable != match.StartNode.variable || containsString(localVariables, seek.key) {
			continue
		}
		value, bound := row[seek.key]
		if !bound {
			continue
		}
		if value == nil {
			// A mandatory equality to null cannot admit a path.
			return nil, true, nil
		}
		if !propertyIndexMissIsAuthoritative(value) {
			continue
		}
		if _, present := match.StartNode.properties[seek.property]; present {
			// The inline pattern already owns this key's access decision.
			continue
		}
		start := match.StartNode
		start.properties = make(map[string]interface{}, len(match.StartNode.properties)+1)
		for property, required := range match.StartNode.properties {
			start.properties[property] = required
		}
		start.properties[seek.property] = value
		nodes, _, used, err := e.collectPipelineIndexedNodeCandidates(ctx, start, "", pipelineMatchPhysicalHint{})
		if err != nil || used {
			return nodes, used, err
		}
	}
	return nil, false, nil
}

func pipelineBoundNode(row pipelineRow, variable string) (*storage.Node, bool) {
	if variable == "" {
		return nil, false
	}
	value, bound := row[variable]
	if !bound {
		return nil, false
	}
	node, ok := value.(*storage.Node)
	if !ok || node == nil {
		return nil, false
	}
	return node, true
}

// boundTraversalLimitSafe admits a cap only when both endpoint identities are
// already checked by the traversal and no other outer binding can reject a path.
func (e *StorageExecutor) boundTraversalLimitSafe(ctx context.Context, pattern string, row pipelineRow, variables []string) bool {
	match := e.parseTraversalPatternStructure(ctx, pattern)
	if match == nil || match.IsChained {
		return false
	}
	for _, name := range variables {
		if _, bound := row[name]; bound && name != match.StartNode.variable && name != match.EndNode.variable {
			return false
		}
	}
	return true
}

// matchHintPlan is what the clauses after a MATCH say about its physical hint,
// apart from the values of SKIP and LIMIT.
type matchHintPlan struct {
	hint pipelineMatchPhysicalHint // without a limit
	// bounded names the clause text whose LIMIT may bound the MATCH, projection
	// whether that clause is a WITH.
	bounded    string
	projection bool
	ordered    bool
	// orderExpr is the order an ordered read may serve, "" when the clause
	// orders by anything else. distinct drops rows after the MATCH.
	orderExpr       string
	distinct        bool
	distinctPrimary bool
}

func (e *StorageExecutor) pipelineMatchHint(ctx context.Context, remaining []pipelineClause) pipelineMatchPhysicalHint {
	plan := clauseTailFor(ctx, remaining).matchHint(ctx, e)
	hint := plan.hint
	if plan.bounded == "" {
		return hint
	}
	limit, hasLimit, skip := 0, false, 0
	if plan.projection {
		limit, hasLimit = e.parseIntModifier(ctx, plan.bounded, "LIMIT")
		skip, _ = e.parseIntModifier(ctx, plan.bounded, "SKIP")
	} else {
		skip, _ = e.parseIntModifier(ctx, plan.bounded, "SKIP")
		limit, hasLimit = e.parseIntModifier(ctx, plan.bounded, "LIMIT")
	}
	if !hasLimit || limit < 0 || plan.projection && limit == 0 || skip < 0 || skip > int(^uint(0)>>1)-limit {
		return hint
	}
	if plan.ordered {
		// No unordered early cap may precede the sort.
		if skip == 0 && plan.orderExpr != "" {
			hint.limit, hint.orderExpr, hint.distinctPrimary = limit, plan.orderExpr, plan.distinctPrimary
		}
		return hint
	}
	if plan.distinct {
		return hint
	}
	hint.limit, hint.earlyLimit = limit, skip+limit
	if plan.projection {
		hint.limit = skip + limit
	}
	return hint
}

// matchWindowIsFixed reports whether the hint that remaining give a MATCH is the same
// for every row: its SKIP and LIMIT are numbers or parameters.
func matchWindowIsFixed(ctx context.Context, e *StorageExecutor, remaining []pipelineClause) bool {
	bounded := clauseTailFor(ctx, remaining).matchHint(ctx, e).bounded
	return bounded == "" || intModifierIsFixed(ctx, bounded, "SKIP") && intModifierIsFixed(ctx, bounded, "LIMIT")
}

func (e *StorageExecutor) readMatchHintPlan(ctx context.Context, remaining []pipelineClause) *matchHintPlan {
	plan := &matchHintPlan{hint: pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1, readTail: pipelineReadOnlyTail(remaining)}}
	if len(remaining) > 0 && remaining[0].kind == pipelineClauseWith {
		clause := remaining[0]
		if topLevelKeywordIndex(ctx, clause.text, "WHERE") >= 0 {
			return plan
		}
		orderIndex := topLevelKeywordIndex(ctx, clause.text, "ORDER BY")
		admission := clause
		if orderIndex >= 0 {
			// Only the hint inspects the projection without its ordered window.
			// The WITH executor must still sort before applying its own LIMIT.
			admission.text = clause.text[:orderIndex]
		}
		// The hint asks whether the clause's own items are locally planable.
		// Its SKIP / LIMIT window is the projection's, read with its values, so
		// the row plan is read without declining on it.
		projection, local := compilePipelineRowWith(ctx, admission, true)
		if !local || !containsFold(clause.text, "LIMIT") || !stablePagination(ctx, clause.text) {
			return plan
		}
		plan.bounded, plan.projection, plan.ordered = clause.text, true, orderIndex >= 0
		// This narrow pushdown preserves the one projected node's order.
		// An alias, expression, multiple projections or SKIP stays on the
		// general WITH path.
		if !plan.ordered || projection.star || len(projection.projections) != 1 {
			return plan
		}
		item := projection.projections[0]
		if item.expression != item.alias {
			return plan
		}
		orderExpr := strings.TrimSpace(clauseTextUntil(ctx, clause.text, orderIndex+len("ORDER BY"), "SKIP", "LIMIT"))
		if _, direct := e.parseNodeOrderSpecs(ctx, orderExpr, item.expression); direct {
			plan.orderExpr = orderExpr
		}
		return plan
	}
	if len(remaining) != 1 || remaining[0].kind != pipelineClauseReturn {
		return plan
	}
	terminalReturn := remaining[0].text
	body := strings.TrimSpace(terminalReturn[len("RETURN"):])
	body, distinct := cutDistinct(body)
	returnItems := e.parseReturnItems(ctx, body)
	if distinct && len(returnItems) != 1 {
		return plan
	}
	for _, item := range returnItems {
		if pipelineExpressionContainsAggregate(item.expr) {
			return plan
		}
	}
	if !containsFold(body, "LIMIT") || !stablePagination(ctx, body) {
		return plan
	}
	// The keyword readers need RETURN in front of the projection item: without
	// it a keyword-named variable before ORDER BY, SKIP or LIMIT is read as a
	// keyword and the modifier after it as its name.
	plan.bounded, plan.distinct = terminalReturn, distinct
	orderIndex := topLevelKeywordIndex(ctx, terminalReturn, "ORDER BY")
	if plan.ordered = orderIndex >= 0; !plan.ordered {
		return plan
	}
	orderExpr := strings.TrimSpace(clauseTextUntil(ctx, terminalReturn, orderIndex+len("ORDER BY"), "SKIP", "LIMIT"))
	orderExpr = directNodeOrderForReturnAlias(ctx, orderExpr, returnItems)
	if distinct {
		// DISTINCT can be moved into the ordered read only when the
		// projected value is exactly its primary indexed property. A
		// second projected value could distinguish rows in one group.
		terms := parseOrderByClause(ctx, orderExpr)
		if len(terms) != 1 || terms[0].column != returnItems[0].expr {
			return plan
		}
		if _, _, direct := splitPostfixPropertyAccess(returnItems[0].expr); !direct {
			return plan
		}
		plan.distinctPrimary = true
	}
	plan.orderExpr = orderExpr
	return plan
}

// directNodeOrderForReturnAlias lets a plain property projection use the same
// ordered storage read as ORDER BY n.property. Computed aliases stay on the
// general projection sorter because their values are not stored in the index.
func directNodeOrderForReturnAlias(ctx context.Context, orderExpr string, items []returnItem) string {
	terms := parseOrderByClause(ctx, orderExpr)
	if len(terms) != 1 {
		return orderExpr
	}
	term := terms[0]
	if _, _, direct := splitPostfixPropertyAccess(term.column); direct {
		return orderExpr
	}
	var matched string
	for _, item := range items {
		if item.alias != term.column {
			continue
		}
		if matched != "" {
			return orderExpr // an ambiguous projection alias has no safe storage order
		}
		if _, _, direct := splitPostfixPropertyAccess(item.expr); !direct {
			return orderExpr
		}
		matched = item.expr
	}
	if matched == "" {
		return orderExpr
	}
	if term.descending {
		return matched + " DESC"
	}
	return matched
}
