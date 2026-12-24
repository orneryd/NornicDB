package cypher

import (
	"context"
	"math"
	"strings"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineLookupPage is a page over a chain of per-row node lookups: a
// driving single-node MATCH, one or more correlated single-node MATCHes whose
// rows stay grouped by their input row and in input order, and the RETURN or
// WITH that owns the page's SKIP / LIMIT window with an optional ORDER BY on
// the driving node's indexed property.
//
// The page is demand driven. Its window stops the chain once it holds
// skip+limit rows, and the driving MATCH advances to its next node only when
// the chain asks for one, so a missing lookup row, a filtered row or a
// fan-out costs exactly the input rows it takes to fill the page. Nothing
// moves the LIMIT in front of a lookup without refilling.
type pipelineLookupPage struct {
	// window is the clause index of the RETURN or WITH that owns the page.
	window int
	skip   int
	limit  int
	// orderProperty is the driving node's property the page is ordered by
	// ("" for an unordered page); windowOrderIndex locates that ORDER BY in
	// the window clause's text (-1 when absent).
	orderProperty    string
	windowOrderIndex int
	// driveVariable names the node the driving MATCH binds.
	driveVariable string
	// stream is the driving MATCH's admitted ordered index stream, set when
	// the driving source is built. While nil an ordered page's rows keep the
	// scan's own order and the window sorts them itself.
	stream *orderedNodeStream
}

// streaming reports whether the page's rows reach its window in the page's
// order, so the window may stop the source without collecting or sorting.
func (p *pipelineLookupPage) streaming() bool {
	return p != nil && (p.orderProperty == "" || p.stream != nil)
}

// pipelinePageOnlyParameters reports whether a statement's seed row binds
// nothing but parameters: an imported or model binding would be read outside
// the clauses the page analysis sees.
func pipelinePageOnlyParameters(row pipelineRow) bool {
	for name := range row {
		if !strings.HasPrefix(name, "$") {
			return false
		}
	}
	return true
}

// pipelineLookupPageFor admits the lookup page a clause list describes from
// its first clause. ok is false whenever any clause could change the rows'
// count, order or evaluation in a way the page cannot account for.
func (e *StorageExecutor) pipelineLookupPageFor(ctx context.Context, clauses []pipelineClause) (*pipelineLookupPage, bool) {
	if e.fineGrainedGraph != nil || len(clauses) < 3 || clauses[0].kind != pipelineClauseMatch {
		return nil, false
	}
	drive := e.pipelineNodeMatchSourcePlanFor(ctx, clauses[0].text)
	if !drive.supported || drive.hasRepeatedVariables || len(drive.templates) != 1 {
		return nil, false
	}
	driver := drive.templates[0]
	if !driver.usable || driver.labelErr != nil || len(driver.labels) == 0 || len(driver.properties) != 0 {
		return nil, false
	}
	bound := map[string]struct{}{driver.variable: {}}
	windowIndex := -1
	for index := 1; index < len(clauses); index++ {
		clause := clauses[index]
		if clause.kind != pipelineClauseMatch {
			windowIndex = index
			break
		}
		lookup := e.pipelineNodeMatchSourcePlanFor(ctx, clause.text)
		if !lookup.supported || lookup.hasRepeatedVariables || len(lookup.templates) != 1 {
			return nil, false
		}
		template := lookup.templates[0]
		if !template.usable || template.labelErr != nil || template.variable == "" {
			return nil, false
		}
		if _, repeated := bound[template.variable]; repeated {
			return nil, false
		}
		for _, property := range template.properties {
			if !pipelineLookupPageBinding(property.expr, bound) {
				return nil, false
			}
		}
		bound[template.variable] = struct{}{}
	}
	if windowIndex < 0 || windowIndex >= len(clauses) {
		return nil, false
	}
	window := clauses[windowIndex]
	if window.kind != pipelineClauseReturn && window.kind != pipelineClauseWith {
		return nil, false
	}
	if window.kind == pipelineClauseReturn && windowIndex != len(clauses)-1 {
		return nil, false
	}
	if topLevelKeywordIndex(ctx, window.text, "WHERE") >= 0 || pipelineClauseAggregates(ctx, window) {
		return nil, false
	}
	if window.kind == pipelineClauseWith && startsWithDistinct(pipelineClauseBody(window.text, "WITH")) ||
		window.kind == pipelineClauseReturn && startsWithDistinct(pipelineClauseBody(window.text, "RETURN")) {
		return nil, false
	}
	items := projectionItemsFromSyntax(window.syntax)
	if len(items) == 0 {
		return nil, false
	}
	for _, item := range items {
		if item.star || pipelineExpressionContainsAggregate(item.expression) || !pipelineLookupPageDirectBinding(item.expression, bound) {
			return nil, false
		}
		// A WITH hands its bindings to the clauses after the window under the
		// names it projects: a rename would give them a row this order no
		// longer names.
		if window.kind == pipelineClauseWith && (item.alias != item.expression || !cyphertext.IsIdentifier(item.expression)) {
			return nil, false
		}
	}
	if !containsFold(window.text, "LIMIT") || !stablePagination(ctx, window.text) {
		return nil, false
	}
	limit, hasLimit := e.parseIntModifier(ctx, window.text, "LIMIT")
	if !hasLimit || limit < 0 {
		return nil, false
	}
	skip := 0
	if topLevelKeywordIndex(ctx, window.text, "SKIP") >= 0 {
		var ok bool
		skip, ok = e.parseIntModifier(ctx, window.text, "SKIP")
		if !ok || skip < 0 || skip > math.MaxInt-limit {
			return nil, false
		}
	}
	orderIndex := topLevelKeywordIndex(ctx, window.text, "ORDER BY")
	orderProperty := ""
	if orderIndex >= 0 {
		orderExpr := strings.TrimSpace(clauseTextUntil(ctx, window.text, orderIndex+len("ORDER BY"), "SKIP", "LIMIT"))
		if window.kind == pipelineClauseReturn {
			body := strings.TrimSpace(window.text[len("RETURN"):])
			body, _ = cutDistinct(body)
			orderExpr = directNodeOrderForReturnAlias(ctx, orderExpr, e.parseReturnItems(ctx, body))
		}
		terms := parseOrderByClause(ctx, orderExpr)
		if len(terms) != 1 || terms[0].descending {
			return nil, false
		}
		base, property, direct := splitPostfixPropertyAccess(terms[0].column)
		if !direct || base != driver.variable || !cyphertext.IsIdentifier(base) {
			return nil, false
		}
		orderProperty = property
	}
	return &pipelineLookupPage{
		window:           windowIndex,
		skip:             skip,
		limit:            limit,
		orderProperty:    orderProperty,
		windowOrderIndex: orderIndex,
		driveVariable:    driver.variable,
	}, true
}

// pipelineLookupPageDirectBinding keeps the streaming RETURN on the direct
// binding forms it can project without bypassing expression validation. Other
// expressions retain the existing RETURN path and its per-row checks.
func pipelineLookupPageDirectBinding(expression string, bound map[string]struct{}) bool {
	expression = strings.TrimSpace(expression)
	if cyphertext.IsIdentifier(expression) {
		_, ok := bound[expression]
		return ok
	}
	base, _, direct := splitPostfixPropertyAccess(expression)
	if !direct || !cyphertext.IsIdentifier(base) {
		return false
	}
	_, ok := bound[base]
	return ok
}

// pipelineLookupPageBinding reports whether expression is a bound variable, a
// property of one, or a statement constant (no variable reference). These are
// the binding forms the page can evaluate for the rows it reads without a row
// it never reached changing the statement's result.
func pipelineLookupPageBinding(expression string, bound map[string]struct{}) bool {
	expression = strings.TrimSpace(expression)
	if expression == "" {
		return false
	}
	if cyphertext.IsIdentifier(expression) {
		_, ok := bound[expression]
		return ok
	}
	if base, _, direct := splitPostfixPropertyAccess(expression); direct {
		if !cyphertext.IsIdentifier(base) {
			return false
		}
		_, ok := bound[base]
		return ok
	}
	referenced := false
	forEachSemanticExpressionReference(expression, func(_, _ string, _ bool, _ int) bool {
		referenced = true
		return true
	})
	return !referenced
}

// pipelineLookupPageNodeSource streams the driving MATCH of a lookup page:
// its candidates are visited as the page consumes rows, and an ordered page
// first admits the driving pattern's ordered index stream so its nodes arrive
// in the page's order. When no ordered stream is admitted the nodes keep the
// scan's order and the window sorts them itself.
func (e *StorageExecutor) pipelineLookupPageNodeSource(ctx context.Context, inputSource pipelineRowSource, template *pipelineNodeMatchTemplate, hint pipelineMatchPhysicalHint) pipelineRowSource {
	page := hint.lookupPage
	var stream *orderedNodeStream
	if page.orderProperty != "" {
		pattern := nodePatternInfo{variable: template.variable, labels: template.labels, labelErr: template.labelErr}
		if admitted, ok := e.planOrderedNodeStream(ctx, pattern, page.driveVariable+"."+page.orderProperty); ok {
			stream = admitted
			page.stream = admitted
		}
	}
	trackSources := pipelineMutationSourcesEnabled(ctx)
	return func(yield func(pipelineRow) bool) bool {
		valid := true
		current := make(pipelineRow)
		completed := inputSource(func(input pipelineRow) bool {
			clear(current)
			for name, value := range input {
				current[name] = value
			}
			resolved, ok, evalErr := template.node(ctx, e, input)
			if evalErr != nil {
				recordExpressionFailure(ctx, evalErr)
				valid = false
				return false
			}
			if !ok {
				pipelineItemUnevaluable(ctx, template.pattern)
				valid = false
				return false
			}
			accepted := true
			visit := func(node *storage.Node) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if !e.pipelineNodeMatchesPattern(ctx, node, resolved) {
					return nil
				}
				current[resolved.variable] = node
				if trackSources {
					pipelineRestoreProbeSources(current, pipelineRowSourcesOf(input))
				}
				accepted = yield(current)
				delete(current, resolved.variable)
				if !accepted {
					return storage.ErrIterationStopped
				}
				return nil
			}
			var err error
			if stream != nil {
				err = e.visitOrderedNodeStream(ctx, stream, visit)
			} else {
				err = e.visitPipelineInitialNodeCandidates(ctx, resolved, hint, visit)
			}
			if err != nil {
				recordExpressionFailure(ctx, err)
				valid = false
				return false
			}
			return accepted
		})
		return completed && valid
	}
}

// pipelineApplyReturnPageSource applies a RETURN over a lookup page whose
// rows arrive in the page's order: the projection streams each row and the
// page's SKIP / LIMIT stops the source once the window is full.
func (e *StorageExecutor) pipelineApplyReturnPageSource(ctx context.Context, plan *returnProjectionPlan, source pipelineRowSource, page *pipelineLookupPage) (*ExecuteResult, bool) {
	result := &ExecuteResult{Columns: append([]string(nil), plan.columns...), Rows: make([][]interface{}, 0)}
	if page.limit == 0 {
		return result, true
	}
	projs := plan.projections
	projected := make(pipelineRow, len(projs))
	consumed, kept, valid, stopped := 0, 0, true, false
	completed := source(func(row pipelineRow) bool {
		if err := ctx.Err(); err != nil {
			recordExpressionFailure(ctx, err)
			valid = false
			return false
		}
		clear(projected)
		for _, p := range projs {
			saved, bound := rowExpressionOriginBinding{}, false
			if profileRuntimeFromContext(ctx) != nil {
				saved, bound = bindRowExpressionOrigin(row, p.expressionStart)
			}
			value, ok := e.evaluateRowExpressionWithContext(ctx, p.expr, row)
			if bound {
				restoreRowExpressionOrigin(row, saved)
			}
			if !ok {
				pipelineItemUnevaluable(ctx, p.expr)
				valid = false
				return false
			}
			projected[p.alias] = value
		}
		if consumed < page.skip {
			consumed++
			return true
		}
		outRow := make([]interface{}, len(result.Columns))
		for index, column := range result.Columns {
			outRow[index] = projected[column]
		}
		result.Rows = append(result.Rows, outRow)
		consumed++
		kept++
		if kept < page.limit {
			return true
		}
		stopped = true
		return false
	})
	if !valid {
		return nil, false
	}
	if !completed && !stopped {
		return nil, false
	}
	return result, true
}

// pipelineLookupPageWithSource projects a lookup page's WITH window over the
// rows its source produced in the page's order. The clause's ORDER BY is
// already the order the rows arrive in, so the clause is compiled without it
// and its SKIP / LIMIT stop the source once the window is full.
func (e *StorageExecutor) pipelineLookupPageWithSource(ctx context.Context, input pipelineRowSource, clause pipelineClause, page *pipelineLookupPage) (pipelineRowSource, bool) {
	if page.windowOrderIndex < 0 || page.windowOrderIndex > len(clause.text) {
		return nil, false
	}
	orderStart := page.windowOrderIndex + len("ORDER BY")
	if orderStart > len(clause.text) {
		return nil, false
	}
	orderEnd := orderStart + len(clauseTextUntil(ctx, clause.text, orderStart, "SKIP", "LIMIT"))
	admission := clause
	admission.text = strings.TrimSpace(strings.TrimSpace(clause.text[:page.windowOrderIndex]) + " " + strings.TrimSpace(clause.text[orderEnd:]))
	return e.pipelineWithWindowSource(ctx, input, nil, admission)
}
