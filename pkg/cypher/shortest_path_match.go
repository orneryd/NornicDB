package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// shortestPathMatch is a MATCH or OPTIONAL MATCH clause whose pattern is
// [p =] shortestPath(...) or allShortestPaths(...). It runs as a pipeline
// step like any other MATCH (#863): for each input row the endpoint node
// patterns are matched with the WHERE conjuncts that don't mention the path,
// the selected path search (path_selector_search.go) runs once per
// start/end pair, and the path is bound, so ORDER BY, LIMIT, aggregation and
// later clauses apply to its rows as Neo4j's do.
type shortestPathMatch struct {
	findAll bool
	// others are the clause's other comma-separated patterns, matched first
	// one at a time; othersVariables are the variables they bind.
	others          []string
	othersVariables []string
	// startPattern and endPattern are the endpoint node patterns as written,
	// with a generated variable for an anonymous endpoint.
	startPattern, endPattern   string
	startVariable, endVariable string
	// pathVariable is the path's variable, or a generated one.
	pathVariable string
	traversal    *TraversalMatch
	// endpointWhere selects the endpoints; pathWhere mentions the path or its
	// relationship variable and constrains the search (Neo4j returns the
	// shortest path that satisfies it): it is the plan's predicate.
	endpointWhere, pathWhere string
	// selector is the pattern's path selector (ANY, SHORTEST), nil for
	// shortestPath and allShortestPaths (path_selector_match.go).
	selector *pathSelector
	// postWhere filters a selector's selected paths: the clause's WHERE
	// conjuncts that read the path, its relationships or its inner nodes.
	postWhere string
	// pattern is a selected pattern; plan is the compiled search of a
	// selected pattern or of a shortestPath pattern (path_selector_search.go).
	pattern string
	plan    *selectedPathPlan
}

// parseShortestPathMatch reads the body of a MATCH clause (after MATCH or
// OPTIONAL MATCH). ok is false when no comma-separated part of its pattern is
// a shortestPath or allShortestPaths call.
//
// The clause's rows and runs share one reading: it holds the search as written,
// and an endpoint's properties and a selector's count get their values from the
// row. A reading that failed is not kept: its error may be the context's.
func (e *StorageExecutor) parseShortestPathMatch(ctx context.Context, body string) (*shortestPathMatch, bool, error) {
	if indexASCIIFold(body, "shortestpath") < 0 {
		return nil, false, nil
	}
	kept := clauseAnalysisFor(ctx, clauseAnalysisShortestPath, body, func(string) *atomic.Pointer[shortestPathMatch] {
		return &atomic.Pointer[shortestPathMatch]{}
	})
	if match := kept.Load(); match != nil {
		return match, true, nil
	}
	match, ok, err := e.readShortestPathMatch(ctx, body)
	if err == nil {
		err = ctx.Err() // A cancelled reading may be half of one.
	}
	if err != nil {
		return nil, ok, err
	}
	if ok {
		kept.Store(match)
	}
	return match, ok, nil
}

func (e *StorageExecutor) readShortestPathMatch(ctx context.Context, body string) (*shortestPathMatch, bool, error) {
	pattern := strings.TrimSpace(body)
	where := ""
	if index := topLevelKeywordIndex(ctx, pattern, "WHERE"); index >= 0 {
		where = strings.TrimSpace(pattern[index+len("WHERE"):])
		pattern = strings.TrimSpace(pattern[:index])
	}
	var call, pathVariable string
	var others []string
	for _, part := range splitTopLevelComma(pattern) {
		part = strings.TrimSpace(part)
		variable := extractPathAssignmentVariable(part)
		candidate := part
		if variable != "" {
			candidate = strings.TrimSpace(part[strings.Index(part, "=")+1:])
		}
		if _, _, funcIdx, ok := extractShortestPathCall(candidate); call == "" && ok && funcIdx == 0 &&
			findMatchingParen(candidate, strings.IndexByte(candidate, '(')) == len(candidate)-1 {
			call, pathVariable = candidate, variable
			continue
		}
		others = append(others, part)
	}
	if call == "" {
		return nil, false, nil
	}
	funcName, inner, _, _ := extractShortestPathCall(call)
	if selector, predicate, terms, ok := splitPathSelectorTerm(ctx, where); ok {
		return e.parseSelectedPathMatchContext(ctx, inner, pathVariable, others, selector, predicate, terms)
	}
	startPattern, endPattern, ok := shortestPathEndpointPatterns(inner)
	if !ok {
		return nil, true, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "ShortestPathSingleRelationship",
			localization.CypherMatchingShortestPathSingleRelationship(funcName))
	}
	// Planning reads only endpoint syntax. Their property expressions belong
	// to shortestPathEndpointPairs, after the incoming row is bound.
	startHead, _ := splitNodePatternProperties(startPattern)
	endHead, _ := splitNodePatternProperties(endPattern)
	if name, typed := edgeEndpointName(startPattern); typed {
		startHead = name
	}
	if name, typed := edgeEndpointName(endPattern); typed {
		endHead = name
	}
	relationship := inner[len(startPattern) : len(inner)-len(endPattern)]
	traversal := e.parseTraversalPatternStructure(ctx, "("+startHead+")"+relationship+"("+endHead+")")
	if err := getExpressionFailure(ctx); err != nil {
		return nil, true, err
	}
	if traversal == nil || traversal.IsChained {
		return nil, true, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "ShortestPathSingleRelationship",
			localization.CypherMatchingShortestPathSingleRelationship(funcName))
	}
	if err := shortestPathPatternError(funcName, inner, traversal); err != nil {
		return nil, true, err
	}
	m := &shortestPathMatch{
		others:        others,
		findAll:       strings.EqualFold(funcName, "allShortestPaths"),
		startPattern:  startPattern,
		endPattern:    endPattern,
		startVariable: traversal.StartNode.variable,
		endVariable:   traversal.EndNode.variable,
		pathVariable:  pathVariable,
		traversal:     traversal,
	}
	if m.startVariable == "" {
		m.startVariable = generatedVariablePrefix + "sp_start"
		m.startPattern = "(" + m.startVariable + m.startPattern[1:]
		traversal.StartNode.variable = m.startVariable
	}
	if m.endVariable == "" {
		m.endVariable = generatedVariablePrefix + "sp_end"
		m.endPattern = "(" + m.endVariable + m.endPattern[1:]
		traversal.EndNode.variable = m.endVariable
	}
	if m.pathVariable == "" {
		m.pathVariable = generatedVariablePrefix + "sp_path"
	}
	traversal.PathVariable = m.pathVariable
	var endpointTerms, pathTerms []string
	for _, term := range splitTopLevelAndConjuncts(ctx, where) {
		if term = strings.TrimSpace(term); term == "" {
			continue
		}
		relationship := traversal.Relationship.Variable
		if referencesVariable(term, m.pathVariable) || (relationship != "" && referencesVariable(term, relationship)) {
			pathTerms = append(pathTerms, term)
		} else {
			endpointTerms = append(endpointTerms, term)
		}
	}
	m.endpointWhere = strings.Join(endpointTerms, " AND ")
	m.pathWhere = strings.Join(pathTerms, " AND ")
	if strings.HasPrefix(startPattern, "[") || strings.HasPrefix(endPattern, "[") {
		// Bind relationship endpoints as the search reaches them. Keep
		// endpoint restrictions in the plan, including a mixed node's
		// labels and properties, instead of enumerating endpoint pairs.
		m.plan, _, ok = compileSelectedPathPlanContext(ctx, m.startPattern+relationship+m.endPattern, m.pathVariable, where, nil)
	} else {
		m.plan, ok = shortestPathPlanContext(ctx, inner, startPattern, endPattern, m.startVariable, m.endVariable, m.pathVariable, m.pathWhere)
	}
	if !ok {
		if ctx.Err() != nil {
			return nil, true, ctx.Err()
		}
		return nil, true, errSelectedPathPattern(inner)
	}
	m.setOthersVariables(ctx)
	return m, true, nil
}

// shortestPathPlan compiles a shortestPath pattern, (start)-[...]-(end) with
// the endpoint node patterns startPattern and endPattern, for the selected
// path search between its endpoints: the endpoints are matched first, so
// the plan takes them as the bare variables, and predicate (the WHERE
// conjuncts that read the path) constrains the paths selected from.
func shortestPathPlanContext(ctx context.Context, pattern, startPattern, endPattern, startVariable, endVariable, pathVariable, predicate string) (*selectedPathPlan, bool) {
	pattern = strings.TrimSpace(pattern)
	relationship := pattern[len(startPattern) : len(pattern)-len(endPattern)]
	// Keep endpoint kinds when stripping constraints from preselected ends.
	endpoint := func(text, variable string) string {
		if strings.HasPrefix(text, "[") {
			return text
		}
		return "(" + variable + ")"
	}
	plan, _, ok := compileSelectedPathPlanContext(ctx, endpoint(startPattern, startVariable)+relationship+endpoint(endPattern, endVariable), pathVariable, predicate, nil)
	return plan, ok
}

// setOthersVariables lists the variables the clause's other patterns bind.
func (m *shortestPathMatch) setOthersVariables(ctx context.Context) {
	for _, part := range m.others {
		m.othersVariables = append(m.othersVariables, extractNodeVariables(matchPatternStructure(ctx, part))...)
		m.othersVariables = append(m.othersVariables, extractRelationshipVariables(matchPatternStructure(ctx, part))...)
		if variable := extractPathAssignmentVariable(part); variable != "" {
			m.othersVariables = append(m.othersVariables, variable)
		}
	}
}

// shortestPathPatternError is Neo4j's SyntaxError for a shortestPath or
// allShortestPaths pattern it doesn't support: a minimum length above 1, or
// relationship properties (pattern is the call's argument).
func shortestPathPatternError(funcName, pattern string, traversal *TraversalMatch) error {
	if traversal.Relationship.MinHops > 1 {
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidShortestPathMinimalLength",
			localization.CypherMatchingShortestPathMinimalLength(funcName))
	}
	if traversal.StartNode.variable != "" && traversal.StartNode.variable == traversal.EndNode.variable {
		return errShortestCommonEndpoints()
	}
	if len(traversal.Relationship.Properties) > 0 {
		properties := ""
		if open := strings.IndexByte(pattern, '['); open >= 0 {
			if close := findMatchingBracket(pattern, open); close > open {
				relationship := pattern[open:close]
				if brace := strings.IndexByte(relationship, '{'); brace >= 0 {
					properties = strings.TrimSpace(relationship[brace:])
				}
			}
		}
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "ShortestPathRelationshipProperties",
			localization.CypherMatchingShortestPathRelationshipProperties(funcName, properties))
	}
	return nil
}

// shortestPathExpressionError is Neo4j's SyntaxError for a shortestPath or
// allShortestPaths call in an expression (query[wordStart:wordEnd] is the
// function name) with an anonymous endpoint: outside a MATCH pattern both
// endpoints must be bound variables. The statement rewrite checks every
// expression with it, so the statement fails whether or not a row reaches
// the call.
func shortestPathExpressionError(query string, wordStart, wordEnd, end int) error {
	name := query[wordStart:wordEnd]
	if !functionNameStartsAt(query, wordStart) {
		return nil
	}
	if !equalFoldASCII(name, "shortestPath") && !equalFoldASCII(name, "allShortestPaths") {
		return nil
	}
	open := skipASCIISpaces(query, wordEnd, end)
	if open >= end || query[open] != '(' {
		return nil
	}
	close := findMatchingParen(query[:end], open)
	if close < 0 {
		return nil
	}
	function := "shortestPath"
	if equalFoldASCII(name, "allShortestPaths") {
		function = "allShortestPaths"
	}
	startPattern, endPattern, ok := shortestPathEndpointPatterns(query[open+1 : close])
	if !ok {
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "ShortestPathSingleRelationship",
			localization.CypherMatchingShortestPathSingleRelationship(function))
	}
	for _, endpoint := range []string{startPattern, endPattern} {
		if _, _, named := scanSymbolicName(endpoint, skipASCIISpaces(endpoint, 1, len(endpoint))); !named {
			return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "ShortestPathUnboundNodes",
				localization.CypherMatchingShortestPathUnboundNodes(function))
		}
	}
	return nil
}

// shortestPathEndpointPatterns splits (start)-[rel]-(end) into its two node
// patterns; ok is false for any other shape (no relationship, or more than
// one).
func shortestPathEndpointPatterns(pattern string) (string, string, bool) {
	pattern = strings.TrimSpace(pattern)
	startEnd := patternEndpointEnd(pattern, 0)
	if startEnd < 0 {
		return "", "", false
	}
	rest := startEnd + 1
	if open, close := readRelationshipBracket(pattern, rest, requireClosedRelationship); open >= 0 {
		rest = close + 1
	}
	endOpen := rest + strings.IndexAny(pattern[rest:], "([")
	if endOpen < rest || patternEndpointEnd(pattern, endOpen) != len(pattern)-1 {
		return "", "", false
	}
	return pattern[:startEnd+1], pattern[endOpen:], true
}

// pipelineApplyShortestPathMatch runs a shortestPath MATCH for each row. An
// OPTIONAL MATCH keeps a row that finds no path, with the clause's new
// variables null.
func (e *StorageExecutor) pipelineApplyShortestPathMatch(ctx context.Context, rows []pipelineRow, m *shortestPathMatch, optional bool) ([]pipelineRow, error) {
	if m.selector != nil {
		return e.pipelineApplySelectedPathMatch(ctx, rows, m, optional)
	}
	out := make([]pipelineRow, 0, len(rows))
	for _, row := range rows {
		bases, err := e.shortestPathBases(ctx, m, row)
		if err != nil {
			return nil, err
		}
		found := 0
		var pairs []pipelineRow
		for _, base := range bases {
			if m.plan.forward.edgeEndpoints {
				if variable := m.traversal.Relationship.Variable; variable != "" {
					if _, bound := base[variable]; bound {
						return nil, errBoundShortestRelationships(shortestPathFunctionName(m.findAll))
					}
				}
				paths, err := e.selectPaths(ctx, m, base, 1)
				if err != nil {
					return nil, err
				}
				out = append(out, paths...)
				found += len(paths)
				continue
			}
			found, err := e.shortestPathEndpointPairs(ctx, m, base)
			if err != nil {
				return nil, err
			}
			pairs = append(pairs, found...)
		}
		for _, pair := range pairs {
			start := pathEndpointDescriptor(pair[m.startVariable])
			end := pathEndpointDescriptor(pair[m.endVariable])
			if start == nil || end == nil {
				continue
			}
			paths, err := e.shortestPathsBetween(ctx, m, start, end, pair)
			if err != nil {
				return nil, err
			}
			out = append(out, paths...)
			found += len(paths)
		}
		if optional && found == 0 {
			out = append(out, m.unmatchedRow(ctx, row))
		}
	}
	return out, nil
}

// shortestPathBases returns the rows the clause's other patterns bind for
// one input row, matched one at a time.
func (e *StorageExecutor) shortestPathBases(ctx context.Context, m *shortestPathMatch, row pipelineRow) ([]pipelineRow, error) {
	bases := []pipelineRow{row}
	for _, part := range m.others {
		var next []pipelineRow
		for _, base := range bases {
			matched, err := e.pipelineMatchRows(ctx, base, "MATCH "+part)
			if err != nil {
				return nil, err
			}
			next = append(next, matched...)
		}
		bases = next
	}
	return bases, nil
}

// unmatchedRow is an OPTIONAL MATCH's row for an input row that matches
// nothing: the clause's new variables are null.
func (m *shortestPathMatch) unmatchedRow(ctx context.Context, row pipelineRow) pipelineRow {
	names := append([]string{m.startVariable, m.endVariable, m.pathVariable}, m.othersVariables...)
	if m.traversal != nil {
		names = append(names, m.traversal.Relationship.Variable)
	}
	if m.pattern != "" {
		names = append(names, extractNodeVariables(matchPatternStructure(ctx, m.pattern))...)
		names = append(names, extractRelationshipVariables(matchPatternStructure(ctx, m.pattern))...)
	}
	bound := make(pipelineRow, len(row)+len(names))
	for name, value := range row {
		bound[name] = value
	}
	for _, name := range names {
		if _, exists := bound[name]; !exists && name != "" {
			bound[name] = nil
		}
	}
	return bound
}

// shortestPathEndpointPairs returns the rows that bind the clause's start
// and end for one input row. An endpoint written as a bare variable the row
// binds to a node is taken from the row; the others are matched, with the
// WHERE conjuncts that don't mention the path.
func (e *StorageExecutor) shortestPathEndpointPairs(ctx context.Context, m *shortestPathMatch, row pipelineRow) ([]pipelineRow, error) {
	var patterns []string
	for _, endpoint := range [][2]string{{m.startPattern, m.startVariable}, {m.endPattern, m.endVariable}} {
		node, bound := row[endpoint[1]].(*storage.Node)
		if bound && node != nil && strings.TrimSpace(endpoint[0][1:len(endpoint[0])-1]) == endpoint[1] {
			continue
		}
		patterns = append(patterns, endpoint[0])
	}
	if len(patterns) == 0 {
		if m.endpointWhere != "" && !e.evaluateWithWhereCondition(ctx, m.endpointWhere, map[string]interface{}(row)) {
			return nil, getExpressionFailure(ctx)
		}
		return []pipelineRow{row}, nil
	}
	clause := "MATCH " + strings.Join(patterns, ", ")
	if m.endpointWhere != "" {
		clause += " WHERE " + m.endpointWhere
	}
	return e.pipelineMatchRows(ctx, row, clause)
}

// pipelineMatchRows runs a MATCH clause for one row, for a step that
// matches part of its own pattern; a clause shape the pipeline can't run is
// an invalid pattern.
func (e *StorageExecutor) pipelineMatchRows(ctx context.Context, row pipelineRow, clause string) ([]pipelineRow, error) {
	rows, handled, err := e.pipelineApplyMatch(ctx, []pipelineRow{row}, clause)
	if err == nil && !handled {
		err = localizedError(localization.CypherMatchingPathPatternInvalid(strings.TrimSpace(clause[len("MATCH"):])), nil)
	}
	return rows, err
}

// shortestPathsBetween returns the rows of the shortest path (all of them
// for allShortestPaths) from start to end that satisfies the clause's path
// predicates, given the row's bindings: the selected path search between
// the pair (path_selector_search.go). Identical variable names are rejected
// when the pattern is read. Different names holding the same node may take
// a zero-length path when the lower bound is zero.
func (e *StorageExecutor) shortestPathsBetween(ctx context.Context, m *shortestPathMatch, start, end *storage.Node, row pipelineRow) ([]pipelineRow, error) {
	if variable := m.traversal.Relationship.Variable; variable != "" {
		if _, bound := row[variable]; bound {
			return nil, errBoundShortestRelationships(shortestPathFunctionName(m.findAll))
		}
	}
	if start.ID == end.ID && m.traversal.Relationship.MinHops > 0 {
		return nil, errShortestCommonEndpoints()
	}
	maxLength, ok := e.selectedPathLimit(ctx, m.plan, row)
	if !ok {
		return nil, getExpressionFailure(ctx)
	}
	rows := e.searchSelectedPaths(ctx, m.plan, m.plan.forward, false, row, maxLength, start, end, nil, 1, m.findAll)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return rows, getExpressionFailure(ctx)
}

// errBoundShortestRelationships is Neo4j 5.26.30's diagnostic for a function
// pattern that reuses a relationship binding from an earlier pattern.
func errBoundShortestRelationships(function string) error {
	return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "BoundRelationships", localization.CypherMatchingBoundShortestRelationships(function))
}

// validateShortestCallBindings checks calls against the incoming semantic
// scope. Subqueries are checked by their own scope walk, and selector calls
// inserted by the rewrite have the selector's equality semantics instead. ctx
// is the caller's lifetime: a canceled pattern read returns its error rather
// than reading as "not a pattern".
func validateShortestCallBindings(ctx context.Context, text string, scope matchSemanticScope) error {
	if indexASCIIFold(text, "shortestpath") < 0 {
		return nil
	}
	if where := topLevelKeywordIndex(ctx, text, "WHERE"); where >= 0 {
		if _, _, _, selected := splitPathSelectorTerm(ctx, strings.TrimSpace(text[where+len("WHERE"):])); selected {
			return nil
		}
	}
	text = maskSubqueryBodies(text)
	for at := 0; at < len(text); at++ {
		if isCypherQuoteByte(text[at]) {
			at = skipCypherQuotedText(text, at, text[at]) - 1
			continue
		}
		if !cyphertext.NameStartAt(text, at) || !functionNameStartsAt(text, at) || at > 0 && text[at-1] == '$' {
			continue
		}
		end := at + 1
		end = cyphertext.NamePartEnd(text, end)
		word := text[at:end]
		if equalFoldASCII(word, "shortestPath") || equalFoldASCII(word, "allShortestPaths") {
			_, pattern, index, ok := extractShortestPathCall(text[at:])
			if ok && index == 0 {
				items, patternOK := parsePathPatternItemsContext(ctx, pattern, false)
				if err := ctx.Err(); err != nil {
					// A canceled read is not "not a pattern": the caller's
					// own error ends the statement.
					return err
				}
				if patternOK && len(items) == 3 && items[1].kind == pathPatternRelationship {
					if items[0].variable != "" && items[0].variable == items[2].variable && items[1].min <= 1 {
						return errShortestCommonEndpoints()
					}
					if _, bound := scope[items[1].variable]; items[1].variable != "" && bound {
						return errBoundShortestRelationships(shortestPathFunctionName(equalFoldASCII(word, "allShortestPaths")))
					}
				}
			}
		}
		at = end - 1
	}
	return nil
}

func errShortestCommonEndpoints() error {
	return localizedStatusError("Neo.DatabaseError.Statement.ExecutionFailed", "ShortestPathCommonEndNodes", localization.CypherMatchingShortestPathCommonEndNodes())
}

func shortestPathFunctionName(all bool) string {
	if all {
		return "allShortestPaths"
	}
	return "shortestPath"
}
