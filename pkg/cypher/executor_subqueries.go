package cypher

import (
	"container/heap"
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// ===== CALL {} Subquery Support (Neo4j 4.0+) =====

// isCallSubquery detects if a query is a CALL {} subquery vs CALL procedure()
// CALL {} subqueries have "CALL" followed by optional whitespace and "{"
// CALL procedures have "CALL procedure.name()"
func isCallSubquery(ctx context.Context, cypher string) bool {
	// Use regex for flexible whitespace matching: CALL followed by optional whitespace and {
	return hasSubqueryPattern(ctx, cypher, callSubqueryRe)
}

// startsWithCallSubquery reports whether cypher begins with a CALL { } or
// CALL (vars) { } subquery clause (as opposed to a procedure CALL, or a
// subquery later in the statement).
func startsWithCallSubquery(ctx context.Context, cypher string) bool {
	return callSubqueryAt(ctx, strings.TrimSpace(cypher), 0)
}

func appendCorrelatedBinding(result *ExecuteResult, name string, value interface{}) *ExecuteResult {
	if result == nil || name == "" {
		return result
	}
	for _, column := range result.Columns {
		if strings.EqualFold(strings.TrimSpace(column), name) {
			return result
		}
	}
	result.Columns = append(result.Columns, name)
	for index := range result.Rows {
		result.Rows[index] = append(result.Rows[index], value)
	}
	return result
}

func (e *StorageExecutor) resolveCorrelatedImportValue(ctx context.Context, outerPart, seedVar, seedID, importVar string, cache map[string]map[string]interface{}) (interface{}, bool, error) {
	if cache != nil {
		if byVar, ok := cache[seedID]; ok {
			if val, exists := byVar[importVar]; exists {
				return val, true, nil
			}
		}
	}

	outerQuery := strings.TrimSpace(outerPart) + " RETURN " + seedVar + ", " + importVar
	outerResult, err := e.executeInternal(ctx, outerQuery, nil)
	if err != nil {
		return nil, false, localizedError(localization.CypherSubqueriesCorrelatedImportFailed(importVar, err), err)
	}

	seedCol := -1
	importCol := -1
	for i, c := range outerResult.Columns {
		if strings.EqualFold(strings.TrimSpace(c), seedVar) {
			seedCol = i
		}
		if strings.EqualFold(strings.TrimSpace(c), importVar) {
			importCol = i
		}
	}
	if seedCol == -1 || importCol == -1 {
		return nil, false, nil
	}

	for _, row := range outerResult.Rows {
		if seedCol >= len(row) {
			continue
		}
		if !rowMatchesSeedID(row[seedCol], seedID) {
			continue
		}
		var val interface{}
		if importCol < len(row) {
			val = row[importCol]
		}
		if cache != nil {
			byVar, ok := cache[seedID]
			if !ok {
				byVar = make(map[string]interface{}, 4)
				cache[seedID] = byVar
			}
			byVar[importVar] = val
		}
		return val, true, nil
	}
	// Fallback for OPTIONAL MATCH imports: resolve the imported variable using
	// a seed-scoped OPTIONAL MATCH query. This preserves correlated semantics for
	// patterns like:
	//   MATCH (o) ... OPTIONAL MATCH (o)-[:R]->(t:Label {...}) WITH o,t CALL { ... }
	// where `t` can be null/non-null per seed.
	if !strings.EqualFold(importVar, seedVar) {
		if optIdx := findMultiWordKeywordIndex(ctx, outerPart, "OPTIONAL", "MATCH"); optIdx >= 0 {
			optionalPart := strings.TrimSpace(outerPart[optIdx:])
			end := len(optionalPart)
			for _, kw := range []string{"WITH", "RETURN", "ORDER BY", "SKIP", "LIMIT"} {
				if idx := findKeywordIndex(ctx, optionalPart, kw); idx >= 0 && idx < end {
					end = idx
				}
			}
			optionalPart = strings.TrimSpace(optionalPart[:end])
			if prefixEnd := keywordEndAt(optionalPart, 0, "OPTIONAL MATCH"); prefixEnd > 0 {
				requiredPart := "MATCH" + optionalPart[prefixEnd:]
				seedScoped := fmt.Sprintf("MATCH (%s) WHERE id(%s) = %s %s RETURN %s", seedVar, seedVar, quoteCypherStringLiteral(seedID), requiredPart, importVar)
				fallbackRes, fallbackErr := e.executeInternal(ctx, seedScoped, nil)
				if fallbackErr != nil {
					return nil, false, localizedError(localization.CypherSubqueriesOptionalImportFallbackFailed(importVar, fallbackErr), fallbackErr)
				}
				if fallbackRes != nil && len(fallbackRes.Rows) > 0 {
					importCol := -1
					for i, c := range fallbackRes.Columns {
						if strings.EqualFold(strings.TrimSpace(c), importVar) {
							importCol = i
							break
						}
					}
					if importCol < 0 && len(fallbackRes.Columns) == 1 {
						importCol = 0
					}
					if importCol >= 0 && importCol < len(fallbackRes.Rows[0]) {
						val := fallbackRes.Rows[0][importCol]
						if cache != nil {
							byVar, ok := cache[seedID]
							if !ok {
								byVar = make(map[string]interface{}, 4)
								cache[seedID] = byVar
							}
							byVar[importVar] = val
						}
						return val, true, nil
					}
				}
			}
		}
	}

	return nil, false, nil
}

func rowMatchesSeedID(value interface{}, seedID string) bool {
	switch v := value.(type) {
	case *storage.Node:
		return v != nil && string(v.ID) == seedID
	case storage.Node:
		return string(v.ID) == seedID
	case map[string]interface{}:
		for _, key := range []string{"_nodeId", "id", "_id", "elementId"} {
			if raw, ok := v[key]; ok {
				if s, ok := raw.(string); ok && s != "" {
					if s == seedID {
						return true
					}
					if last := strings.LastIndex(s, ":"); last >= 0 && last+1 < len(s) && s[last+1:] == seedID {
						return true
					}
				}
			}
		}
	case string:
		if v == seedID {
			return true
		}
		if last := strings.LastIndex(v, ":"); last >= 0 && last+1 < len(v) && v[last+1:] == seedID {
			return true
		}
	}
	return false
}

// isCallSubqueryPureReturn checks whether innerBody is a pure RETURN projection
// with no MATCH/CALL/UNWIND/write clauses. Precomputed once per branch to avoid
// repeated keyword scans on every seed row.
func isCallSubqueryPureReturn(ctx context.Context, innerBody string) bool {
	trimmed := strings.TrimSpace(innerBody)
	// Accept any valid RETURN clause start (space/newline/tab after RETURN),
	// not just a single-space prefix.
	if findKeywordIndex(ctx, trimmed, "RETURN") != 0 {
		return false
	}
	return findKeywordIndex(ctx, trimmed, "MATCH") < 0 &&
		findKeywordIndex(ctx, trimmed, "CALL") < 0 &&
		findKeywordIndex(ctx, trimmed, "UNWIND") < 0 &&
		findKeywordIndex(ctx, trimmed, "MERGE") < 0 &&
		findKeywordIndex(ctx, trimmed, "CREATE") < 0 &&
		findKeywordIndex(ctx, trimmed, "DELETE") < 0 &&
		findKeywordIndex(ctx, trimmed, "SET") < 0 &&
		findKeywordIndex(ctx, trimmed, "REMOVE") < 0 &&
		findKeywordIndex(ctx, trimmed, "WITH") < 0 &&
		findKeywordIndex(ctx, trimmed, "UNION") < 0
}

// seedNodesFromOuterMatch executes the outer MATCH/WHERE segment through the normal
// execution pipeline (instead of manual scan/filter) so index/hot-path optimizations
// apply before correlated CALL {} expansion.
func (e *StorageExecutor) seedNodesFromOuterMatch(ctx context.Context, outerPart, variable string) ([]*storage.Node, error) {
	variable = strings.TrimSpace(variable)
	if variable == "" {
		return nil, localizedError(localization.CypherSubqueriesCorrelatedVariableEmpty(), nil)
	}

	trimmedOuter := strings.TrimSpace(outerPart)
	hasOuterPipelineClauses := findKeywordIndex(ctx, trimmedOuter, "WITH") >= 0 ||
		findKeywordIndex(ctx, trimmedOuter, "RETURN") >= 0

	// Fast path for simple seeded MATCH queries without relationship patterns:
	//   MATCH (v[:Label] {props}) [WHERE ...]
	// including ID/property indexed WHERE predicates.
	if findKeywordIndex(ctx, trimmedOuter, "MATCH") == 0 &&
		!hasOuterPipelineClauses &&
		!containsRelationshipPattern(trimmedOuter) && patternMapsAreConstant(trimmedOuter) {
		matchBody := strings.TrimSpace(trimmedOuter[len("MATCH"):])
		whereClause := ""
		if whereIdx := findKeywordIndex(ctx, matchBody, "WHERE"); whereIdx >= 0 {
			whereClause = strings.TrimSpace(matchBody[whereIdx+len("WHERE"):])
			// Keep WHERE-only predicate text for fast-path parsing. Trailing clauses
			// (WITH/RETURN/ORDER/SKIP/LIMIT) belong to the outer pipeline and must not
			// be interpreted as part of the predicate expression.
			whereEnd := len(whereClause)
			for _, kw := range []string{"WITH", "RETURN", "ORDER BY", "SKIP", "LIMIT"} {
				if idx := findKeywordIndex(ctx, whereClause, kw); idx >= 0 && idx < whereEnd {
					whereEnd = idx
				}
			}
			whereClause = strings.TrimSpace(whereClause[:whereEnd])
			matchBody = strings.TrimSpace(matchBody[:whereIdx])
		}

		np, parseErr := readNodePattern(ctx, matchBody, patternPropertyKeys)
		if parseErr != nil {
			return nil, parseErr
		}
		if np.variable != "" && !isIdentifierReferenced(trimmedOuter, variable) {
			return nil, nil
		}
		if strings.EqualFold(strings.TrimSpace(np.variable), variable) {
			rowCtx, prepared, prepareErr := e.bindPatternProperties(ctx, matchBody, nil)
			if prepareErr != nil {
				return nil, prepareErr
			}
			ctx, matchBody = rowCtx, prepared
			np, parseErr = e.parseNodePattern(ctx, matchBody)
			if parseErr != nil {
				return nil, parseErr
			}
			// The seeds come from the one node-pattern access decision, as a
			// MATCH's do: an id seek, or the most selective indexed predicate of
			// the WHERE and the pattern (NOR-414). The candidates are then held
			// to the whole pattern and to the WHERE, unless the seek answered the
			// WHERE exactly.
			if nodes, whereApplied, used, err := e.collectPipelineIndexedNodeCandidates(ctx, np, whereClause, pipelineMatchPhysicalHint{}); err != nil {
				return nil, err
			} else if used {
				var where func(*storage.Node) bool
				if whereClause != "" && !whereApplied {
					where = e.compileNodeWhereFilter(ctx, variable, whereClause)
				}
				seeds := make([]*storage.Node, 0, len(nodes))
				for _, node := range nodes {
					if node != nil && e.pipelineNodeMatchesPattern(ctx, node, np) && (where == nil || where(node)) {
						seeds = append(seeds, node)
					}
				}
				return seeds, nil
			}

			// Label/property-only fast path.
			nodes, err := e.loadPatternNodes(ctx, np.labels, np.properties)
			if err != nil {
				return nil, err
			}
			if len(np.properties) == 0 {
				// If a non-indexable WHERE exists, defer to generic executor to preserve semantics.
				if whereClause == "" {
					return nodes, nil
				}
				seedQuery := "MATCH " + matchBody + " WHERE " + whereClause + " RETURN " + variable
				outerRes, err := e.executeInternal(ctx, seedQuery, nil)
				if err != nil {
					return nil, err
				}
				return e.extractSeedNodesFromResult(ctx, outerRes, variable)
			}
			filtered := make([]*storage.Node, 0, len(nodes))
			for _, n := range nodes {
				if n == nil {
					continue
				}
				if e.nodeMatchesProps(n, np.properties) {
					filtered = append(filtered, n)
				}
			}
			// Same rule: preserve non-indexable WHERE semantics through generic executor.
			if whereClause != "" {
				seedQuery := "MATCH " + matchBody + " WHERE " + whereClause + " RETURN " + variable
				outerRes, err := e.executeInternal(ctx, seedQuery, nil)
				if err != nil {
					return nil, err
				}
				return e.extractSeedNodesFromResult(ctx, outerRes, variable)
			}
			return filtered, nil
		}
	}

	seedQuery := trimmedOuter
	if topLevelKeywordIndex(ctx, seedQuery, "RETURN") < 0 {
		seedQuery += " RETURN " + variable
	}
	outerRes, err := e.executeInternal(ctx, seedQuery, nil)
	if err != nil {
		return nil, err
	}
	return e.extractSeedNodesFromResult(ctx, outerRes, variable)
}

func (e *StorageExecutor) extractSeedNodesFromResult(ctx context.Context, outerRes *ExecuteResult, variable string) ([]*storage.Node, error) {
	if outerRes == nil || len(outerRes.Rows) == 0 {
		return []*storage.Node{}, nil
	}

	colIdx := -1
	for i, col := range outerRes.Columns {
		if strings.EqualFold(strings.TrimSpace(col), variable) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 {
		return nil, localizedError(localization.CypherSubqueriesOuterMatchProjectionMissing(variable), nil)
	}

	seedNodes := make([]*storage.Node, 0, len(outerRes.Rows))
	for _, row := range outerRes.Rows {
		if colIdx >= len(row) {
			continue
		}
		val := row[colIdx]
		switch v := val.(type) {
		case *storage.Node:
			if v != nil {
				seedNodes = append(seedNodes, v)
			}
		case map[string]interface{}:
			if n := e.seedNodeFromMap(ctx, v); n != nil {
				seedNodes = append(seedNodes, n)
			}
		case string:
			if n := e.seedNodeFromIDString(ctx, v); n != nil {
				seedNodes = append(seedNodes, n)
			}
		case []interface{}:
			// Defensive: some execution paths can wrap a single projected value.
			if len(v) == 1 {
				switch wrapped := v[0].(type) {
				case *storage.Node:
					if wrapped != nil {
						seedNodes = append(seedNodes, wrapped)
					}
				case map[string]interface{}:
					if n := e.seedNodeFromMap(ctx, wrapped); n != nil {
						seedNodes = append(seedNodes, n)
					}
				case string:
					if n := e.seedNodeFromIDString(ctx, wrapped); n != nil {
						seedNodes = append(seedNodes, n)
					}
				}
			}
		}
	}
	return seedNodes, nil
}

func (e *StorageExecutor) seedNodeFromMap(ctx context.Context, m map[string]interface{}) *storage.Node {
	for _, key := range []string{"_nodeId", "id", "_id", "elementId"} {
		if raw, ok := m[key]; ok {
			if id, ok := raw.(string); ok && id != "" {
				if n := e.seedNodeFromIDString(ctx, id); n != nil {
					return n
				}
			}
		}
	}
	return nil
}

func (e *StorageExecutor) seedNodeFromIDString(ctx context.Context, id string) *storage.Node {
	id = strings.TrimSpace(id)
	if id == "" {
		return nil
	}
	// Direct NodeID lookup first.
	if n, err := e.getQueryNode(ctx, e.storage, storage.NodeID(id)); err == nil && n != nil {
		return n
	}
	// Handle elementId-style values: "<prefix>:<db>:<id>" -> "<id>"
	if last := strings.LastIndex(id, ":"); last >= 0 && last+1 < len(id) {
		idTail := id[last+1:]
		if n, err := e.getQueryNode(ctx, e.storage, storage.NodeID(idTail)); err == nil && n != nil {
			return n
		}
	}
	return nil
}

// callSubqueryHasScopeClause reports whether a CALL subquery declares its
// imports with a scope clause (CALL () { … }, CALL (x, y) { … }, CALL (*)
// { … }). Its body's leading WITH is then an ordinary projection, never an
// import list (parseLeadingWithImports): CALL () { WITH 1 AS x FINISH } is a
// unit subquery whose body is just that WITH (#907).
func callSubqueryHasScopeClause(ctx context.Context, cypher string) bool {
	return readCallSubqueryScope(ctx, cypher, 0).scoped
}

// parseCallSubqueryImportVariables is the legacy names-only view. Scope and
// result-schema consumers use StatementFacts, which preserves syntax errors.
func parseCallSubqueryImportVariables(ctx context.Context, cypher string) ([]string, error) {
	scope := readCallSubqueryScope(ctx, cypher, 0)
	if scope.invalid {
		return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "InvalidVariableImport", "CALL imports must contain only variable names")
	}
	return scope.names, nil
}

// prefixUnionBranches puts prefix before body, or before each branch of a
// UNION / UNION ALL body: every branch of a CALL subquery imports the same
// outer variables.
func prefixUnionBranches(ctx context.Context, prefix, body string) string {
	branches, unionAll, mixed, ok := parseTopLevelUnionBranches(ctx, body)
	if !ok || mixed || len(branches) < 2 {
		return prefix + " " + body
	}
	separator := " UNION "
	if unionAll {
		separator = " UNION ALL "
	}
	for i, branch := range branches {
		branches[i] = prefix + " " + branch
	}
	return strings.Join(branches, separator)
}

// makeSubqueryReadOnly converts a subquery with writes to a read-only version for row counting.
// This is used to determine how many batches we need before executing the actual writes.
// Returns empty string if conversion is not possible.
//
// The count query is the subquery's MATCH with RETURN 1: one row per matched
// row, the rows the batches page through. The subquery's own RETURN can't
// be kept, since it reads variables the dropped write clause binds
// (MATCH (s) CREATE (t) RETURN t.value).
func (e *StorageExecutor) makeSubqueryReadOnly(ctx context.Context, subquery string) string {
	matchIdx := findKeywordIndex(ctx, subquery, "MATCH")
	setIdx := findKeywordIndex(ctx, subquery, "SET")
	returnIdx := findKeywordIndex(ctx, subquery, "RETURN")

	// MATCH ... SET ... RETURN
	if matchIdx >= 0 && setIdx > matchIdx && returnIdx > setIdx {
		return strings.TrimSpace(subquery[matchIdx:setIdx]) + " RETURN 1"
	}

	// MATCH ... CREATE ... RETURN
	createIdx := findKeywordIndex(ctx, subquery, "CREATE")
	if matchIdx >= 0 && createIdx > matchIdx && returnIdx > createIdx {
		return strings.TrimSpace(subquery[matchIdx:createIdx]) + " RETURN 1"
	}

	// If we can't convert, return empty string (caller will use iterative batching)
	return ""
}

// addLimitSkipToSubquery adds LIMIT and SKIP clauses to a subquery for batching.
// For queries with MATCH followed by write operations (SET, CREATE, DELETE, MERGE),
// it adds LIMIT/SKIP after the MATCH clause to limit how many rows are processed.
// For other patterns, it adds LIMIT/SKIP before RETURN.
//
// This ensures that batching limits the number of matched rows processed, not just
// the number of returned rows.
func (e *StorageExecutor) addLimitSkipToSubquery(ctx context.Context, subquery string, limit, skip int) string {
	// Check for MATCH ... SET/CREATE/DELETE/MERGE ... RETURN pattern
	// For these, we want to add LIMIT/SKIP after MATCH to limit how many rows are processed
	matchIdx := findKeywordIndex(ctx, subquery, "MATCH")
	if matchIdx >= 0 {
		// Find the first operation after MATCH (SET, CREATE, DELETE, MERGE, or RETURN)
		remaining := subquery[matchIdx+5:] // Skip "MATCH"
		setIdx := findKeywordIndex(ctx, remaining, "SET")
		createIdx := findKeywordIndex(ctx, remaining, "CREATE")
		deleteIdx := findKeywordIndex(ctx, remaining, "DELETE")
		mergeIdx := findKeywordIndex(ctx, remaining, "MERGE")
		returnIdx := findKeywordIndex(ctx, remaining, "RETURN")

		// Find the earliest operation after MATCH
		firstOpIdx := -1
		var firstOpName string
		if setIdx >= 0 && (firstOpIdx == -1 || setIdx < firstOpIdx) {
			firstOpIdx = setIdx
			firstOpName = "SET"
		}
		if createIdx >= 0 && (firstOpIdx == -1 || createIdx < firstOpIdx) {
			firstOpIdx = createIdx
			firstOpName = "CREATE"
		}
		if deleteIdx >= 0 && (firstOpIdx == -1 || deleteIdx < firstOpIdx) {
			firstOpIdx = deleteIdx
			firstOpName = "DELETE"
		}
		if mergeIdx >= 0 && (firstOpIdx == -1 || mergeIdx < firstOpIdx) {
			firstOpIdx = mergeIdx
			firstOpName = "MERGE"
		}
		if returnIdx >= 0 && (firstOpIdx == -1 || returnIdx < firstOpIdx) {
			firstOpIdx = returnIdx
			firstOpName = "RETURN"
		}

		if firstOpIdx > 0 {
			// We need to find where the MATCH clause ends
			// The MATCH clause can include WHERE, so we need to find the end of the pattern
			matchEnd := matchIdx + 5 + firstOpIdx // End of MATCH pattern, start of first operation

			// Check if there's a WHERE clause between MATCH and the first operation
			whereIdx := findKeywordIndex(ctx, subquery[matchIdx+5:matchIdx+5+firstOpIdx], "WHERE")
			if whereIdx >= 0 {
				// Find end of WHERE clause (before first operation)
				whereEnd := findKeywordIndex(ctx, subquery[matchIdx+5+whereIdx:matchIdx+5+firstOpIdx], firstOpName)
				if whereEnd > 0 {
					matchEnd = matchIdx + 5 + whereIdx + 5 + whereEnd // After WHERE clause
				}
			}

			// Extract the MATCH part
			matchPart := strings.TrimSpace(subquery[:matchEnd])
			afterOp := subquery[matchEnd:]

			// Extract variable name from MATCH pattern (e.g., "MATCH (s:Source)" -> "s")
			varNames := e.extractVariableNamesFromPattern(ctx, matchPatternStructure(ctx, matchPart[5:])) // Skip "MATCH"
			varName := "n"                                                                                // Default fallback
			if len(varNames) > 0 {
				varName = varNames[0]
			}

			// Use WITH clause to apply LIMIT/SKIP (Cypher doesn't allow LIMIT directly after MATCH)
			// Format: MATCH ... WITH var SKIP n LIMIT m CREATE/SET...
			if skip > 0 {
				return matchPart + fmt.Sprintf(" WITH %s SKIP %d LIMIT %d ", varName, skip, limit) + afterOp
			}
			return matchPart + fmt.Sprintf(" WITH %s LIMIT %d ", varName, limit) + afterOp
		}
	}

	// Fallback: Add LIMIT/SKIP before RETURN (or at end if no RETURN)
	returnIdx := findKeywordIndex(ctx, subquery, "RETURN")
	if returnIdx == -1 {
		// No RETURN clause - append LIMIT/SKIP at the end
		if skip > 0 {
			return subquery + fmt.Sprintf(" SKIP %d LIMIT %d", skip, limit)
		}
		return subquery + fmt.Sprintf(" LIMIT %d", limit)
	}

	// Find where the RETURN clause starts in the original query
	returnPart := subquery[returnIdx:]

	// Check if LIMIT or SKIP already exists
	if strings.Contains(upperASCII(returnPart), "LIMIT") || strings.Contains(upperASCII(returnPart), "SKIP") {
		// LIMIT/SKIP already present - append (may cause issues but handles common cases)
		if skip > 0 {
			return subquery + fmt.Sprintf(" SKIP %d LIMIT %d", skip, limit)
		}
		return subquery + fmt.Sprintf(" LIMIT %d", limit)
	}

	// Insert SKIP and LIMIT before RETURN
	beforeReturn := strings.TrimSpace(subquery[:returnIdx])
	returnClause := subquery[returnIdx:]

	if skip > 0 {
		return beforeReturn + fmt.Sprintf(" SKIP %d LIMIT %d ", skip, limit) + returnClause
	}
	return beforeReturn + fmt.Sprintf(" LIMIT %d ", limit) + returnClause
}

func detectReferencedCallSubquerySeedColumns(seedResult *ExecuteResult, subqueryBody string) []string {
	if seedResult == nil || len(seedResult.Columns) == 0 {
		return nil
	}
	referenced := make([]string, 0, len(seedResult.Columns))
	for _, col := range seedResult.Columns {
		name := strings.TrimSpace(col)
		if name == "" {
			continue
		}
		if isIdentifierReferenced(subqueryBody, name) {
			referenced = append(referenced, name)
		}
	}
	return referenced
}

// withImportClauseKeywords are the clauses that can follow a subquery's
// importing WITH list (parseLeadingWithImports).
var withImportClauseKeywords = []string{"WHERE", "OPTIONAL MATCH", "MATCH", "UNWIND", "MERGE", "CREATE", "SET", "DETACH DELETE", "DELETE", "REMOVE", "CALL", "RETURN", "WITH"}

// leadingWithClause returns the leading WITH clause of text, which starts
// with WITH (its WHERE, ORDER BY, SKIP and LIMIT included), and whether a
// clause follows it. Unlike splitPipelineClauses it reads no further than
// the next clause, in one pass, and it takes texts with procedure calls
// (WITH p CALL db.x() …).
func leadingWithClause(text string) (clause string, followed bool) {
	depth := 0
	for index := len("WITH"); index < len(text); index++ {
		switch c := text[index]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			index = skipCypherQuotedText(text, index, c) - 1
			continue
		case '(', '[', '{':
			depth++
			continue
		case ')', ']', '}':
			if depth > 0 {
				depth--
			}
			continue
		}
		if depth > 0 || !cyphertext.NameStartAt(text, index) || cyphertext.NamePartAt(text, index-1) {
			continue
		}
		end := index + 1
		end = cyphertext.NamePartEnd(text, end)
		previous := text[index-1]
		if previous != '.' && previous != '$' && previous != ':' && isLeadingWithFollower(text[index:end]) &&
			!(equalFoldASCII(text[index:end], "with") && isOperatorWith(text, index)) {
			return text[:index], true
		}
		index = end - 1
	}
	return text, false
}

// isLeadingWithFollower reports whether word starts a clause that can follow
// a leading WITH.
func isLeadingWithFollower(word string) bool {
	switch len(word) {
	case 3:
		return equalFoldASCII(word, "set") || equalFoldASCII(word, "use")
	case 4:
		return equalFoldASCII(word, "call") || equalFoldASCII(word, "with") || equalFoldASCII(word, "load")
	case 5:
		return equalFoldASCII(word, "match") || equalFoldASCII(word, "merge") || equalFoldASCII(word, "union")
	case 6:
		return equalFoldASCII(word, "unwind") || equalFoldASCII(word, "create") || equalFoldASCII(word, "insert") ||
			equalFoldASCII(word, "delete") || equalFoldASCII(word, "detach") || equalFoldASCII(word, "remove") ||
			equalFoldASCII(word, "return") || equalFoldASCII(word, "finish")
	case 7:
		return equalFoldASCII(word, "foreach")
	case 8:
		return equalFoldASCII(word, "optional") || equalFoldASCII(word, "nodetach")
	}
	return false
}

// unscopedCallImports reads the importing WITHs of an unscoped CALL
// subquery's retained body (branchSyntaxImports): whether any UNION branch (or
// the body, without UNION) starts with an importing WITH, and the variables
// those WITHs list. A branch that imports nothing adds none, whatever the other
// branches import (#907); it still reads outer variables through NornicDB's
// implicit import (pipelineApplyCallSubqueryWithMetadata). A CALL with a scope
// clause has no importing WITH (callSubqueryHasScopeClause). The body is the
// statement's own retained product: no branch text is rebuilt and re-read here.
//
// names is filled only when collectNames.
func unscopedCallImports(ctx context.Context, body queryBody, outer func(string) bool, collectNames bool) (names []string, importing bool, err error) {
	for _, branch := range body.branches {
		next, imports, failure := branchSyntaxImports(ctx, branch, outer, collectNames)
		if failure != nil {
			return nil, false, failure
		}
		if imports {
			importing = true
			names = append(names, next...)
		}
	}
	return names, importing, nil
}

func branchSyntaxImports(ctx context.Context, branch queryBodyBranch, outer func(string) bool, collectNames bool) (names []string, importing bool, err error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if len(branch.clauses) == 0 || branch.clauses[0].kind != pipelineClauseWith {
		return nil, false, nil
	}
	plan := projectionPlanFromSyntax(branch.clauses[0].syntax)
	importing = plan.star
	if plan.star {
		plan = plan.withStarExpanded(nil)
	}
	for _, item := range plan.projections {
		if collectNames {
			names = append(names, item.alias)
		}
		for _, name := range expressionFreeVariables(ctx, item.expr) {
			if outer(name) {
				importing = true
			}
			if err := ctx.Err(); err != nil {
				return nil, false, err
			}
		}
	}
	if !importing {
		return nil, false, nil
	}
	if len(branch.clauses) == 1 && branch.useStart < 0 && !branch.finished {
		return names, true, localizedError(localization.CypherSubqueriesWithQueryClauseRequired(), nil)
	}
	return names, true, nil
}

// branchDeclaresVariable reports whether a retained branch of an unscoped CALL
// body declares variable before it reads it: its first use is a node or
// relationship variable of a MATCH, OPTIONAL MATCH, CREATE or MERGE pattern
// (or the pattern's path name), or the name UNWIND ... AS or WITH ... AS binds.
// Cypher gives such a branch a new variable; NornicDB's implicit import of an
// outer variable applies only to a name the branch reads first (#907). The
// branch's clauses are its own retained split (cachedPipelineClausesBranch):
// its WITH and UNWIND bindings are read from their grammar tokens
// (projectionItemsFromSyntax, iterationClauseFor), so the alias a comment or a
// newline separates from AS binds the same name a printed alias does.
func branchDeclaresVariable(ctx context.Context, branch queryBodyBranch, variable string) bool {
	split := cachedPipelineClausesBranch(ctx, branch, false)
	if !split.ok {
		return false
	}
	for _, clause := range split.clauses {
		switch clause.kind {
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseCreate, pipelineClauseMerge:
			index := firstVariableOccurrence(clause.text, variable)
			if index < 0 {
				continue
			}
			return index < patternPartEnd(ctx, clause) && isPatternVariableAt(clause.text, index, len(variable))
		case pipelineClauseUnwind, pipelineClauseWith:
			// The clause decides: its binding declares the name, and its items or
			// tail merely reading it do not.
			declares, mentioned := clauseBindingDeclares(ctx, clause, variable)
			if !mentioned {
				continue
			}
			return declares
		default:
			// The branch reads the name here before any clause binds it.
			if firstVariableOccurrence(clause.text, variable) >= 0 {
				return false
			}
		}
	}
	return false
}

// clauseBindingDeclares reports whether a WITH or UNWIND clause declares
// variable, and whether the clause mentions it at all. A binding is the alias
// its grammar item records after AS (projectionItemsFromSyntax) or the
// variable the clause's UNWIND ... AS binds (iterationClauseFor), so a comment
// or a newline between AS and the name changes nothing. A clause that reads the
// name in an item's expression before the alias binding it, or only in its
// WHERE / ORDER BY / SKIP / LIMIT tail, reads it first and declares nothing.
func clauseBindingDeclares(ctx context.Context, clause pipelineClause, variable string) (declares, mentioned bool) {
	switch clause.kind {
	case pipelineClauseWith:
		for _, item := range projectionItemsFromSyntax(clause.syntax) {
			if item.star {
				continue
			}
			if containsString(expressionFreeVariables(ctx, item.expression), variable) {
				return false, true
			}
			if item.as >= 0 && item.alias == variable {
				return true, true
			}
		}
	case pipelineClauseUnwind:
		iteration, ok := iterationClauseFor(clause)
		if !ok {
			break
		}
		if containsString(expressionFreeVariables(ctx, iteration.expression), variable) {
			return false, true
		}
		// A shared-grammar FOR clause binds without AS: not a declaration here.
		if !forIterationClause(clause) && iteration.variable == variable {
			return true, true
		}
	}
	// A mention left here is the clause's tail, after its bindings.
	return false, firstVariableOccurrence(clause.text, variable) >= 0
}

// patternPartEnd is where a MATCH, CREATE or MERGE clause's pattern ends:
// at its WHERE, or MERGE's ON CREATE / ON MATCH, else the clause's end.
func patternPartEnd(ctx context.Context, clause pipelineClause) int {
	end := len(clause.text)
	for _, keyword := range [...]string{"WHERE", "ON"} {
		if index := topLevelKeywordIndex(ctx, clause.text, keyword); index > 0 && index < end {
			end = index
		}
	}
	return end
}

// firstVariableOccurrence is the index of the first use of variable in text
// as a variable: a whole word outside string literals, not a property key
// (m.variable), a parameter ($variable) or a map key ({variable: …}).
// -1 when there is none.
func firstVariableOccurrence(text, variable string) int {
	for index := 0; index+len(variable) <= len(text); index++ {
		switch c := text[index]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			index = skipCypherQuotedText(text, index, c) - 1
			continue
		}
		if text[index:index+len(variable)] != variable {
			continue
		}
		end := index + len(variable)
		if (index > 0 && cyphertext.NamePartAt(text, index-1)) || (end < len(text) && cyphertext.NamePartAt(text, end)) {
			continue
		}
		previous, next := previousNonSpace(text, index), nextNonSpace(text, end)
		if previous == '.' || previous == '$' || ((previous == '{' || previous == ',') && next == ':') {
			continue
		}
		return index
	}
	return -1
}

// isPatternVariableAt reports whether the word at index is a pattern's node
// or relationship variable ((n:L), (n), -[r:T]->) or its path name (p = …).
func isPatternVariableAt(text string, index, length int) bool {
	next := nextNonSpace(text, index+length)
	switch previousNonSpace(text, index) {
	case '(':
		// Not a function call's argument (size(n)): a name before the
		// parenthesis is a function, unless it is the clause keyword
		// (MATCH (n), OPTIONAL MATCH (n), CREATE (n), MERGE (n)).
		opening := strings.LastIndexByte(text[:index], '(')
		if word := rawWordBefore(text, opening); word != "" && !isPatternClauseKeyword(word) {
			return false
		}
		return next == ':' || next == ')' || next == '{'
	case '[':
		opening := strings.LastIndexByte(text[:index], '[')
		if before := previousNonSpace(text, opening); before != '-' && before != '<' {
			return false
		}
		return next == ':' || next == ']' || next == '{' || next == '*'
	}
	return next == '=' && nextNonSpace(text, strings.IndexByte(text[index:], '=')+index+1) == '('
}

// wordBefore is the identifier that ends right before index (spaces
// skipped), "" when another character comes first.
// isPatternClauseKeyword reports whether word is a keyword a pattern
// follows: MATCH, CREATE, MERGE.
func isPatternClauseKeyword(word string) bool {
	return equalFoldASCII(word, "MATCH") || equalFoldASCII(word, "CREATE") || equalFoldASCII(word, "MERGE")
}

// previousNonSpace is the last non-space byte before index, 0 at the start.
func previousNonSpace(text string, index int) byte {
	if index <= 0 {
		return 0
	}
	at, found := cyphertext.NeighborIndex(text, index, cyphertext.Before)
	if !found {
		return 0
	}
	return text[at]
}

// nextNonSpace is the first non-space byte at or after index, 0 at the end.
func nextNonSpace(text string, index int) byte {
	at, found := cyphertext.NeighborIndex(text, index, cyphertext.AtOrAfter)
	if !found {
		return 0
	}
	return text[at]
}

func parseLeadingWithImports(ctx context.Context, subqueryBody string) (withVars []string, innerBody string, hasWith bool, err error) {
	trimmed := strings.TrimSpace(subqueryBody)
	if !hasPrefixFoldASCII(trimmed, "WITH ") {
		return nil, trimmed, false, nil
	}

	afterWith := strings.TrimSpace(trimmed[len("WITH "):])
	// The import list ends at the first clause keyword after it (one scan
	// for all of them); a keyword at the very start is part of the list.
	nextIdx := firstKeywordIndexFromDefault(ctx, afterWith, 0, withImportClauseKeywords...)
	if nextIdx == 0 {
		nextIdx = firstKeywordIndexFromDefault(ctx, afterWith, 1, withImportClauseKeywords...)
	}
	if nextIdx < 0 {
		nextIdx = len(afterWith)
	}

	if nextIdx == len(afterWith) {
		return nil, "", true, localizedError(localization.CypherSubqueriesWithQueryClauseRequired(), nil)
	}

	withExpr := strings.TrimSpace(afterWith[:nextIdx])
	innerBody = strings.TrimSpace(afterWith[nextIdx:])
	if nextIdx < len(afterWith) && findKeywordIndex(ctx, afterWith[nextIdx:], "WHERE") == 0 {
		// Preserve `WITH ... WHERE ...` as part of the inner body so correlated
		// branch semantics remain identical to openCypher behavior.
		innerBody = strings.TrimSpace("WITH " + withExpr + " " + afterWith[nextIdx:])
		if whereExpr, whereRest, ok := splitLeadingWhereNullGuard(ctx, innerBody); ok {
			innerBody = strings.TrimSpace("WITH " + withExpr + " WHERE " + whereExpr + " " + whereRest)
		}
	}
	if innerBody == "" {
		return nil, "", true, localizedError(localization.CypherSubqueriesWithBodyEmpty(), nil)
	}

	parts := splitReturnExpressions(withExpr)
	withVars = make([]string, 0, len(parts))
	for _, part := range parts {
		expr := strings.TrimSpace(part)
		if expr == "" {
			continue
		}

		upperExpr := upperASCII(expr)
		if asIdx := strings.Index(upperExpr, " AS "); asIdx >= 0 {
			alias := strings.TrimSpace(expr[asIdx+4:])
			if alias == "" {
				return nil, "", true, localizedError(localization.CypherSubqueriesWithImportExpressionInvalid(expr), nil)
			}
			withVars = append(withVars, alias)
			continue
		}

		withVars = append(withVars, expr)
	}

	if len(withVars) == 0 {
		return nil, "", true, localizedError(localization.CypherSubqueriesWithImportsRequired(), nil)
	}

	return withVars, innerBody, true, nil
}

// splitLeadingWhereNullGuard detects a leading correlated guard shape:
//
//	WITH <imports> WHERE <expr> <write/query-clause...>
//
// and returns (<expr>, <rest-after-where-expr>, true).
// It is intentionally conservative and only used by the correlated write branch
// fallback path in executeMatchWithCallSubquery.
func splitLeadingWhereNullGuard(ctx context.Context, query string) (whereExpr string, rest string, ok bool) {
	trimmed := strings.TrimSpace(query)
	var afterWhere string
	if strings.HasPrefix(upperASCII(trimmed), "WITH ") {
		afterWith := strings.TrimSpace(trimmed[len("WITH "):])
		whereIdx := findKeywordIndex(ctx, afterWith, "WHERE")
		if whereIdx <= 0 {
			return "", "", false
		}
		afterWhere = strings.TrimSpace(afterWith[whereIdx+len("WHERE"):])
	} else if strings.HasPrefix(upperASCII(trimmed), "WHERE ") {
		afterWhere = strings.TrimSpace(trimmed[len("WHERE "):])
	} else {
		return "", "", false
	}
	if afterWhere == "" {
		return "", "", false
	}

	nextIdx := len(afterWhere)
	clauseStarts := []int{
		findKeywordIndex(ctx, afterWhere, "SET"),
		findKeywordIndex(ctx, afterWhere, "CREATE"),
		findKeywordIndex(ctx, afterWhere, "MERGE"),
		findKeywordIndex(ctx, afterWhere, "DELETE"),
		findKeywordIndex(ctx, afterWhere, "REMOVE"),
		findKeywordIndex(ctx, afterWhere, "MATCH"),
		findMultiWordKeywordIndex(ctx, afterWhere, "OPTIONAL", "MATCH"),
		findKeywordIndex(ctx, afterWhere, "UNWIND"),
		findKeywordIndex(ctx, afterWhere, "CALL"),
		findKeywordIndex(ctx, afterWhere, "RETURN"),
		findKeywordIndex(ctx, afterWhere, "WITH"),
	}
	for _, idx := range clauseStarts {
		if idx > 0 && idx < nextIdx {
			nextIdx = idx
		}
	}
	if nextIdx == len(afterWhere) {
		return "", "", false
	}

	whereExpr = strings.TrimSpace(afterWhere[:nextIdx])
	rest = strings.TrimSpace(afterWhere[nextIdx:])
	if whereExpr == "" || rest == "" {
		return "", "", false
	}
	return whereExpr, rest, true
}

// evalWhereNullGuard evaluates narrow guard expressions used in correlated UNION
// write branches:
//
//	<var> IS NULL
//	<var> IS NOT NULL
//
// Returns (pass, handled). handled=false means expression is outside this narrow
// supported subset and caller should use the generic path.
func evalWhereNullGuard(whereExpr string, vars map[string]interface{}) (pass bool, handled bool) {
	expr := strings.TrimSpace(whereExpr)
	// Accept optional wrapping parentheses.
	for strings.HasPrefix(expr, "(") && cyphertext.FindMatchingDelimiter(expr, 0, '(', ')', cyphertext.OpeningDelimiter) == len(expr)-1 {
		inner := strings.TrimSpace(expr[1 : len(expr)-1])
		if inner == expr {
			break
		}
		expr = inner
	}

	name, present := cyphertext.ScanIdentifier(expr, 0)
	if !present {
		return false, false
	}
	index, unclosed := cyphertext.GapEnd(expr, name.End)
	if unclosed >= 0 {
		return false, false
	}
	next := keywordEndAt(expr, index, "IS")
	if next == index {
		return false, false
	}
	index = next
	index, unclosed = cyphertext.GapEnd(expr, index)
	if unclosed >= 0 {
		return false, false
	}
	isNot := false
	if end := keywordEndAt(expr, index, "NOT"); end > index {
		isNot = true
		index, unclosed = cyphertext.GapEnd(expr, end)
	}
	if unclosed >= 0 {
		return false, false
	}
	next = keywordEndAt(expr, index, "NULL")
	if next == index {
		return false, false
	}
	index = next
	index, unclosed = cyphertext.GapEnd(expr, index)
	if unclosed >= 0 || index != len(expr) {
		return false, false
	}
	value, exists := vars[name.Value]
	isNull := !exists || value == nil

	if isNot {
		return !isNull, true
	}
	return isNull, true
}

// parseTopLevelUnionBranches preserves whether a composition mixes UNION and
// UNION ALL so callers can report the Cypher semantic error rather than
// treating the statement as an unsplittable query.
func parseTopLevelUnionBranches(ctx context.Context, query string) (branches []string, unionAllMode, mixed, ok bool) {
	body := readQueryBody(ctx, query, 0, len(query))
	if body.status == queryBodyDeclined || len(body.branches) < 2 {
		return nil, false, false, false
	}
	unionAllMode = true
	for i, branch := range body.branches {
		branches = append(branches, query[branch.start:branch.end])
		if i > 0 && !branch.unionAll {
			unionAllMode = false
		}
	}
	return branches, unionAllMode, body.status == queryBodyMixedUnion, true
}

func isSimpleIdentifier(s string) bool {
	return cyphertext.IsIdentifier(strings.TrimSpace(strings.Trim(s, "`")))
}

func crossJoinCallResults(left, right *ExecuteResult) *ExecuteResult {
	if left == nil {
		return right
	}
	if right == nil {
		return left
	}

	colMap := make(map[string]struct{}, len(left.Columns))
	for _, col := range left.Columns {
		colMap[col] = struct{}{}
	}
	combinedCols := append([]string{}, left.Columns...)
	innerUniqueIdx := make([]int, 0, len(right.Columns))
	for i, col := range right.Columns {
		if _, exists := colMap[col]; !exists {
			combinedCols = append(combinedCols, col)
			innerUniqueIdx = append(innerUniqueIdx, i)
		}
	}

	rows := make([][]interface{}, 0, util.SafePreallocProduct(len(left.Rows), len(right.Rows)))
	for _, lrow := range left.Rows {
		for _, rrow := range right.Rows {
			joined := append([]interface{}{}, lrow...)
			for _, idx := range innerUniqueIdx {
				if idx >= 0 && idx < len(rrow) {
					joined = append(joined, rrow[idx])
				} else {
					joined = append(joined, nil)
				}
			}
			rows = append(rows, joined)
		}
	}

	return &ExecuteResult{Columns: combinedCols, Rows: rows}
}

// applyResultModifiers applies ORDER BY, LIMIT, SKIP to a result
func (e *StorageExecutor) applyResultModifiers(ctx context.Context, result *ExecuteResult, modifiers string) (*ExecuteResult, error) {
	window, _ := e.clauseWindow(ctx, modifiers, nil)
	return e.applyResultWindow(ctx, result, modifiers, window)
}

// applyResultWindow is applyResultModifiers with the window known.
func (e *StorageExecutor) applyResultWindow(ctx context.Context, result *ExecuteResult, modifiers string, window rowWindow) (*ExecuteResult, error) {
	return e.applyCallResultOrderWindow(ctx, result, orderTermsFor(ctx, modifiers), window.skip, window.limit)
}

func (e *StorageExecutor) applyCallResultOrderWindow(ctx context.Context, result *ExecuteResult, terms []orderByTerm, skip, limit int) (*ExecuteResult, error) {
	if len(terms) == 0 && !slices.ContainsFunc(result.Rows, func(values []interface{}) bool { return len(values) != len(result.Columns) }) {
		result.Rows = sliceRows(result.Rows, skip, limit)
		return result, nil
	}
	rows := make([]pipelineRow, 0, len(result.Rows))
	for _, values := range result.Rows {
		row := make(pipelineRow, len(result.Columns))
		for index, column := range result.Columns {
			if index < len(values) {
				row[column] = values[index]
			} else {
				row[column] = nil
			}
		}
		for _, term := range terms {
			parts := strings.SplitN(term.column, ".", 2)
			if len(parts) != 2 {
				continue
			}
			if value, ok := row[parts[0]].(map[string]interface{}); ok {
				if _, nested := value["properties"].(map[string]interface{}); nested {
					row[term.column] = extractPropertyFromValue(value, parts[1])
				}
			}
		}
		rows = append(rows, row)
	}
	if !e.orderPipelineRows(ctx, rows, terms) {
		if err := getExpressionFailure(ctx); err != nil {
			return nil, err
		}
	}
	rows = sliceRows(rows, skip, limit)
	result.Rows = make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		values := make([]interface{}, len(result.Columns))
		for index, column := range result.Columns {
			values[index] = row[column]
		}
		result.Rows = append(result.Rows, values)
	}
	return result, nil
}

type orderByTerm struct {
	column     string
	descending bool
}

// parseOrderByTerms parses the ORDER BY of a projection's modifiers. Keywords
// inside braces (COLLECT { … ORDER BY … }, map literals) belong to nested
// expressions, never to the projection (#652, #547).
func parseOrderByTerms(ctx context.Context, modifiers string) []orderByTerm {
	orderByIndex := topLevelKeywordIndex(ctx, modifiers, "ORDER BY")
	if orderByIndex < 0 {
		return nil
	}
	return parseOrderByClause(ctx, modifiers[keywordEndAt(modifiers, orderByIndex, "ORDER BY"):])
}

// orderTermsFor returns the statement's reading of the sort items of modifiers,
// which callers only read.
func orderTermsFor(ctx context.Context, modifiers string) []orderByTerm {
	if modifiers == "" {
		return nil
	}
	return clauseAnalysisFor(ctx, clauseAnalysisOrderTerms, modifiers, func(modifiers string) []orderByTerm { return parseOrderByTerms(ctx, modifiers) })
}

// parseOrderByClause parses the sort items that follow ORDER BY. The list ends
// at SKIP / LIMIT, and at the WHERE that may follow ORDER BY in a WITH clause
// (WITH n ORDER BY n.x WHERE n.y > 0): that WHERE filters the sorted rows and
// is not part of the last sort item. A word at the start is the first sort
// item, even one named like those keywords (ORDER BY skip{.a}).
func parseOrderByClause(ctx context.Context, clause string) []orderByTerm {
	clause = strings.TrimSpace(clause)
	end := len(clause)
	keywordAfterFirstItem := func(keyword string) int {
		index := topLevelKeywordIndex(ctx, clause, keyword)
		if index == 0 {
			opts := defaultKeywordScanOpts()
			opts.SkipBraces = true
			index = keywordIndexFrom(ctx, clause, keyword, len(keyword), opts)
		}
		return index
	}
	for _, keyword := range []string{"LIMIT", "SKIP"} {
		if index := keywordAfterFirstItem(keyword); index >= 0 && index < end {
			end = index
		}
	}
	if index := keywordAfterFirstItem("WHERE"); index >= 0 && index < end {
		end = index
	}
	clause = strings.TrimSpace(clause[:end])
	parts := splitTopLevelComma(clause)
	terms := make([]orderByTerm, 0, len(parts))
	for _, part := range parts {
		expression := strings.TrimSpace(part)
		fields := strings.Fields(expression)
		if len(fields) == 0 {
			continue
		}
		term := orderByTerm{column: expression}
		if len(fields) > 1 {
			direction := upperASCII(fields[len(fields)-1])
			switch direction {
			case "DESC", "DESCENDING":
				term.descending = true
				term.column = strings.TrimSpace(expression[:strings.LastIndex(expression, fields[len(fields)-1])])
			case "ASC", "ASCENDING":
				term.column = strings.TrimSpace(expression[:strings.LastIndex(expression, fields[len(fields)-1])])
			}
		}
		terms = append(terms, term)
	}
	return terms
}

// compareValuesForSort compares two values for sorting, returns -1, 0, or 1
// extractPropertyFromValue extracts a named property from a value that may be a node map.
func extractPropertyFromValue(val interface{}, propName string) interface{} {
	property, _ := rowPropertyValue(val, propName)
	return property
}

func compareValuesForSort(a, b interface{}) int {
	if a == nil && b == nil {
		return 0
	}
	if a == nil {
		if cypherValueKindOf(b) == valueKindNull {
			return 0
		}
		return 1
	}
	if b == nil {
		if cypherValueKindOf(a) == valueKindNull {
			return 0
		}
		return -1
	}
	// Native scalar pairs use the same underlying comparison owners without
	// repeating the general temporal, spatial and value-kind classification.
	switch left := a.(type) {
	case int64:
		if right, ok := b.(int64); ok {
			return compareInt64(left, right)
		}
	case string:
		if right, ok := b.(string); ok {
			return compareStrings(left, right)
		}
	}
	if comparison, temporal := compareTemporalOrdering(a, b); temporal {
		return comparison
	}
	if comparison, points := comparePointOrdering(a, b); points {
		return comparison
	}

	aRank := cypherSortRank(a)
	bRank := cypherSortRank(b)
	if aRank != bRank {
		if aRank < bRank {
			return -1
		}
		return 1
	}
	if left, isDuration := asCypherDuration(a); isDuration {
		if right, bothDurations := asCypherDuration(b); bothDurations {
			return compareDurationOrdering(left, right)
		}
	}

	if aList, ok := cypherSortList(a); ok {
		bList, _ := cypherSortList(b)
		for index := 0; index < len(aList) && index < len(bList); index++ {
			if comparison := compareValuesForSort(aList[index], bList[index]); comparison != 0 {
				return comparison
			}
		}
		return compareOrderedInts(len(aList), len(bList))
	}
	if comparison, exact := compareCypherNumbersExactly(a, b); exact {
		return comparison
	}
	if aNumber, ok := strictNumericValue(a); ok {
		bNumber, _ := strictNumericValue(b)
		if math.IsNaN(aNumber) && math.IsNaN(bNumber) {
			return 0
		}
		if aNumber < bNumber {
			return -1
		}
		if aNumber > bNumber {
			return 1
		}
		// -0.0 orders before 0.0 (Neo4j orders floats as Java's
		// Double.compare does), so max picks 0.0 and min -0.0.
		if _, leftFloat := a.(float64); leftFloat && aNumber == 0 {
			if _, rightFloat := b.(float64); rightFloat && math.Signbit(aNumber) != math.Signbit(bNumber) {
				if math.Signbit(aNumber) {
					return -1
				}
				return 1
			}
		}
		return 0
	}
	switch left := a.(type) {
	case CypherVector:
		return compareVectors(left, b.(CypherVector))
	case CypherUUID:
		return compareUUIDs(left, b.(CypherUUID))
	case bool:
		right := b.(bool)
		if left == right {
			return 0
		}
		if !left {
			return -1
		}
		return 1
	}

	if comparison, _, structured := compareCypherStructuredValues(a, b, compareSortableValues); structured {
		return comparison
	}
	sa := fmt.Sprintf("%v", a)
	sb := fmt.Sprintf("%v", b)
	if sa < sb {
		return -1
	} else if sa > sb {
		return 1
	}
	return 0
}

func compareOrderedInts(left, right int) int {
	if left < right {
		return -1
	}
	if left > right {
		return 1
	}
	return 0
}

func parseOrderByModifier(ctx context.Context, modifiers string) (column string, descending bool, ok bool) {
	terms := parseOrderByTerms(ctx, modifiers)
	if len(terms) == 0 {
		return "", false, false
	}
	return terms[0].column, terms[0].descending, terms[0].column != ""
}

// rowWindow is a SKIP and a LIMIT; limit is -1 without one. take is the one
// rule for rows that pass one at a time, sliceRows for a finished list.
type rowWindow struct{ skip, limit int }

// take reports whether the next row is in the window, and whether another one
// can be. A window with limit 0 takes no row and is not asked.
func (w *rowWindow) take() (in, more bool) {
	if w.leaveOut() {
		return false, true
	}
	if w.limit < 0 {
		return true, true
	}
	w.limit--
	return true, w.limit > 0
}

// leaveOut reports whether SKIP leaves the next row out.
func (w *rowWindow) leaveOut() bool {
	if w.skip == 0 {
		return false
	}
	w.skip--
	return true
}

// clauseWindow is the one evaluation of the SKIP and LIMIT in clause, a RETURN
// or WITH or its modifiers; rows are the rows a WITH's expressions may read. ok
// is false when one is there without a usable value, which then counts as
// absent. A volatile value (rand()) differs at each evaluation, so a run of the
// clause evaluates it once and keeps it.
func (e *StorageExecutor) clauseWindow(ctx context.Context, clause string, rows []pipelineRow) (window rowWindow, ok bool) {
	window, ok = rowWindow{limit: -1}, true
	if clause == "" {
		return window, true
	}
	read := func(keyword string, into *int) {
		expression := pipelinePaginationExpression(ctx, clause, keyword)
		if expression == "" {
			return
		}
		value, err := strconv.Atoi(expression)
		valid := err == nil
		if !valid {
			value, valid = e.evaluatePipelinePagination(ctx, keyword, expression, rows)
		}
		if valid && value >= 0 {
			*into = value
		} else {
			ok = false
		}
	}
	read("SKIP", &window.skip)
	read("LIMIT", &window.limit)
	return window, ok
}

// prefix is how many rows the window needs, counted from the first one: the skipped ones
// too, and none for a LIMIT of 0. Without a LIMIT it is not known.
func (w rowWindow) prefix() rowBound {
	if w.limit == 0 {
		return atMost(0)
	}
	if rows, fits := util.SafeIntAdd(w.skip, w.limit); fits && w.limit > 0 {
		return atMost(rows)
	}
	return rowBound{}
}

// rowBound is how many rows are asked for at most, for a read that ends when it has them.
// The zero value means that it is not known: every row may be needed. A known bound of 0
// asks for none.
type rowBound struct {
	known bool
	rows  int
}

func atMost(rows int) rowBound { return rowBound{known: true, rows: rows} }

// none reports that no row is asked for, so that nothing has to be read.
func (b rowBound) none() bool { return b.known && b.rows <= 0 }

// metBy reports that rows are enough.
func (b rowBound) metBy(rows int) bool { return b.known && rows >= b.rows }

// window is the window that gives the rows asked for and ends the source behind them.
func (b rowBound) window() rowWindow {
	if b.known {
		return rowWindow{limit: max(0, b.rows)}
	}
	return rowWindow{limit: -1}
}

// of is how many of rows are asked for.
func (b rowBound) of(rows int) int {
	if b.known && b.rows < rows {
		return max(0, b.rows)
	}
	return rows
}

// source is input with only the window's rows. It stops input after the last.
func (w rowWindow) source(input pipelineRowSource) pipelineRowSource {
	if w == (rowWindow{limit: -1}) {
		return input
	}
	return func(yield func(pipelineRow) bool) bool {
		if w.limit == 0 {
			return true
		}
		window, full := w, false
		return input(func(row pipelineRow) bool {
			in, more := window.take()
			if !in {
				return true
			}
			if !yield(row) {
				return false
			}
			full = !more
			return more
		}) || full
	}
}

// openReturnWindow evaluates the window of plan's RETURN for this run, unless
// known has it, and keeps it in the plan it returns. Without ORDER BY, DISTINCT
// and aggregation, or when ordered says that the rows arrive in the clause's
// order, it applies the window to the RETURN's input, rows or source: no row
// outside of it is projected, so none of them can fail the statement.
func (e *StorageExecutor) openReturnWindow(ctx context.Context, plan *returnProjectionPlan, known *rowWindow, ordered bool, rows []pipelineRow, source pipelineRowSource) (*returnProjectionPlan, []pipelineRow, pipelineRowSource) {
	if !plan.valid || plan.modifiers == "" || plan.window != nil {
		return plan, rows, source
	}
	opened := *plan
	if opened.window = known; known == nil {
		window, _ := e.clauseWindow(ctx, plan.modifiers, nil)
		opened.window = &window
	}
	follows := !ordered && plan.windowFollowsProjection(ctx)
	if follows && !plan.asksForNothing(ctx, *opened.window) {
		return &opened, rows, source
	}
	if rows != nil {
		rows = sliceRows(rows, opened.window.skip, opened.window.limit)
	}
	if source != nil {
		source = opened.window.source(source)
	}
	if !follows {
		opened.modifiers = ""
	}
	return &opened, rows, source
}

func findColumnIndexByName(cols []string, name string) int {
	for i, col := range cols {
		if col == name {
			return i
		}
	}
	return -1
}

type rowRefForOrder struct {
	row []interface{}
	idx int
}

func compareRowRefsForOrder(a, b rowRefForOrder, colIdx int, descending bool) int {
	var av, bv interface{}
	if colIdx >= 0 && colIdx < len(a.row) {
		av = a.row[colIdx]
	}
	if colIdx >= 0 && colIdx < len(b.row) {
		bv = b.row[colIdx]
	}
	cmp := compareValuesForSort(av, bv)
	if descending {
		cmp = -cmp
	}
	if cmp != 0 {
		return cmp
	}
	// Stable tie-breaker by original position.
	if a.idx < b.idx {
		return -1
	}
	if a.idx > b.idx {
		return 1
	}
	return 0
}

type topKRowsHeap struct {
	items      []rowRefForOrder
	colIdx     int
	descending bool
}

func (h topKRowsHeap) Len() int { return len(h.items) }
func (h topKRowsHeap) Less(i, j int) bool {
	// Keep worst row at heap top.
	return compareRowRefsForOrder(h.items[i], h.items[j], h.colIdx, h.descending) > 0
}
func (h topKRowsHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *topKRowsHeap) Push(x interface{}) {
	h.items = append(h.items, x.(rowRefForOrder))
}
func (h *topKRowsHeap) Pop() interface{} {
	n := len(h.items)
	it := h.items[n-1]
	h.items = h.items[:n-1]
	return it
}

func selectTopKRowsForOrder(rows [][]interface{}, colIdx int, descending bool, k int) [][]interface{} {
	if k <= 0 || len(rows) == 0 {
		return [][]interface{}{}
	}
	if k >= len(rows) {
		out := make([][]interface{}, len(rows))
		copy(out, rows)
		sort.SliceStable(out, func(i, j int) bool {
			ri := rowRefForOrder{row: out[i], idx: i}
			rj := rowRefForOrder{row: out[j], idx: j}
			return compareRowRefsForOrder(ri, rj, colIdx, descending) < 0
		})
		return out
	}

	h := &topKRowsHeap{
		items:      make([]rowRefForOrder, 0, k),
		colIdx:     colIdx,
		descending: descending,
	}
	for i, row := range rows {
		ref := rowRefForOrder{row: row, idx: i}
		if h.Len() < k {
			heap.Push(h, ref)
			continue
		}
		// Replace current worst when new row is better.
		if compareRowRefsForOrder(ref, h.items[0], colIdx, descending) < 0 {
			h.items[0] = ref
			heap.Fix(h, 0)
		}
	}

	selected := make([]rowRefForOrder, len(h.items))
	copy(selected, h.items)
	sort.SliceStable(selected, func(i, j int) bool {
		return compareRowRefsForOrder(selected[i], selected[j], colIdx, descending) < 0
	})

	out := make([][]interface{}, 0, len(selected))
	for _, it := range selected {
		out = append(out, it.row)
	}
	return out
}

// Patterns compiled once (#591).
var (
	// callPropertyAccessPattern is a variable.property reference in a CALL.
	callPropertyAccessPattern = regexp.MustCompile(`(\w+)\.(\w+)`)
)
