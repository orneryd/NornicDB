package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
)

var validatedStaticMapTexts = newBoundedCache[statementTextKey, struct{}](4096, statementTextShardIndex)

// validateStaticMapKeys rejects malformed symbolic map keys before either
// parser frontend or executor can normalize them. Braces without a top-level
// key/value separator are ignored because they may delimit a subquery. It is
// also the one owner of the map literal / map projection boundary: a brace a
// variable precedes is a projection, whose entries include a bare variable
// selector, and an empty entry is malformed in either shape.
func validateStaticMapKeys(ctx context.Context, query string) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := statementTextKey{source: query, cypher25: cypherVersionFromContext(ctx) == "25"}
	if _, found := validatedStaticMapTexts.get(key); found {
		return nil
	}
	// Map-key grammar is text-only. Cache only successful, complete checks;
	// property values and runtime parameter validation still run per statement.
	defer func() {
		if err == nil && ctx.Err() == nil {
			validatedStaticMapTexts.put(key, struct{}{})
		}
	}()

	upper := upperASCII(strings.TrimSpace(query))
	if strings.HasPrefix(upper, "CREATE ") && strings.Contains(upper, "INDEX") && findKeywordIndex(ctx, query, "OPTIONS") >= 0 {
		return nil
	}
	if strings.HasPrefix(upper, "CREATE CONSTRAINT") &&
		findKeywordIndex(ctx, query, "REQUIRE") >= 0 {
		return nil
	}
	// braceAfterVariable reports whether the brace at braceIndex immediately
	// follows a variable reference: the boundary between a map literal and a
	// map projection. The predecessor is the shared lexical owner's last live
	// token, so a comment gap (n /*c*/ {…}) still follows its variable, while a
	// clause keyword (RETURN {…}) or a property qualifier (a.b{…}) introduces a
	// literal.
	braceAfterVariable := func(braceIndex int) bool {
		end, quotedStart := expressionPredecessor(query, braceIndex)
		if end < 0 {
			return false
		}
		start := end
		switch {
		case quotedStart >= 0 && isCypherBacktickByte(query[quotedStart]):
			// An escaped variable name is one reference (`a b`{.k}).
			start = quotedStart
		case cyphertext.NamePartAt(query, end):
			for start > 0 && cyphertext.NamePartAt(query, start-1) {
				start--
			}
			name := query[start : end+1]
			if !cyphertext.IsIdentifier(name) || isCypherKeyword(name) {
				return false
			}
		default:
			return false
		}
		// A qualified name is a property access, not the projected variable.
		before, _ := expressionPredecessor(query, start)
		return !isPropertyDotAt(query, before)
	}
	var patternContext *mapPatternContext
	// Carry the predecessor through this lexical pass. Re-reading from byte
	// zero for each brace makes a flat list of ordinary maps quadratic.
	lastLive := -1
	for index := 0; index < len(query); index++ {
		if isCypherQuoteByte(query[index]) {
			index = skipCypherQuotedText(query, index, query[index]) - 1
			lastLive = index
			continue
		}
		if query[index] == '/' {
			if end := queryCommentEnd(query, index); end >= 0 {
				index = end - 1
				continue
			}
		}
		if size := queryWhitespaceAt(query, index); size > 0 {
			index += size - 1
			continue
		}
		previous := lastLive
		lastLive = index
		if query[index] != '{' {
			continue
		}
		if subqueryExpressionAfterLiveByte(query, index, previous) {
			// Validate in the nearest statement scope: an outer RETURN must
			// not turn a nested MATCH property map into a map projection.
			if close := cyphertext.FindMatchingDelimiter(query, index, '{', '}', cyphertext.OpeningDelimiter); close >= 0 {
				if err := validateStaticMapKeys(ctx, query[index+1:close]); err != nil {
					return err
				}
				index = close
				lastLive = close
			}
			continue
		}
		// A {m,n} after a parenthesised path quantifies it
		// ((a)-[r]-(b)){1,6}; it is not a map.
		if quantifiedGroupQuantifierAt(query, index) {
			continue
		}
		close := cyphertext.FindMatchingDelimiter(query, index, '{', '}', cyphertext.OpeningDelimiter)
		if close < 0 {
			continue
		}
		parts := splitTopLevelCommaKeepEmpty(query[index+1 : close])
		mapLiteral := false
		for _, part := range parts {
			if findTopLevelMapKeyValueSeparator(part) >= 0 {
				mapLiteral = true
			}
		}
		// A map projection (variable{…}) is the boundary that admits a bare
		// variable selector (n{.*, score}); a pattern's property map is a
		// literal even after its variable.
		projection := braceAfterVariable(index)
		if projection {
			if patternContext == nil {
				patternContext = newMapPatternContext(query)
			}
			projection = !patternContext.insidePatternDelimiter(ctx, query, index) || inProjectionClause(ctx, query, index)
		}
		// An empty entry is malformed in every entry list: a map literal ({,},
		// {a: 1,}), a map projection (n{,}) and a comma-only body alike, so it is
		// rejected before any reader folds the entries. A quantifier's {m,} is
		// not an entry list; it holds a bound.
		if mapLiteral || projection || commaOnlyEntryList(parts) {
			for _, part := range parts {
				if strings.TrimSpace(part) == "" {
					return newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "map entries cannot be empty")
				}
			}
		}
		if !mapLiteral {
			if strings.TrimSpace(query[index+1:close]) == "" {
				continue
			}
			if patternContext == nil {
				patternContext = newMapPatternContext(query)
			}
			if patternContext.insidePatternDelimiter(ctx, query, index) && !inProjectionClause(ctx, query, index) {
				return newSemanticError(
					"Neo.ClientError.Statement.SyntaxError",
					"UnexpectedSyntax",
					"pattern property maps require key-value entries",
				)
			}
			continue
		}
		// A bare name is a map projection's variable selector (n{.*, score,
		// active: true}); a map literal's entries are all key-value pairs.
		for _, part := range parts {
			trimmedPart := strings.TrimSpace(part)
			if _, selector := mapProjectionPropertySelector(trimmedPart); trimmedPart == ".*" || (strings.HasPrefix(trimmedPart, ".") && selector) {
				continue
			}
			separator := findTopLevelMapKeyValueSeparator(part)
			if separator > 0 {
				if !validMapLiteralKey(strings.TrimSpace(part[:separator])) {
					return newSemanticError(
						"Neo.ClientError.Statement.SyntaxError",
						"UnexpectedSyntax",
						"map literal keys must be valid symbolic names",
					)
				}
				continue
			}
			if projection && (cyphertext.IsIdentifier(trimmedPart) || isBacktickQuotedName(trimmedPart)) {
				continue
			}
			return newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"UnexpectedSyntax",
				"map literal keys must be valid symbolic names",
			)
		}
	}
	return nil
}

// precedingSubqueryExpressionKeyword reports whether the '{' at braceIndex
// opens a brace-bodied subquery expression (EXISTS {, COUNT {, COLLECT {, or
// CALL {) rather than a node/relationship pattern property map. It finds the lexical
// predecessor outside whitespace/comments and matches its identifier
// case-insensitively against the subquery-introducing keywords the grammar
// allows before a bare '{'.
//
// A plain word match is not enough: "count", "exists", "collect", and
// "call" are also legal node-pattern variable names, label/type names, and
// map keys, e.g. `MATCH (count {bad})`, `MATCH (n:Count {bad})`, or
// `{call: 1}`. Two further checks narrow the match to genuine
// subquery-expression position:
//
//  1. The keyword must not itself be a quoted or typed identifier: a word
//     immediately preceded (after whitespace) by ':' is a label/type name,
//     and one preceded by '`' is a backtick-quoted identifier. Both are
//     rejected outright regardless of what follows the brace.
//  2. The brace body must start like a subquery clause -- MATCH, OPTIONAL,
//     CALL, WITH, UNWIND, RETURN, or a bare pattern element '(' -- which a
//     genuine pattern property map's key/value body never does. This is
//     what distinguishes `(EXISTS { MATCH ... })` (a grouped subquery
//     expression, keyword also preceded by '(') from `(count {bad})` (a
//     node pattern, invalid property map).
func precedingSubqueryExpressionKeyword(query string, braceIndex int) bool {
	scanner := newSubqueryBraceScanner(query, 0)
	return scanner.at(braceIndex)
}

// subqueryExpressionAfterLiveByte shares the same classification with callers
// that already know the last live byte from a forward lexical pass.
func subqueryExpressionAfterLiveByte(query string, braceIndex, index int) bool {
	// CALL (a, b) { … }: step back over the import list to the CALL.
	if index >= 0 && query[index] == ')' {
		depth := 0
		for ; index >= 0; index-- {
			if query[index] == ')' {
				depth++
			} else if query[index] == '(' {
				depth--
				if depth == 0 {
					break
				}
			}
		}
		if index < 0 {
			return false
		}
		index--
		for index >= 0 && cyphertext.IsWhitespaceAt(query, index) {
			index--
		}
		wordEnd := index + 1
		for index >= 0 && cyphertext.NamePartAt(query, index) {
			index--
		}
		return strings.EqualFold(query[index+1:wordEnd], "CALL")
	}
	end := index + 1
	for index >= 0 && cyphertext.NamePartAt(query, index) {
		index--
	}
	start := index + 1
	if start >= end {
		return false
	}
	return subqueryExpressionKeywordBeforeBrace(query, start, end, braceIndex)
}

// subqueryExpressionKeywordBeforeBrace validates a known keyword token and its
// brace without rescanning its prefix when the forward reader already found it.
func subqueryExpressionKeywordBeforeBrace(query string, start, end, braceIndex int) bool {
	if !queryBodyContainerKeyword(query[start:end]) {
		return false
	}
	precedingToken := start - 1
	for precedingToken >= 0 && cyphertext.IsWhitespaceAt(query, precedingToken) {
		precedingToken--
	}
	if precedingToken >= 0 {
		if isCypherBacktickByte(query[precedingToken]) {
			// Backtick-quoted identifier (`count` {bad}), never the keyword.
			return false
		}
		switch query[precedingToken] {
		case ':':
			// Label/type name (`:Count {bad}`), unless the colon separates
			// a map key from its value ({k: COUNT { … }}).
			if !colonIsMapKeySeparator(query, precedingToken) {
				return false
			}
		}
	}
	return subqueryBraceBodyStartsLikeClause(query, braceIndex)
}

// subqueryBraceBodyStartsLikeClause distinguishes a subquery's opening clause
// from an identically named map-projection selector. A selector ends at a comma
// or closing brace; a clause requires a following body. Standalone ordering and
// pagination also open valid expression subqueries and must reach normalization.
func subqueryBraceBodyStartsLikeClause(query string, braceIndex int) bool {
	index := braceIndex + 1
	for index < len(query) {
		if cyphertext.IsWhitespaceAt(query, index) {
			index++
			continue
		}
		if query[index] == '/' {
			if end := queryCommentEnd(query, index); end > index {
				index = end
				continue
			}
		}
		break
	}
	if index >= len(query) {
		return false
	}
	if startsPattern(query[index:]) {
		return true
	}
	start := index
	index = cyphertext.NamePartEnd(query, index)
	if index == start {
		return false
	}
	// A clause keyword can name a map key or a standalone projection selector.
	if next := queryGapEnd(query, index); next < len(query) && (query[next] == ':' || query[next] == ',' || query[next] == '}') {
		return false
	}

	// Any clause opens a body, an update clause too: EXISTS { CREATE () } is
	// a body Neo4j rejects for its update, not a map.
	switch upperASCII(query[start:index]) {
	case "MATCH", "OPTIONAL", "CALL", "WITH", "UNWIND", "RETURN", "ORDER", "LIMIT", "SKIP", "OFFSET",
		"CREATE", "MERGE", "DELETE", "DETACH", "NODETACH", "SET", "REMOVE", "FOREACH", "USE", "LET", "FILTER", "FINISH", "LOAD":
		return true
	default:
		return false
	}
}

// inProjectionClause reports whether position lies in a RETURN, WITH, UNWIND
// or SET clause, where parentheses group an expression, such as a map
// projection (n {.k}).k, rather than delimit a node pattern.
func inProjectionClause(ctx context.Context, query string, position int) bool {

	switch mapClauseBefore(ctx, query[:position]) {
	case "RETURN", "WITH", "UNWIND", "SET":
		return true
	}
	return false
}

// commaOnlyEntryList reports whether a brace group's body holds only top-level
// commas: every entry is empty. Such a body is no quantifier bound and no map
// or projection entry list.
func commaOnlyEntryList(parts []string) bool {
	if len(parts) < 2 {
		return false
	}
	for _, part := range parts {
		if strings.TrimSpace(part) != "" {
			return false
		}
	}
	return true
}

func validMapLiteralKey(key string) bool {
	if _, ok := isOneSymbolicName(key); ok {
		return true
	}
	return isWholeCypherQuotedString(key)
}

func undefinedStandaloneMapValue(expression string) string {
	inner, mapLiteral := stripEnclosingRowDelimiter(strings.TrimSpace(expression), '{', '}')
	if !mapLiteral {
		return ""
	}
	for _, part := range splitTopLevelComma(inner) {
		separator := findTopLevelMapKeyValueSeparator(part)
		if separator <= 0 {
			continue
		}
		value := strings.TrimSpace(part[separator+1:])
		if cyphertext.IsIdentifier(value) && !strings.EqualFold(value, "null") &&
			!strings.EqualFold(value, "true") && !strings.EqualFold(value, "false") {
			return value
		}
		if nested := undefinedStandaloneMapValue(value); nested != "" {
			return nested
		}
	}
	return ""
}

// colonIsMapKeySeparator reports whether the ':' at colon follows a map key
// ({key: …} or {…, key: …}) rather than a variable or label in a pattern.
func colonIsMapKeySeparator(query string, colon int) bool {
	if colon <= 0 || colon > len(query) {
		return false
	}
	// Test every possible entry boundary. Delimiter-looking bytes inside
	// strings, comments or quoted names cannot win: the shared symbolic-name
	// reader must consume the complete candidate between boundary and colon.
	for boundary := colon - 1; boundary >= 0; boundary-- {
		if query[boundary] != '{' && query[boundary] != ',' {
			continue
		}
		candidate := strings.TrimSpace(StripComments(query[boundary+1 : colon]))
		if _, ok := isOneSymbolicName(candidate); ok {
			return true
		}
	}
	return false
}

// subqueryBraceScanner retains lexical progress across increasing brace offsets.
// Each query byte is read once even when a statement contains many plain maps.
type subqueryBraceScanner struct {
	query              string
	position, lastLive int
}

func newSubqueryBraceScanner(query string, start int) subqueryBraceScanner {
	return subqueryBraceScanner{query: query, position: start, lastLive: start - 1}
}

func (scanner *subqueryBraceScanner) at(brace int) bool {
	if brace < 0 || brace >= len(scanner.query) || scanner.query[brace] != '{' {
		return false
	}
	for scanner.position < brace {
		i := scanner.position
		c := scanner.query[i]
		if isCypherQuoteByte(c) {
			scanner.position = skipCypherQuotedText(scanner.query, i, c)
			scanner.lastLive = scanner.position - 1
			continue
		}
		if c == '/' {
			if end := queryCommentEnd(scanner.query, i); end > i {
				scanner.position = end
				continue
			}
		}
		if size := queryWhitespaceAt(scanner.query, i); size > 0 {
			scanner.position += size
			continue
		}
		scanner.lastLive = i
		scanner.position++
	}
	return scanner.position == brace && subqueryExpressionAfterLiveByte(scanner.query, brace, scanner.lastLive)
}
