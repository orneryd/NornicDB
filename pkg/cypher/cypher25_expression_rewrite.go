package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Cypher 25 expression forms (Neo4j 2025.06 to 2026.02), as expressions
// every evaluator already reads, rewritten once where a statement enters the
// executor:
//
//   - RETURN ALL / WITH ALL: the default projection, written out (as
//     DISTINCT's opposite); the ALL is dropped. RETURN all(x IN l WHERE p)
//     is still the list predicate;
//   - s"text {expr} text": the parts joined with +, each {expr} converted as
//     Neo4j converts an interpolated value (interpolatedValue); null in, null
//     out; \{ is a brace;
//   - {k: v IN map [WHERE p] | key: value}: a map built from each entry, as
//     __nornic_map_from_pairs over nested list comprehensions that bind k
//     and v (an internal function, so the form doesn't depend on APOC);
//   - RETURN / WITH … GROUP BY keys: the grouping it names (groupByEdits).
//
// Each pass's edits are kept (queryRewrite), so columns and messages show the
// client's text.

func init() {
	cypherfn.Register(interpolateFunction, fnInterpolate, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register(mapFromPairsFunction, fnMapFromPairs, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
}

// interpolateFunction converts an interpolated value to its text.
const interpolateFunction = "__nornic_interpolate"

// mapFromPairsFunction builds a map comprehension's map from its [key,
// value] pairs.
const mapFromPairsFunction = "__nornic_map_from_pairs"

// desugarCypher25Expressions rewrites the forms above in turn and returns
// the result with each pass's rewrite, in order (restore them in reverse).
// cypher25 is the statement's version, which decides where RETURN ALL
// begins (projectionAllEdits).
func desugarCypher25Expressions(ctx context.Context, query string, cypher25 bool) (string, []*queryRewrite, error) {
	return desugarExpressionPasses(ctx, query, cypher25, true)
}

func desugarExpressionPasses(ctx context.Context, query string, cypher25, lowerInterpolation bool) (string, []*queryRewrite, error) {
	var rewrites []*queryRewrite
	projectionAll := func(query string) ([]labelRewriteEdit, error) { return projectionAllEdits(ctx, query, cypher25) }
	passes := []func(string) ([]labelRewriteEdit, error){interpolationEdits, func(text string) ([]labelRewriteEdit, error) { return mapComprehensionEdits(ctx, text) }, projectionAll, func(query string) ([]labelRewriteEdit, error) { return groupByEdits(ctx, query) }}
	if !lowerInterpolation {
		passes = passes[1:]
	}
	for _, pass := range passes {
		edits, err := pass(query)
		if err != nil {
			return query, nil, err
		}
		if len(edits) == 0 {
			continue
		}
		var rewrite *queryRewrite
		query, rewrite = applyLabelRewriteEdits(query, edits, true)
		rewrites = append(rewrites, rewrite)
	}
	return query, rewrites, nil
}

func desugarInterpolation(ctx context.Context, query string) (string, *queryRewrite, error) {
	edits, err := interpolationEdits(query)
	if err != nil || len(edits) == 0 {
		return query, nil, err
	}
	// Fabric keeps the original string for routing. Its expressions were
	// opaque to the later passes, so run those passes on just the newly
	// exposed text and keep one source mapping for the whole string.
	for i := range edits {
		expanded, _, err := desugarExpressionPasses(ctx, edits[i].text, cypherVersionFromContext(ctx) == "25", false)
		if err != nil {
			return query, nil, err
		}
		edits[i].text = expanded
	}
	lowered, rewrite := applyLabelRewriteEdits(query, edits, true)
	return lowered, rewrite, nil
}

// projectionAllEdits drops the ALL of RETURN ALL and WITH ALL; a DISTINCT
// after it is a variable, so an expression right after that DISTINCT is
// Neo4j's "Invalid input" (RETURN ALL DISTINCT g). In a Cypher 25 statement
// a sign or a list right after ALL, spaced or not, starts the projected
// expression (RETURN all + 1 is RETURN ALL +1, all[0] is ALL [0]), as in
// Neo4j 2026.09; a Cypher 5 statement reads them as the variable all
// (Neo4j 5.26).
func projectionAllEdits(ctx context.Context, query string, cypher25 bool) ([]labelRewriteEdit, error) {
	if indexASCIIFold(query, "all") < 0 {
		return nil, nil
	}
	var edits []labelRewriteEdit
	var err error
	forEachQueryWord(query, func(start, end int) {
		word := query[start:end]
		if err != nil {
			return
		}
		if !strings.EqualFold(word, "RETURN") && !strings.EqualFold(word, "WITH") {
			return
		}
		if strings.EqualFold(word, "WITH") && precededByWord(query, start, "STARTS", "ENDS") {
			return
		}
		all := skipASCIISpaces(query, end, len(query))
		if all == end || !matchKeywordAt(query, all, "ALL") {
			return
		}
		next := skipASCIISpaces(query, all+3, len(query))
		if next >= len(query) {
			return
		}
		// In Cypher 5, a complete binding clause ends WITH's all projection.
		// Cypher 25 retains its ALL modifier before keyword-shaped subscripts.
		if !cypher25 && equalFoldASCII(word, "WITH") {
			if _, clause := splitUnwindBody(ctx, query[next:]); clause {
				return
			}
		}
		signOrList := cypher25 && strings.IndexByte("+-[", query[next]) >= 0
		if !signOrList && (next == all+3 || !startsProjectedExpression(query, next)) {
			return
		}
		if query[next] == '(' {
			if close := findMatchingParen(query, next); close > 0 {
				if _, _, _, _, comprehension := parseListComprehension(query[next+1:close], nil); comprehension {
					return // all(x IN list WHERE …), the list predicate
				}
			}
		}
		// After ALL, DISTINCT is a name (RETURN ALL distinct AS v), as in
		// Neo4j: it stays one, quoted.
		if matchKeywordAt(query, next, "DISTINCT") {
			distinctEnd := next + len("DISTINCT")
			if after := skipASCIISpaces(query, distinctEnd, len(query)); after > distinctEnd && after < len(query) && startsOperand(query, after) &&
				startsProjectedExpression(query, after) && !startsWithClauseKeyword(query[after:]) && !matchKeywordAt(query, after, "GROUP") {
				token := strings.Fields(query[after:])[0]
				if identifierEnd, identifier := cyphertext.ScanIdentifier(query, after); identifier {
					token = query[after:identifierEnd.End]
				}
				err = localizedStatusError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", localization.CypherCoreInvalidInput(token))
				return
			}
			edits = append(edits, labelRewriteEdit{start: all, end: distinctEnd, text: "`" + query[next:distinctEnd] + "`"})
			return
		}
		edits = append(edits, labelRewriteEdit{start: all, end: next, text: ""})
	})
	return edits, err
}

// startsOperand reports whether an operand (a name, a number, a string or a
// parameter) starts with c.
func startsOperand(query string, at int) bool {
	c := query[at]
	return cyphertext.NameStartAt(query, at) || isDigitByte(c) || isCypherQuoteByte(c) || c == '$'
}

// startsProjectedExpression reports whether an expression, rather than a
// keyword that would make ALL a variable (RETURN all AS x, RETURN all ORDER
// BY …), starts at query[at].
func startsProjectedExpression(query string, at int) bool {
	if startsWithClauseAfterName(query[at:]) {
		return false
	}
	if strings.IndexByte(",;)}=<>+-*/%^.[|", query[at]) >= 0 {
		return false
	}
	for _, keyword := range []string{"AS", "ORDER", "SKIP", "LIMIT", "WHERE", "UNION", "AND", "OR", "XOR", "IS", "IN", "CONTAINS", "STARTS", "ENDS"} {
		if matchKeywordAt(query, at, keyword) {
			return false
		}
	}
	return true
}

// precededByWord reports whether one of words ends right before the
// whitespace before query[start].
func precededByWord(query string, start int, words ...string) bool {
	end := skipBackSpaces(query, start)
	for _, word := range words {
		if end >= len(word) && strings.EqualFold(query[end-len(word):end], word) && (end == len(word) || !cyphertext.NamePartAt(query, end-len(word)-1)) {
			return true
		}
	}
	return false
}

// forEachQueryWord calls visit with each word outside quotes and comments.
func forEachQueryWord(query string, visit func(start, end int)) {
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case isCypherQuoteByte(c):
			i = skipCypherQuotedText(query, i, c) - 1
		case c == '/':
			if end := queryCommentEnd(query, i); end >= 0 {
				i = end - 1
			}
		case cyphertext.NamePartAt(query, i) && !isDigitByte(c):
			if i > 0 && (cyphertext.NamePartAt(query, i-1) || query[i-1] == '$') {
				continue
			}
			j := i
			j = cyphertext.NamePartEnd(query, j)
			visit(i, j)
			i = j - 1
		}
	}
}

// interpolationEdits rewrites each s"…" / s'…' string as the concatenation
// of its parts.
func interpolationEdits(query string) ([]labelRewriteEdit, error) {
	var edits []labelRewriteEdit
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case isCypherBacktickByte(c):
			i = skipCypherQuotedText(query, i, c) - 1
		case isCypherStringQuoteByte(c):
			if cyphertext.IsInterpolationQuote(query, i) {
				text, end, err := interpolatedStringText(query, i)
				if err != nil {
					return nil, err
				}
				edits = append(edits, labelRewriteEdit{start: i - 1, end: end, text: text})
				i = end - 1
				continue
			}
			i = skipCypherQuotedText(query, i, c) - 1
		case c == '/':
			if end := queryCommentEnd(query, i); end >= 0 {
				i = end - 1
			}
		}
	}
	return edits, nil
}

// interpolatedStringText reads the interpolated string whose quote is at
// query[open]: the expression it stands for and the index after it.
func interpolatedStringText(query string, open int) (string, int, error) {
	delimiter := query[open]
	end, closed := cyphertext.ScanQueryQuotedText(query, open)
	var out, literal strings.Builder
	parts := 0
	flush := func() {
		if parts > 0 {
			out.WriteString(" + ")
		}
		out.WriteByte(delimiter)
		out.WriteString(literal.String())
		out.WriteByte(delimiter)
		literal.Reset()
		parts++
	}
	syntaxError := func(message localization.Message) (string, int, error) {
		return "", 0, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidSyntax", message)
	}
	if !closed {
		return syntaxError(localization.CypherCoreInvalidInput(string(delimiter)))
	}
	for i := open + 1; i < end-1; i++ {
		c := query[i]
		switch {
		case c == '\\' && i+1 < len(query):
			if query[i+1] == '{' || query[i+1] == '}' {
				literal.WriteByte(query[i+1])
			} else {
				literal.WriteString(query[i : i+2])
			}
			i++
		case c == '}':
			return syntaxError(localization.CypherCoreInvalidInput("}"))
		case c == '{':
			close := cyphertext.FindMatchingDelimiter(query, i, '{', '}', cyphertext.OpeningDelimiter)
			if close < 0 {
				return syntaxError(localization.CypherCoreInvalidInput("{"))
			}
			expression := strings.TrimSpace(query[i+1 : close])
			if expression == "" {
				return syntaxError(localization.CypherCoreInvalidInputExpectedExpression("}"))
			}
			// An interpolated string inside the expression.
			edits, err := interpolationEdits(expression)
			if err != nil {
				return "", 0, err
			}
			if len(edits) > 0 {
				expression, _ = applyLabelRewriteEdits(expression, edits, true)
			}
			flush()
			out.WriteString(" + " + interpolateFunction + "(" + expression + ")")
			i = close
		default:
			literal.WriteByte(c)
		}
	}
	if parts == 0 || literal.Len() > 0 {
		flush()
	}
	return "(" + out.String() + ")", end, nil
}

// fnInterpolate is an interpolated value as text: a string, boolean, number,
// temporal value or duration as toString writes it; null for null; any other
// value is Neo4j's TypeError.
func fnInterpolate(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	values, err := evalArgs(ctx, args)
	if err != nil || len(values) != 1 || values[0] == nil {
		return nil, err
	}
	switch values[0].(type) {
	case []interface{}, map[string]interface{}, *storage.Node, *storage.Edge, CypherPoint, *CypherPoint:
	default:
		if text, ok := convertToStringOrNull(values[0]).(string); ok {
			return text, nil
		}
	}
	return nil, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
		localization.CypherCoreInterpolationWrongType(valueTypeOf(values[0]).render(true)))
}

// fnMapFromPairs is the map a map comprehension builds from its [key, value]
// pairs, as Neo4j does: a later key replaces an earlier one, a null value is
// kept, and a key that isn't a string is a TypeError.
func fnMapFromPairs(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	values, err := evalArgs(ctx, args)
	if err != nil || len(values) != 1 || values[0] == nil {
		return nil, err
	}
	pairs, _ := toInterfaceSlice(values[0])
	result := make(map[string]interface{}, len(pairs))
	for _, item := range pairs {
		pair, _ := toInterfaceSlice(item)
		if len(pair) != 2 {
			continue
		}
		key, isString := pair[0].(string)
		if !isString {
			return nil, localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
				localization.CypherCoreMapComprehensionKeyNotString(valueTypeOf(pair[0]).render(true)))
		}
		result[key] = pair[1]
	}
	return result, nil
}

// mapComprehensionEdits rewrites each {k: v IN map [WHERE p] | key: value}.
func mapComprehensionEdits(ctx context.Context, query string) ([]labelRewriteEdit, error) {
	if !strings.Contains(query, "|") {
		return nil, nil
	}
	var edits []labelRewriteEdit
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case isCypherQuoteByte(c):
			i = skipCypherQuotedText(query, i, c) - 1
		case c == '{':
			close := cyphertext.FindMatchingDelimiter(query, i, '{', '}', cyphertext.OpeningDelimiter)
			if close < 0 {
				return edits, nil
			}
			if text, ok := mapComprehensionText(ctx, query[i+1:close]); ok {
				edits = append(edits, labelRewriteEdit{start: i, end: close + 1, text: text})
				i = close
			}
		}
	}
	return edits, nil
}

// mapComprehensionText is the expression a map comprehension's body (the
// text between its braces) stands for; ok is false when body isn't one. A
// map comprehension inside its parts is rewritten too. Each key binds k, and
// a one-item comprehension over its value binds v:
//
//	__nornic_map_from_pairs([k IN keys(m) WHERE any(v IN [m[k]] WHERE p) |
//	    [v IN [m[k]] | [key, value]][0]])
func mapComprehensionText(ctx context.Context, body string) (string, bool) {
	key, ok := cyphertext.ScanIdentifier(body, skipASCIISpaces(body, 0, len(body)))
	colon := skipASCIISpaces(body, key.End, len(body))
	if !ok || colon >= len(body) || body[colon] != ':' {
		return "", false
	}
	value, ok := cyphertext.ScanIdentifier(body, skipASCIISpaces(body, colon+1, len(body)))
	in := skipASCIISpaces(body, value.End, len(body))
	if !ok || !matchKeywordAt(body, in, "IN") {
		return "", false
	}
	rest := body[in+2:]
	bar := rowTopLevelPipeIndex(rest)
	if bar < 0 {
		return "", false
	}
	source, predicate := strings.TrimSpace(rest[:bar]), ""
	if where := topLevelKeywordIndex(ctx, source, "WHERE"); where >= 0 {
		source, predicate = strings.TrimSpace(source[:where]), strings.TrimSpace(source[where+len("WHERE"):])
	}
	projection := rest[bar+1:]
	keyEnd := findTopLevelOperator(projection, ":", false, true)
	if source == "" || keyEnd < 0 {
		return "", false
	}
	keyExpression, valueExpression := strings.TrimSpace(projection[:keyEnd]), strings.TrimSpace(projection[keyEnd+1:])
	if keyExpression == "" || valueExpression == "" {
		return "", false
	}
	// Map comprehensions nested in the parts.
	for _, part := range []*string{&source, &predicate, &keyExpression, &valueExpression} {
		if edits, _ := mapComprehensionEdits(ctx, *part); len(edits) > 0 {
			*part, _ = applyLabelRewriteEdits(*part, edits, true)
		}
	}
	keyName, valueName := labelExpressionNameText(key.Value), labelExpressionNameText(value.Value)
	entry := "[(" + source + ")[" + keyName + "]]"
	filter := ""
	if predicate != "" {
		filter = " WHERE any(" + valueName + " IN " + entry + " WHERE " + predicate + ")"
	}
	return "CASE WHEN (" + source + ") IS NULL THEN null ELSE " + mapFromPairsFunction + "([" + keyName + " IN keys(" + source + ")" + filter +
		" | [" + valueName + " IN " + entry + " | [" + keyExpression + ", " + valueExpression + "]][0]]) END", true
}
