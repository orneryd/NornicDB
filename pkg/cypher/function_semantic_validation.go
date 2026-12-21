package cypher

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// validateKnownFunctions is the unknown-function check: every function a
// statement calls, in any clause or subquery, is a built-in or a loaded
// plugin's function, as in Neo4j, whether or not a database was opened
// (#1166). A procedure a CALL names and the graph a USE names are not
// function calls; schema and administration commands declare rules, not
// calls. A SHOW command's YIELD / WHERE / RETURN tail is checked, as in
// Neo4j. It also refuses DISTINCT in gds.graph.project(…), which the executor's
// aggregates would take.
func validateKnownFunctions(ctx context.Context, expression string) error {
	if !startsWithKeywordFold(strings.TrimSpace(expression), "SHOW") &&
		(isSchemaCommandStatement(expression) || isMetadataCommand(ctx, expression, metadataCreateAdmission)) {
		return nil
	}
	return forEachFunctionInvocation(ctx, expression, func(name, normalized string, open int) error {
		if normalized == gdsProjectAggregate {
			arguments := cyphertext.ReadFunctionArgumentSource(expression[open+1:], cyphertext.DistinctArgumentModifier, distinctFollowsAsName)
			if arguments.Modifier == cyphertext.DistinctArgumentModifier {
				return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidUseOfDistinct", localization.CypherGraphProceduresProjectDistinct())
			}
			return nil
		}
		if _, known := builtInCypherFunctions[normalized]; known {
			if nativeAPOCCaseMismatch(name) {
				if _, found := pluginFunctionHandler(name); !found {
					return unknownFunctionError(name)
				}
			}
			return nil
		}
		// graph.byName / graph.byElementId are catalog names; outside USE
		// they fail where they are evaluated. graph.names and
		// graph.propertiesByName are known on a composite database;
		// elsewhere the call reports Neo4j's "Unknown function"
		// (fn.UnknownFunctionError).
		if normalized == "graph.names" || normalized == "graph.propertiesbyname" {
			return nil
		}
		if _, found := pluginFunctionHandler(name); found {
			return nil
		}
		return unknownFunctionError(name)
	})
}

// internalFunctionCallError rejects a statement, as its client sent it, that
// calls one of NornicDB's internal functions (__nornic_interpolate, …, the
// catalog's __nornic_* names), in any letter case, with Neo4j's "Unknown
// function" (#1105). NornicDB's own rewrites produce these calls from
// standard syntax (string interpolation, map comprehension, vector(…),
// dynamic labels, path selectors), so the check reads the text before any
// rewrite: Execute's statement and the statement text a procedure runs
// (executeUserStatement).
func internalFunctionCallError(ctx context.Context, text string) error {
	if !containsInternalFunctionPrefix(text) {
		return nil
	}
	return forEachFunctionCall(ctx, text, func(name, normalized string) error {
		if _, internal := builtInCypherFunctions[normalized]; internal && strings.HasPrefix(normalized, "__nornic_") {
			return unknownFunctionError(name)
		}
		return nil
	})
}

// admitUserCalls checks the client's functions and procedures before any
// rewrite, cache hit or row evaluation. Unrestricted executors avoid an
// additional scan. Nested user statements enter through the same check.
func (e *StorageExecutor) admitUserCalls(ctx context.Context, text string) error {
	if err := internalFunctionCallError(ctx, text); err != nil || e.apocRestrictions == nil {
		return err
	}
	return forEachFunctionInvocation(ctx, text, func(name, normalized string, _ int) error {
		if strings.HasPrefix(normalized, "apoc.create.") && !e.apocRestrictions.Security.AllowDynamicCreation {
			return newSemanticError("Neo.ClientError.Security.Forbidden", "APOCDisabled", fmt.Sprintf("%s is disabled by APOC security configuration", name))
		}
		if strings.HasPrefix(normalized, "apoc.") && !e.apocRestrictions.IsEnabled(normalized) {
			return newSemanticError("Neo.ClientError.Security.Forbidden", "APOCDisabled", fmt.Sprintf("%s is disabled by APOC configuration", name))
		}
		return nil
	}, true)
}

// containsInternalFunctionPrefix reports whether text holds __nornic_ in any
// letter case: most statements don't, and skip the scan.
func containsInternalFunctionPrefix(text string) bool {
	const prefix = "__nornic_"
	for i := 0; i+len(prefix) <= len(text); i++ {
		if text[i] == '_' && text[i+1] == '_' && strings.EqualFold(text[i:i+len(prefix)], prefix) {
			return true
		}
	}
	return false
}

func unknownFunctionError(name string) error {
	return newSemanticError(
		"Neo.ClientError.Statement.SyntaxError",
		"UnknownFunction",
		fmt.Sprintf("unknown function: %s", name),
	)
}

// forEachFunctionCall calls visit with each function call in text, in order:
// its name as written (dotted parts joined) and lower-cased, without
// backticks. Strings and comments, a procedure a CALL names, the graph a USE
// names and the keywords that can stand before a parenthesis are not calls.
// It stops at the caller's cancellation and returns that error.
func forEachFunctionCall(ctx context.Context, text string, visit func(name, normalized string) error) error {
	return forEachFunctionInvocation(ctx, text, func(name, normalized string, _ int) error { return visit(name, normalized) })
}

// forEachFunctionInvocation preserves the common semantic scanner and also
// exposes the argument delimiter to consumers that need invocation semantics.
// The scan belongs to the caller's request: it reads the caller's context at
// each name and completion, returns the caller's cancellation, and the
// USE grammar read it performs runs in the caller's context.
func forEachFunctionInvocation(ctx context.Context, text string, visit func(name, normalized string, open int) error, includeProcedures ...bool) error {
	expression := text
	for index := 0; index < len(expression); {
		if expression[index] >= 0x80 {
			if width := queryWhitespaceAt(expression, index); width > 0 {
				index += width
				continue
			}
		}
		if isCypherStringQuoteByte(expression[index]) {
			if cyphertext.IsInterpolationQuote(expression, index) {
				var err error
				index, _ = cyphertext.ScanInterpolatedText(expression, index, func(start int) int {
					end := cyphertext.FindMatchingDelimiter(expression, start, '{', '}', cyphertext.OpeningDelimiter)
					if end > start && err == nil {
						err = forEachFunctionInvocation(ctx, expression[start+1:end], func(name, normalized string, open int) error {
							return visit(name, normalized, start+1+open)
						}, includeProcedures...)
					}
					return end
				})
				if err != nil {
					return err
				}
				continue
			}
			index = skipQuotedSemanticText(expression, index)
			continue
		}
		if end := queryCommentEnd(expression, index); end >= 0 {
			index = end
			continue
		}
		name, ok := cyphertext.ScanIdentifier(expression, index)
		if !ok {
			index++
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if !isCypherBacktickByte(expression[index]) && isUseKeyword(name.Value) {
			syntax, err := cypherantlr.ParseSyntax(ctx, expression[index:], cypherantlr.UseEntry, false, cypherantlr.AcceptedSource)
			if err != nil {
				// USE may also be an identifier in a fragment. Syntax validation
				// owns invalid clauses; this scanner never guesses their extent.
				// A canceled read is not an invalid clause: it is the caller's
				// cancellation, and the scan reports it.
				if ctxErr := ctx.Err(); ctxErr != nil {
					return ctxErr
				}
				index = name.End
				continue
			}
			reference := syntax.Root()
			// The grammar owns the selector's invocationName and full extent.
			// Only its argument expressions contain scalar function calls.
			arguments := reference.ChildRule(cypherantlr.CypherParserRULE_useGraphArguments).ChildRule(cypherantlr.CypherParserRULE_expressionChain)
			for i := 0; arguments.Valid() && i < arguments.ChildCount(); i++ {
				argument := arguments.Child(i)
				if argument.Rule() != cypherantlr.CypherParserRULE_expression {
					continue
				}
				start, end := argument.Span()
				if err := forEachFunctionInvocation(ctx, expression[index+start:index+end], func(name, normalized string, open int) error {
					return visit(name, normalized, index+start+open)
				}, includeProcedures...); err != nil {
					return err
				}
			}
			_, end := reference.Span()
			index += end
			continue
		}
		if !isCypherBacktickByte(expression[index]) && strings.EqualFold(name.Value, "CALL") {
			if len(includeProcedures) > 0 && includeProcedures[0] {
				if first, ok := cyphertext.ScanIdentifier(expression, queryGapEnd(expression, name.End)); ok {
					tail, end := dottedNameParts(expression, first.End, true, dottedNameIdentity)
					full := first.Value + tail
					if err := visit(full, lowerASCII(full), end); err != nil {
						return err
					}
					index = end
					continue
				}
			}
			index = skipCalledName(expression, name.End)
			continue
		}
		parts, cursor := dottedNameParts(expression, name.End, true, dottedNameIdentity)
		name.Value += parts
		cursor = queryGapEnd(expression, cursor)
		if cursor >= len(expression) || expression[cursor] != '(' {
			index = name.End
			continue
		}
		index = cursor + 1
		normalized := lowerASCII(normalizeProjectionColumnName(name.Value))
		// Clause and predicate keywords can legally be followed by a parenthesized
		// pattern/expression (MATCH (n), STARTS WITH (...)). They are syntax, not
		// function invocations.
		if isNonFunctionSemanticKeyword(normalized) || normalized == "edge" && edgePatternAt(expression, name.End-4, cursor) {
			continue
		}
		if err := visit(name.Value, normalized, cursor); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func isNonFunctionSemanticKeyword(name string) bool {
	switch name {
	case "and", "as", "by", "call", "case", "contains", "create", "delete", "detach", "distinct", "do", "each", "elements", "else", "end", "filter", "for", "foreach", "group", "groups", "in", "insert", "is", "limit", "match", "merge", "not", "of", "offset", "on", "optional", "or", "path", "paths", "remove", "require", "return", "set", "shortest", "skip", "starts", "then", "union", "unwind", "when", "where", "with", "xor", "yield":
		return true
	default:
		return false
	}
}

// skipCalledName returns where the procedure name after CALL ends. A procedure
// name, dotted, is not a function call. Anything else after
// the keyword (a subquery, its imports) is scanned on.
func skipCalledName(expression string, start int) int {
	end, ok := cyphertext.ScanIdentifier(expression, skipSpaces(expression, start))
	if !ok {
		return start
	}
	_, end.End = dottedNameParts(expression, end.End, true, dottedNameExtent)
	return end.End
}

type dottedNameProjection uint8

const (
	dottedNameIdentity dottedNameProjection = iota
	dottedNameExtent
)

// dottedNameParts returns the dotted parts (.b.c) following a name that ends
// at end, and where they end. Each name is read as the code that runs it
// reads it: whitespace may stand around a dot only when spaced is set, for a
// procedure, function or graph name. Contiguous unquoted components reuse
// the source slice; only identity projection normalizes trivia or quotes.
// Extent projection returns the source suffix without decoding or building an
// identity; its consumers use only the returned end.
func dottedNameParts(expression string, end int, spaced bool, projection dottedNameProjection) (string, int) {
	skip := func(index int) int {
		if spaced && index < len(expression) && (cyphertext.IsWhitespaceAt(expression, index) || expression[index] == '/' || expression[index] >= 0x80) {
			return queryGapEnd(expression, index)
		}
		return index
	}
	origin := end
	var normalized strings.Builder
	normalizing := false
	for {
		dot := skip(end)
		if !isPropertyDotAt(expression, dot) {
			if normalizing {
				return normalized.String(), end
			}
			return expression[origin:end], end
		}
		partStart := skip(dot + 1)
		part, quoted, ok := cyphertext.ScanIdentifierExtent(expression, partStart)
		if !ok {
			if normalizing {
				return normalized.String(), end
			}
			return expression[origin:end], end
		}
		if projection == dottedNameIdentity && !normalizing && (dot != end || partStart != dot+1 || quoted) {
			normalized.WriteString(expression[origin:end])
			normalizing = true
		}
		if normalizing {
			normalized.WriteByte('.')
			normalized.WriteString(cyphertext.SymbolicNameValue(expression[part.Start:part.End]))
		}
		end = part.End
	}
}

func skipQuotedSemanticText(expression string, start int) int {
	return skipCypherQuotedText(expression, start, expression[start])
}
