package cypher

// Implicit-grouping aggregation for the traversal-seeded OPTIONAL MATCH
// pipeline (see optional_match_traversal.go), mirroring Neo4j's aggregation
// model:
//
//   - EagerAggregationPipe.scala + GroupingAggTable/NonGroupingAggTable:
//     non-aggregate RETURN items are the grouping key; aggregate expressions
//     accumulate per group; aggregation over an empty ungrouped input yields
//     one row of identity values (count -> 0, collect -> [], sum -> 0,
//     avg/min/max/stdev -> null).
//   - isolateAggregation.scala (front-end): a RETURN item that CONTAINS
//     aggregates without BEING one (e.g. "count(x) + 1", "{c: count(*)}") is
//     handled by isolating each aggregate subexpression, aggregating it per
//     group, and then evaluating the outer expression with the aggregate
//     results substituted — the same rewrite Neo4j performs into an
//     intermediate WITH clause.
//   - StdevFunction.scala: stdev/stdevp — null on empty input, 0.0 for a
//     single value, else sqrt(M2/(n-1)) (sample) or sqrt(M2/n) (population).
//
// Aggregates skip null arguments; count(*) counts rows; DISTINCT deduplicates
// by value identity. No aggregate shape is rejected: the only error kept is
// an empty argument list (e.g. "count()"), which Neo4j itself rejects at
// compile time ("Insufficient parameters for function 'count'").

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
)

// traversalAggFnNames are the aggregating functions in lower case: every check
// of whether a call aggregates reads this one list (aggregateCallName). The
// function catalog flags the same functions and their aliases for SHOW
// FUNCTIONS (TestAggregatingFunctionsAreOneSet).
var traversalAggFnNames = []string{"percentilecont", "percentiledisc", "collect", "count", "sum", "avg", "min", "max", "stdevp", "stdev", gdsProjectAggregate}

// aggregateCallEnd is the index of the parenthesis that closes the aggregate
// call whose name begins with first, or -1. The canonical readers decode the
// name, so `count`(x) and gds.`graph`.project(x) are the calls that their plain
// spellings are.
func aggregateCallEnd(expr string, first cyphertext.Identifier) int {
	end := first.End
	if !aggregateCallName(first.Value) {
		// gds.graph.project is the one aggregate with a qualified name.
		length := len(first.Value)
		if length >= len(gdsProjectAggregate) || gdsProjectAggregate[length] != '.' || !strings.EqualFold(first.Value, gdsProjectAggregate[:length]) {
			return -1
		}
		var rest string
		if rest, end = dottedNameParts(expr, end, true, dottedNameIdentity); !strings.EqualFold(rest, gdsProjectAggregate[length:]) {
			return -1
		}
	}
	for end < len(expr) && cyphertext.IsWhitespaceAt(expr, end) {
		end++
	}
	if end == len(expr) || expr[end] != '(' {
		return -1
	}
	return findMatchingParen(expr, end)
}

// aggregateSpan is one aggregate call located inside a larger expression.
type aggregateSpan struct {
	start, end int // expr[start:end] is the full call text
}

// findAggregateSpans locates the outermost aggregate calls in expr: an
// aggregate function name at a word boundary, outside quoted strings,
// followed by a balanced parenthesized argument list. Scanning resumes after
// each span, so aggregates nested inside another aggregate's arguments are
// not reported separately. An EXISTS / COUNT / COLLECT { … } subquery's body
// is skipped: its aggregates are the subquery's own (#907).
func findAggregateSpans(expr string) []aggregateSpan {
	// The first letters of the aggregates, and E (EXISTS { … }).
	const prefixMask uint32 = 1<<('A'-'A') | 1<<('C'-'A') | 1<<('E'-'A') | 1<<('G'-'A') | 1<<('M'-'A') | 1<<('P'-'A') | 1<<('S'-'A')
	var spans []aggregateSpan
	i := 0
	for i < len(expr) {
		// An escaped aggregate name is the same call as its unquoted spelling
		// (`count`(x)). A quoted name that qualifies another name
		// (`a`.`count`(x)) is a property access, not a call, and a string is
		// never a name.
		tokenEnd, quoted := skipCypherLexicalToken(expr, i)
		// Only a letter at a word start can begin an aggregate or a subquery
		// expression. A qualified function whose terminal component happens to
		// have an aggregate name (for example apoc.coll.sum()) is not a Cypher
		// aggregate. It is evaluated once per row by the same expression path.
		folded := asciiUpper(expr[i])
		if quoted || folded >= 'A' && folded <= 'Z' && prefixMask&(uint32(1)<<(folded-'A')) != 0 {
			if name, isName := cyphertext.ScanIdentifier(expr, i); isName && functionNameStartsAt(expr, i) {
				if close := aggregateCallEnd(expr, name); close >= 0 {
					spans = append(spans, aggregateSpan{start: i, end: close + 1})
					i = close + 1
					continue
				}
			}
		}
		if quoted {
			i = tokenEnd
			continue
		}
		// EXISTS / COUNT / COLLECT { … } is skipped whole: its aggregates
		// are the subquery's own. An aggregate call is read first: count(…)
		// is not a subquery, and is then read once.
		if (folded == 'E' || folded == 'C') && functionNameStartsAt(expr, i) {
			if end := subqueryExpressionEnd(expr, i); end > i {
				i = end
				continue
			}
		}
		i++
	}
	return spans
}

// traversalAggPlaceholder returns the synthetic variable name substituted for
// the n-th aggregate span of a mixed item (isolateAggregation's x1/x2 rewrite).
func traversalAggPlaceholder(n int) string {
	return fmt.Sprintf("__nornic_agg_%d", n)
}

// aggregateTraversalOptionalRows evaluates a RETURN projection containing
// aggregates over the joined rows, grouping by the non-aggregate items.
func (e *StorageExecutor) aggregateTraversalOptionalRows(ctx context.Context, rows []traversalOptRow, items []returnItem) ([][]interface{}, error) {
	bindings := make([]pipelineRow, len(rows))
	for index, row := range rows {
		bindings[index] = pipelineRowFromTraversalOptionalRow(row)
	}
	plan := &returnProjectionPlan{}
	for _, item := range items {
		plan.addProjection(item.expr, item.column())
	}
	plan.valid = len(plan.projections) > 0
	if result, ok := e.pipelineApplyReturnPlan(ctx, bindings, plan, pipelineRowsSource(bindings), false); ok {
		return result.Rows, nil
	}
	if failure := getExpressionFailure(ctx); failure != nil {
		return nil, failure
	}
	return nil, newSemanticError("Neo.ClientError.Statement.SyntaxError", "UnexpectedSyntax", "could not parse aggregate projection")
}

// subqueryExpressionEnd is the index after the EXISTS / COUNT / COLLECT
// { … } subquery that starts at expr[i], or -1.
func subqueryExpressionEnd(expr string, i int) int {
	// A subquery's keyword is followed by '{': any other word ends here,
	// before the keyword comparisons.
	end := i
	end = cyphertext.NamePartEnd(expr, end)
	if open := skipSpaces(expr, end); end == i || open >= len(expr) || expr[open] != '{' {
		return -1
	}
	if _, open, ok := subqueryExpressionKeywordAt(expr, i); ok {
		if closing := cyphertext.FindMatchingDelimiter(expr, open, '{', '}', cyphertext.OpeningDelimiter); closing > open {
			return closing + 1
		}
	}
	return -1
}
