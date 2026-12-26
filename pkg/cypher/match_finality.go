package cypher

// LIMIT ends a read, and an index in the order of ORDER BY replaces the sort, only where
// nothing tests or sorts the rows again. What the read hands on is then final, so each
// of these has to hold by itself:
//
//   - A row counts only after every condition that is still to be asked (matchVerdict).
//   - A verdict serves another row only when asking again would give the same
//     (matchVerdict, conditionMayChange).
//   - The order names the node the MATCH reads, not what the projection puts under the
//     same name (directNodeOrderForReturnAlias).
//   - A variable or a property is another one when it differs only in upper and lower
//     case, so names are compared exactly.

import (
	"context"
	"strings"
)

// matchVerdict is what the WHERE of a node MATCH says about its read: whether a node that
// has passed it there may count, and whether that holds for the next row too.
type matchVerdict struct {
	where string
	reads textReferences
	path  bool // the WHERE reads the path, which is bound after the read
	drawn bool // a call in it may give another value for the next row
}

func newMatchVerdict(ctx context.Context, where, pathVariable string) matchVerdict {
	verdict := matchVerdict{where: where, reads: textReferencesFor(ctx, where)}
	verdict.path = pathVariable != "" && verdict.reads.has(pathVariable)
	verdict.drawn = conditionMayChange(ctx, where)
	return verdict
}

// ofRow reports whether the WHERE reads a value of row, so that its verdict is that
// row's alone. A parameter ("$name") is the same for every row, and variable is the
// node the MATCH itself reads.
func (v matchVerdict) ofRow(row pipelineRow, variable string) bool {
	for name := range row {
		if name != variable && !strings.HasPrefix(name, "$") && v.reads.has(name) {
			return true
		}
	}
	return false
}

// directNodeOrderForReturnAlias lets a plain property projection use the same
// ordered storage read as ORDER BY n.property. Computed aliases stay on the
// general projection sorter because their values are not stored in the index.
// It returns "" when the order names a variable that the projection has given to
// something else (RETURN {q: 0 - n.q} AS n ORDER BY n.q).
func directNodeOrderForReturnAlias(ctx context.Context, orderExpr string, items []returnItem) string {
	terms := parseOrderByClause(ctx, orderExpr)
	for _, term := range terms {
		base, _, direct := splitPostfixPropertyAccess(term.column)
		if !direct {
			continue
		}
		for _, item := range items {
			if item.alias == base && item.expr != base {
				return ""
			}
		}
	}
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
