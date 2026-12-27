package cypher

// LIMIT ends a read, and an index in the order of ORDER BY replaces the sort, only where
// nothing tests or sorts the rows again. What the read hands on is then final, so each
// of these has to hold by itself:
//
//   - The order names the node the MATCH reads, not what the projection puts under the
//     same name (directNodeOrderForReturnAlias).
//   - A variable or a property is another one when it differs only in upper and lower
//     case, so names are compared exactly.

import "context"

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
