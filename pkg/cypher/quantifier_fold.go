package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// parseQuantifierArguments splits the arguments of all / any / none /
// single, "variable IN list WHERE predicate", for every evaluator.
func parseQuantifierArguments(ctx context.Context, inner string) (variable, listExpression, predicate string, ok bool) {
	if ctx.Err() != nil {
		return "", "", "", false
	}
	// The declaration as every reader reads it (bindingDeclaration); WHERE at
	// the top level: a list comprehension or subquery in the list expression
	// has its own.
	variable, _, listStart, declared := bindingDeclaration(inner, 0)
	if !declared {
		return "", "", "", false
	}
	// The list expression may be a bare variable whose name is a keyword,
	// so skip the list's own leading name before looking for its WHERE.
	scanFrom := listStart
	if identifier, ok := cyphertext.ScanIdentifier(inner, queryGapEnd(inner, listStart)); ok {
		scanFrom = identifier.End
	}
	whereIndex := localScopeStart(inner, scanFrom, len(inner), false, true)
	if whereIndex >= len(inner) {
		return "", "", "", false
	}
	listExpression = strings.TrimSpace(inner[listStart:whereIndex])
	predicate = strings.TrimSpace(inner[whereIndex+len("WHERE"):])
	if listExpression == "" || predicate == "" {
		return "", "", "", false
	}
	return variable, listExpression, predicate, true
}

// isQuantifierFunction reports whether name (lower case) is a list
// predicate: all, any, none or single.
func isQuantifierFunction(name string) bool {
	switch name {
	case "all", "any", "none", "single":
		return true
	}
	return false
}

// quantifierFold folds the per-element predicate results of a list predicate
// (all / any / none / single) with Cypher's three-valued rules. An element
// whose predicate is null makes the result null unless the answer is already
// decided: all by a false, any by a true, none by a true, single by a second
// true. A null list is null (#736). The row evaluator and the shared
// evaluator both fold through it.
type quantifierFold struct {
	function  string
	trueCount int
	sawNull   bool
}

// add records one element's predicate result (a bool, or nil for null) and
// returns the predicate's value once it is decided.
func (q *quantifierFold) add(result interface{}) (interface{}, bool) {
	boolean, ok := result.(bool)
	if !ok {
		q.sawNull = true
		return nil, false
	}
	if boolean {
		q.trueCount++
	}
	switch q.function {
	case "all":
		if !boolean {
			return false, true
		}
	case "any", "none":
		if boolean {
			return q.function == "any", true
		}
	case "single":
		if q.trueCount > 1 {
			return false, true
		}
	}
	return nil, false
}

// result is the predicate's value after every element was added undecided.
func (q *quantifierFold) result() interface{} {
	if q.sawNull {
		return nil
	}
	switch q.function {
	case "all", "none":
		return true
	case "any":
		return false
	}
	return q.trueCount == 1
}
