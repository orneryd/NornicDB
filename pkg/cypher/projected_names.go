package cypher

import (
	"iter"
	"maps"
	"strings"
)

// scopeAfterProjection fills into with what each name stands for in the ORDER BY and
// WHERE of a WITH or RETURN: what the clause projects, and where it gives a name to
// nothing, what the rows before it had. So behind WITH n.id AS n the name n is the id,
// and the node has none. The checks hold SKIP and LIMIT to the same scope, though no
// row is read for them.
//
// The executor asks it with values, the checks of a clause with kinds and types, and the
// reader of what a node is needed for with whether a name is still that node (nodeNames).
// Whether a name may be used there at all, behind DISTINCT or an aggregation, is not
// decided here.
func scopeAfterProjection[Scope ~map[string]Meaning, Meaning any](into, incoming, projected Scope) Scope {
	maps.Copy(into, incoming)
	maps.Copy(into, projected)
	return into
}

// nodeNames are the names that stand for one node.
type nodeNames map[string]bool

// behindProjection returns those of its modifiers (behind) and of the clauses after it
// (after), when names are those before a WITH or RETURN. items hands over each projected
// name with whether it is given to the node itself. A WITH also keeps the names in
// imports, which a scoped CALL was given (carrySubqueryImports), with what they stand
// for now.
func (names nodeNames) behindProjection(imports pipelineRow, items iter.Seq2[string, bool]) (behind, after nodeNames) {
	projected := make(nodeNames)
	for name, node := range items {
		// Any other name says nothing about the node, before or after.
		if name = normalizeProjectionColumnName(name); node || names[name] {
			projected[name] = node
		}
	}
	behind = scopeAfterProjection(make(nodeNames, len(names)+len(projected)), names, projected)
	if len(imports) > 0 {
		imported := make(nodeNames, len(imports))
		for name := range imports {
			imported[name] = false
		}
		carrySubqueryImports(projected, names, imported)
	}
	other := func(_ string, stands bool) bool { return !stands }
	maps.DeleteFunc(behind, other)
	maps.DeleteFunc(projected, other)
	return behind, projected
}

// projectedVariable is the variable that an item consists of, or empty.
func projectedVariable(expression string) string {
	expression = strings.TrimSpace(expression)
	for {
		inner, enclosed := stripEnclosingExpressionParentheses(expression)
		if !enclosed {
			return simpleSemanticIdentifier(expression)
		}
		expression = inner
	}
}
