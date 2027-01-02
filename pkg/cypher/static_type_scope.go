package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/pkg/cypher/resultmetadata"
	"maps"
	"strings"
)

// typeScope is the one static type of every variable a clause sees (#1055).
// The match validator's binding kinds (matchSemanticScope) and the static
// checks' value and member types (staticTypeScope) are views of it, so a
// projected expression is typed once, by projectedOperand, for both.
type typeScope map[string]staticOperand

// isEntityTypeName reports a static type the binding kinds hold themselves.
func isEntityTypeName(typeName string) bool {
	switch typeName {
	case "Node", "Relationship", "List<Node>", "List<Relationship>", "Path":
		return true
	}
	return false
}

// kinds is the binding-kind view of types.
func (types typeScope) kinds() matchSemanticScope {
	kinds := make(matchSemanticScope, len(types))
	for name, operand := range types {
		kinds[name] = gateProven(operand).bindingKind()
	}
	return kinds
}

// static is the static checks' view of types: the binding kinds, the types of
// variables that aren't entities, and the member types of maps. Request params
// belong to this transient view; value-independent compilation passes nil.
func (types typeScope) static(cypher25 bool, params map[string]interface{}) staticTypeScope {
	scope := staticTypeScope{kinds: types.kinds(), complete: true, cypher25: cypher25, params: params}
	for name, operand := range types {
		// The views hold only what a verified rule proved.
		operand = gateProven(operand)
		// Every value operand travels whole (its alternatives and its
		// constraints), so a later clause reads exactly what the projection
		// derived; the type-name view below is derived from it.
		if operand.typeName() != "" && !isEntityTypeName(operand.typeName()) || operand.nonEntity || operand.mixedEndpoints {
			if scope.derived == nil {
				scope.derived = make(map[string]staticOperand)
			}
			scope.derived[name] = operand
		}
		if typeName := operand.typeName(); typeName != "" && !isEntityTypeName(typeName) {
			if scope.values == nil {
				scope.values = make(map[string]string)
			}
			scope.values[name] = typeName
		}
		if operand.members != nil {
			if scope.members == nil {
				scope.members = make(map[string]map[string]staticOperand)
			}
			scope.members[name] = operand.members
		}
	}
	return scope
}

// typeScopeOf is the typeScope a staticTypeScope's views describe.
func typeScopeOf(scope staticTypeScope) typeScope {
	types := make(typeScope, len(scope.kinds)+len(scope.values))
	for name, kind := range scope.kinds {
		types[name] = operandOfKind(kind)
	}
	for name, typeName := range scope.values {
		if isEntityTypeName(types[name].typeName()) {
			continue
		}
		types[name] = typedOperand(typeName).proved()
	}
	for name, members := range scope.members {
		operand := types[name]
		operand.members = members
		types[name] = operand
	}
	for name, operand := range scope.derived {
		types[name] = operand
	}
	return types
}

func (types typeScope) adoptPatternKinds(ctx context.Context, kinds matchSemanticScope, clause pipelineClause) {
	types.adoptKinds(kinds)
	if len(edgeEndpointVariables(clause.text)) == 0 {
		return
	}
	for _, part := range splitTopLevelComma(matchPatternStructure(ctx, pipelineClauseBody(clause.text, clauseKeywordForEdgePath(clause.kind)))) {
		if path := extractPathAssignmentVariable(part); path != "" && len(edgeEndpointVariables(part)) > 0 {
			operand := types[path]
			operand.mixedEndpoints = true
			types[path] = operand
		}
	}
}

func clauseKeywordForEdgePath(kind pipelineClauseKind) string {
	switch kind {
	case pipelineClauseCreate:
		return "CREATE"
	case pipelineClauseMerge:
		return "MERGE"
	case pipelineClauseOptionalMatch:
		return "OPTIONAL MATCH"
	}
	return "MATCH"
}

// adoptKinds records in types the binding kinds a pattern clause (MATCH,
// CREATE, MERGE) bound or changed in kinds.
func (types typeScope) adoptKinds(kinds matchSemanticScope) {
	for name, kind := range kinds {
		if current, bound := types[name]; bound && current.bindingKind() == kind {
			continue
		}
		types[name] = operandOfKind(kind)
	}
}

// projectTypeScopeIn reads a retained WITH or RETURN projection using the
// incoming types and their already computed static view. It never rebuilds
// each item as an independent RETURN statement.
func projectTypeScopeIn(ctx context.Context, types typeScope, input staticTypeScope, clause pipelineClause) typeScope {
	input.complete = false
	projected := make(typeScope)
	for _, itemSource := range projectionItemsFromSyntax(clause.syntax) {
		expression, alias := itemSource.expression, itemSource.alias
		if expression == "*" {
			for name, operand := range types {
				projected[name] = operand
			}
			continue
		}
		name := alias
		if name == "" {
			name = simpleSemanticIdentifier(expression)
		}
		if name == "" {
			continue
		}
		operand := projectedOperand(ctx, types, input, expression)
		if simpleSemanticIdentifier(name) == "" {
			// Unaliased, a column is named by its text (WITH {a: 1}); only a
			// name binds a variable whose members are known.
			operand.members = nil
		}
		projected[normalizeProjectionColumnName(name)] = operand
	}
	return projected
}

// projectedOperand is the static type of a projected expression, as Neo4j
// types it before the statement runs: a bare variable's own; null a Null
// (open to any kind); coalesce of variables of one kind and a list of nodes or of
// relationships that kind; collect of nodes or relationships their list, a
// count an Integer, any other aggregate a value; a node's or relationship's
// property a value of unknown type; a map member unknown in Cypher 5; and
// any other expression the type the static operator check gives it (a
// literal, arithmetic, a function's result, CASE, a comparison, a map
// projection, a comprehension, a subscript or slice of a typed list).
func projectedOperand(ctx context.Context, types typeScope, input staticTypeScope, expression string) staticOperand {
	expression = strings.TrimSpace(expression)
	if strings.EqualFold(expression, "null") {
		// Null, as written in place (+z of WITH null AS z is a number); it
		// fits every position and binds as any kind (bindingKind).
		return provenOperand("Null")
	}
	if source := simpleSemanticIdentifier(expression); source != "" && !isLiteralKeyword(source) {
		return types[source]
	}
	if kind, ok := entityListLiteralKind(expression, input.kinds); ok {
		return operandOfKind(kind)
	}
	// Every other expression has the one static type its scope derives.
	return input.operandOf(ctx, expression)
}

// listElementOperand is the static type of an element of list (UNWIND's
// variable, a comprehension's or quantifier's local; localBindingKind).
func listElementOperand(ctx context.Context, types typeScope, input staticTypeScope, list string) staticOperand {
	operand := projectedOperand(ctx, types, input, list)
	if !operand.union && operand.known() && !operand.list() {
		return operand // UNWIND 5 binds 5
	}
	if unwound := operand.unwoundOperand(); unwound.typeName() != "" {
		return unwound
	}
	// The deriver typed the list; its elements are what it derived, or
	// unknown.
	return staticOperand{}
}

// projectMatchSemanticScope is the binding-kind view of the variables a WITH
// clause projects. This source-admission entry reads the whole clause once;
// retained statement consumers call projectTypeScopeIn directly.
func projectMatchSemanticScope(ctx context.Context, input matchSemanticScope, clause string) matchSemanticScope {
	scope := staticTypeScope{kinds: input}
	return projectTypeScopeIn(ctx, typeScopeOf(scope), scope, composedPipelineClause(ctx, pipelineClauseWith, clause)).kinds()
}

// projectStaticValueMembers is, in a Cypher 25 statement, the member-type
// view of the variables a WITH clause projects (projectTypeScope).
func projectStaticValueMembers(ctx context.Context, scope staticTypeScope, clause string) map[string]map[string]staticOperand {
	if !scope.cypher25 {
		return nil
	}
	return projectTypeScopeIn(ctx, typeScopeOf(scope), scope, composedPipelineClause(ctx, pipelineClauseWith, clause)).static(true, scope.params).members
}

// callSubqueryImports is the scope a CALL subquery's body starts from: CALL
// (a, b) { … } imports a and b, CALL (*) { … } and an old-style CALL { … } every
// outer variable (the latter's leading WITH picks them). ok is false for a CALL
// without a body; scoped is set for CALL (…) { }. The scope clause is read from
// the clause's own retained node, never from a second parse of its text. A
// variable a scope clause names that outer doesn't bind is Neo4j's compile-time
// "Variable `x` not defined", reported here, where every statement is checked
// before it plans or runs, on every route alike.
func callSubqueryImports(ctx context.Context, clause pipelineClause, outer typeScope) (typeScope, bool, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, false, err
	}
	if clause.kind != pipelineClauseCallSubquery || !clause.syntax.Valid() {
		return nil, false, false, nil
	}
	scope := scopeClauseFromSyntax(clause.syntax)
	if scope.invalid {
		return nil, false, false, newSemanticError("Neo.ClientError.Statement.SyntaxError", "InvalidVariableImport", "CALL imports must contain only variable names")
	}
	if _, body := callBodyFromSyntax(clause); !body {
		return nil, false, false, nil
	}
	initial := make(typeScope)
	if program, bound := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram); bound && boundStatementAddresses(program, clause.syntax) {
		if call, found := program.calls[clause.syntax.ID()]; found {
			for _, name := range call.call.Imports {
				initial[name] = outer[name]
			}
			return initial, scope.scoped, true, nil
		}
	}
	if scope.scoped && scope.names != nil {
		for _, name := range scope.names {
			operand, bound := outer[name]
			if !bound {
				return nil, false, false, createUndefinedVariableError(name)
			}
			initial[name] = operand
		}
		return initial, true, true, nil
	}
	for name, operand := range outer {
		initial[name] = operand
	}
	return initial, scope.scoped, true, nil
}

// callSubqueryReturnTypes walks a CALL subquery's body, each UNION branch as a
// query of its own, with the one clause walk (semanticScopeWalk) from the
// variables it imports (callSubqueryImports), and returns the static type of
// each column a one-branch body returns. Its expression subqueries see the
// body's scope, not the enclosing query's. A CALL (a, b) body sees its imports
// through the whole body, after a WITH in it too, and may declare them again
// (subqueryScope). A body whose walk stops early, or that doesn't end in RETURN,
// gives no types; a scoped body's walk error is the statement's. The branches
// are the retained body's own: no branch text is split or re-read here.
func (e *StorageExecutor) callSubqueryReturnTypes(ctx context.Context, clause pipelineClause, body queryBody, outer typeScope, cypher25 bool, params map[string]interface{}) (typeScope, string, error) {
	initial, scoped, ok, err := callSubqueryImports(ctx, clause, outer)
	if err != nil || !ok {
		return nil, "", err
	}
	var boundBody *resultmetadata.Statement
	if program, bound := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram); bound && boundStatementAddresses(program, clause.syntax) {
		if compiled, found := program.calls[clause.syntax.ID()]; found {
			boundBody = compiled.call.Statement
		}
	}

	var returned typeScope
	firstReturn := ""
	typedBranches := 0
	for branchIndex, shape := range body.branches {
		split := cachedPipelineClausesBranch(ctx, shape, true)
		if branchIndex == 0 {
			firstReturn = split.firstReturn
		}
		clauses, ok := split.clauses, split.ok
		if !ok || len(clauses) == 0 {
			continue
		}
		last := clauses[len(clauses)-1]
		branchInitial := initial
		retained := initial
		importing := false
		if boundBody != nil {
			// Types consume the same branch membership as execution. A name
			// inside a nested CALL is not necessarily this branch's outer input.
			binding := boundBody
			if len(boundBody.Branches) > 0 {
				binding = &boundBody.Branches[branchIndex]
			}
			branchInitial, retained = typeScope{}, typeScope{}
			binding.Incoming.Visit(func(names []string) {
				for _, name := range names {
					branchInitial[name] = outer[name]
				}
			}, func() {})
			binding.Retained.Visit(func(names []string) {
				for _, name := range names {
					retained[name] = outer[name]
					branchInitial[name] = outer[name]
				}
			}, func() {})
		} else if !scoped {
			// Unlisted outer names remain implicit imports under the documented
			// gh648 extension. A leading importing WITH explicitly projects its
			// listed names (including *), so those names follow ordinary WITH
			// scope instead. A branch's own declarations never become imports.
			// Both are read from the retained branch: no branch text is rebuilt.
			retained = maps.Clone(initial)
			_, importing, _ = branchSyntaxImports(ctx, shape, func(name string) bool { _, exists := initial[name]; return exists }, false)
			if importing {
				for name := range projectTypeScopeIn(ctx, initial, initial.static(cypher25, params), clauses[0]) {
					delete(retained, name)
				}
			}
			for name := range retained {
				if branchDeclaresVariable(ctx, shape, name) {
					delete(retained, name)
				}
			}
		}
		final, complete, err := e.semanticScopeWalk(ctx, clauses, maps.Clone(branchInitial), cypher25, subqueryScope{visible: retained}, params)
		if err != nil {
			return nil, firstReturn, err
		}
		if !complete || last.kind != pipelineClauseReturn {
			return nil, firstReturn, nil
		}
		branchTypes := projectTypeScopeIn(ctx, final, final.static(cypher25, params), last)
		if typedBranches == 0 {
			returned = branchTypes
		} else {
			// A UNION column is a value of any branch's type.
			for name, operand := range returned {
				returned[name] = joinedOperand(operand, branchTypes[name])
			}
		}
		typedBranches++
	}
	if program, ok := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram); ok && boundStatementAddresses(program, clause.syntax) {
		if columns, found := program.columns[clause.syntax.ID()]; found && returned != nil {
			projected := typeScope{}
			columns.Visit(func(names []string) {
				for _, name := range names {
					projected[name] = returned[name]
				}
			}, func() { projected = returned })
			returned = projected
		}
	}
	return returned, firstReturn, nil
}
