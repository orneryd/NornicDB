package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Dynamic labels and property keys ($(expr) and n[expr], Neo4j 5.26) take
// their names from a value at run time. One rule reads every such value, in
// every clause that takes one (#907):
//
//   - a label value is a STRING (one name) or a LIST<STRING> (each name; an
//     empty list names none);
//   - a property key is a STRING;
//   - a name must be non-empty and hold no null byte (TokenNameError), and
//     any other non-empty string is a valid name ('A B' and '`x`' included);
//   - any other value, null included, and a list holding a null or a
//     non-string, is a TypeError.
//
// A value whose type is known when the statement is compiled is checked
// then, as Neo4j does (staticDynamicTokenError).

// dynamicLabelNames reads the value of a dynamic label $(expr).
func dynamicLabelNames(value interface{}) ([]string, error) {
	switch typed := value.(type) {
	case string:
		if err := tokenNameError(typed); err != nil {
			return nil, err
		}
		return []string{typed}, nil
	case []string:
		for _, name := range typed {
			if err := tokenNameError(name); err != nil {
				return nil, err
			}
		}
		return typed, nil
	case []interface{}:
		names := make([]string, 0, len(typed))
		for _, item := range typed {
			name, ok := item.(string)
			if !ok {
				return nil, dynamicLabelValueError()
			}
			if err := tokenNameError(name); err != nil {
				return nil, err
			}
			names = append(names, name)
		}
		return names, nil
	}
	return nil, dynamicLabelValueError()
}

func dynamicLabelValueError() error {
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", localization.CypherCoreDynamicLabelValueInvalid())
}

// dynamicPropertyKey reads the value of a dynamic property key n[expr] that
// a SET writes or a REMOVE removes. REMOVE n[”] removes nothing, as in
// Neo4j: for removing, the empty name is returned without an error.
func dynamicPropertyKey(value interface{}, removing bool) (string, error) {
	name, ok := value.(string)
	if !ok {
		return "", localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType",
			localization.CypherCoreEntityPropertyKeyTypeMismatch(cypherTypeName(value)))
	}
	if removing && name == "" {
		return "", nil
	}
	return name, tokenNameError(name)
}

// tokenNameError is the TokenNameError of a name a token can't have: empty,
// or holding a null byte.
func tokenNameError(name string) error {
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		return localizedStatusError("Neo.ClientError.Schema.TokenNameError", "TokenNameError", localization.CypherCoreTokenNameInvalid(name))
	}
	return nil
}

// dynamicTokenValue evaluates the expression of a dynamic label or property
// key in a row's context, as SET evaluates a value: a parameter that wasn't
// supplied is an error (requireSetParameter).
func (e *StorageExecutor) dynamicTokenValue(ctx context.Context, expression expressionFragment, nodes map[string]*storage.Node, rels map[string]*storage.Edge) (interface{}, error) {
	return e.evaluateSetExpressionWithContext(ctx, expression, nodes, rels)
}

// chainLabelNames resolves the items of a SET or REMOVE label chain
// (setLabelChainItems) to label names, in order: a $(expr) item names what
// its value names (dynamicLabelNames).
func (e *StorageExecutor) chainLabelNames(ctx context.Context, items []labelChainItem, nodes map[string]*storage.Node, rels map[string]*storage.Edge) ([]string, error) {
	names := make([]string, 0, len(items))
	for _, item := range items {
		if item.expression == "" {
			names = append(names, item.name)
			continue
		}
		value, err := e.dynamicTokenValue(ctx, expressionFragment{text: item.expression, start: item.start}, nodes, rels)
		if err != nil {
			return nil, err
		}
		dynamic, err := dynamicLabelNames(value)
		if err != nil {
			return nil, err
		}
		names = append(names, dynamic...)
	}
	return names, nil
}

// dynamicPropertyKeyOf evaluates the key expression of n[expr] for a SET
// (removing false) or a REMOVE (removing true) and reads it as a property key
// (dynamicPropertyKey).
func (e *StorageExecutor) dynamicPropertyKeyOf(ctx context.Context, expression expressionFragment, nodes map[string]*storage.Node, rels map[string]*storage.Edge, removing bool) (string, error) {
	value, err := e.dynamicTokenValue(ctx, expression, nodes, rels)
	if err != nil {
		return "", err
	}
	return dynamicPropertyKey(value, removing)
}

// labelTargetTypeError is the TypeError of a SET or REMOVE label item on a
// value that isn't a node (typeName): only nodes have labels.
func labelTargetTypeError(typeName string) error {
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidType", localization.CypherCoreLabelTargetTypeMismatch(typeName))
}

// staticWriteTokenError is the error Neo4j reports when it compiles a SET,
// REMOVE or MERGE action item: a label item whose target isn't a node, a
// property write whose target isn't a node or relationship, or a dynamic
// label or property key whose value is known not to name one
// (staticDynamicTokenError); and a pattern's dynamic label or type whose
// value depends on the row (staticPatternTokenError). Everything else is
// read at run time.
func staticWriteTokenError(ctx context.Context, clause pipelineClause, scope staticTypeScope) error {
	if err := staticPatternTokenError(ctx, clause, scope); err != nil {
		return err
	}
	return staticWriteItemTokenError(ctx, clause, scope)
}

// staticWriteItemTokenError is staticWriteTokenError's item half: the SET,
// REMOVE and MERGE action items of one clause. A compile-time scope holds no
// parameter values, so an item's parameter is unknown there; the request
// owner (validateWriteTokenParameters) checks these same items with the
// values the request supplied, so both read one implementation.
func staticWriteItemTokenError(ctx context.Context, clause pipelineClause, scope staticTypeScope) error {
	// Every item check needs a label item or a dynamic key (: or [), or a
	// target that isn't an entity: other clauses cost one scan. A Cypher 25
	// statement's items are also checked for an entity assigned whole.
	if !scope.cypher25 && !strings.ContainsAny(clause.text, ":[=") && !mentionsNonEntity(clause.text, scope) {
		return nil
	}
	switch clause.kind {
	case pipelineClauseSet:
		return staticSetItemsTokenError(ctx, splitSetAssignments(collapseChainedSetClauses(ctx, pipelineClauseBody(clause.text, "SET"))), scope)
	case pipelineClauseMerge:
		set := indexASCIIFold(clause.text, " SET ")
		if set < 0 {
			return nil // no ON CREATE / ON MATCH SET
		}
		if actions := clause.text[set:]; !strings.ContainsAny(actions, ":[=") && !mentionsNonEntity(actions, scope) {
			return nil // the pattern's labels aren't items
		}
		actions := mergeActionsFor(ctx, clause.text)
		if err := staticSetItemsTokenError(ctx, mergeActionAssignments(actions.onCreate), scope); err != nil {
			return err
		}
		return staticSetItemsTokenError(ctx, mergeActionAssignments(actions.onMatch), scope)
	case pipelineClauseRemove:
		items, err := parseRemoveItems(expressionPart(pipelineClauseBody(clause.text, "REMOVE")))
		if err != nil {
			return err
		}
		for _, item := range items {
			if item.key.text != "" {
				if err := staticDynamicTokenError(ctx, item.key.text, scope, dynamicTokenKey); err != nil {
					return err
				}
				continue
			}
			if len(item.labels) == 0 {
				continue
			}
			if err := staticLabelTargetError(ctx, item.variable, scope); err != nil {
				return err
			}
			if err := staticLabelChainTokenError(ctx, item.labels, scope); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateWriteTokenParameters rejects a request whose SET, REMOVE or MERGE
// action item names a dynamic label or property key with a value the token
// can't take. A parameter value belongs to the request, so Neo4j compiles it
// with the statement and rejects the mismatch before any row exists: for a
// statement whose MATCH returns no row, and under EXPLAIN or PROFILE, which
// compile the statement they plan. Compilation itself still reads no value
// (staticWriteTokenError runs with the statement's own types only); this is
// the one request owner that supplies them, not the per-row token reader.
func validateWriteTokenParameters(ctx context.Context, cypher string, params map[string]interface{}) error {
	if (len(params) == 0 && len(getParamsFromContext(ctx)) == 0) || strings.IndexByte(cypher, '$') < 0 || !strings.ContainsAny(cypher, ":[") {
		return nil
	}
	// SET and REMOVE own the items; MERGE owns its ON CREATE/ON MATCH
	// actions, whose SET is not a separate pipeline clause. Keep quoted names and comments out of this
	// inexpensive discovery gate; retained grammar decides actual clauses.
	opts := defaultKeywordScanOpts()
	opts.SkipParens, opts.SkipBrackets = false, false
	if keywordIndexFrom(ctx, cypher, "SET", 0, opts) < 0 && keywordIndexFrom(ctx, cypher, "REMOVE", 0, opts) < 0 && keywordIndexFrom(ctx, cypher, "MERGE", 0, opts) < 0 {
		return ctx.Err()
	}
	params = mergeInheritedQueryParams(ctx, params)
	syntax, err := cypherantlr.ParseSyntax(ctx, cypher, cypherantlr.StatementEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.AcceptedSource)
	if err != nil {
		return syntaxAdmissionError(ctx, cypher, AcceptedSource, err)
	}
	scope := staticTypeScope{params: params, cypher25: cypherVersionFromContext(ctx) == "25"}
	var failure error
	syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
		if failure != nil {
			return nil
		}
		if failure = ctx.Err(); failure != nil {
			return nil
		}
		var kind pipelineClauseKind
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_setSt:
			kind = pipelineClauseSet
		case cypherantlr.CypherParserRULE_removeSt:
			kind = pipelineClauseRemove
		default:
			return nil
		}
		failure = staticWriteItemTokenError(ctx, pipelineClause{kind: kind, text: node.Text(), syntax: node}, scope)
		return nil
	})
	return failure
}

// mentionsNonEntity reports whether an item of the SET or REMOVE clauses in
// text starts with a variable of scope whose static type is known and isn't
// a node or a relationship: the target of a write that needs one. It reads
// the words of text in place, so it allocates nothing.
func mentionsNonEntity(text string, scope staticTypeScope) bool {
	if len(scope.values) == 0 && len(scope.kinds) == 0 {
		return false
	}
	previous := ""
	for index := 0; index < len(text); {
		name, ok := cyphertext.ScanIdentifier(text, index)
		if !ok {
			if !cyphertext.IsWhitespaceAt(text, index) {
				previous = text[index : index+1]
			}
			index++
			continue
		}
		head := previous == "," || strings.EqualFold(previous, "SET") || strings.EqualFold(previous, "REMOVE")
		previous = name.Value
		index = name.End
		if !head {
			continue
		}
		if kind, bound := scope.kinds[name.Value]; bound {
			if kind != matchBindingNode && kind != matchBindingRelationship && kind != matchBindingUnknown {
				return true
			}
		} else if _, typed := scope.values[name.Value]; typed {
			return true
		}
	}
	return false
}

func staticSetItemsTokenError(ctx context.Context, assignments []string, scope staticTypeScope) error {
	for _, assignment := range assignments {
		target, property, operator, right := splitSetAssignment(assignment)
		if scope.cypher25 && property == "" && (operator == "=" || operator == "+=") {
			// Cypher 25 (Neo4j 2026.09) removed SET x = e and SET x += e for
			// a node or relationship e: the right side is a map there
			// (properties(e)).
			if operand := scope.operandOf(ctx, right); operand.is("Node") || operand.is("Relationship") {
				return typeNameMismatchError("Map", operand.typeName())
			}
		}
		if operator != ":" && operator != "" {
			// A property write (x.p = v, x[k] = v, x = m, x += m) needs a node
			// or a relationship.
			if operand := scope.operandOf(ctx, target); operand.excludes(isNodeOrRelationshipTypeName) {
				return typeNameMismatchError("Node or Relationship", operand.typeName())
			}
		}
		// SET x = m and SET x += m take a map, node or relationship, read in
		// the statement's one type scope (an unbound target is the scope
		// check's UndefinedVariable first).
		if scope.bound(target) {
			if err := setSourceTypeError(property, operator, scope.operandOf(ctx, right)); err != nil {
				return err
			}
		}
		switch operator {
		case "[]=":
			if err := staticDynamicTokenError(ctx, property, scope, dynamicTokenKey); err != nil {
				return err
			}
		case ":":
			if err := staticLabelTargetError(ctx, target, scope); err != nil {
				return err
			}
			items, err := setLabelChainItems(expressionPart(right))
			if err != nil {
				return err
			}
			if err := staticLabelChainTokenError(ctx, items, scope); err != nil {
				return err
			}
		}
	}
	return nil
}

func staticLabelChainTokenError(ctx context.Context, items []labelChainItem, scope staticTypeScope) error {
	for _, item := range items {
		if item.expression == "" {
			continue
		}
		if err := staticDynamicTokenError(ctx, item.expression, scope, dynamicTokenLabel); err != nil {
			return err
		}
	}
	return nil
}

// staticLabelTargetError rejects a label item on a variable whose static type
// isn't a node: only nodes have labels.
func staticLabelTargetError(ctx context.Context, variable string, scope staticTypeScope) error {
	if operand := scope.operandOf(ctx, variable); operand.excludes(isNodeTypeName) {
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType", localization.CypherCoreLabelTargetTypeMismatch(operand.typeName()))
	}
	return nil
}

// dynamicTokenUse is where a dynamic token's value is read.
type dynamicTokenUse int

const (
	dynamicTokenLabel dynamicTokenUse = iota // $(e) in a label chain
	dynamicTokenKey                          // x[e] in SET or REMOVE
)

// staticDynamicTokenError is the compile-time error of a dynamic token whose
// value is known: a literal null, a literal ” (in REMOVE x[”] too, though a
// ” computed at run time removes nothing), a list literal holding either
// (for a label), or an expression whose static type a label (STRING,
// LIST<STRING>) or a key (STRING) can't take. A value the request supplies
// makes the parameter one of those known values: the mismatch is then the
// operator check's (operandMismatch), which names the parameter.
func staticDynamicTokenError(ctx context.Context, expression string, scope staticTypeScope, use dynamicTokenUse) error {
	expression = strings.TrimSpace(expression)
	for {
		inner, wrapped := stripEnclosingExpressionParentheses(expression)
		if !wrapped {
			break
		}
		expression = strings.TrimSpace(inner)
	}
	literals := []string{expression}
	if inner, isList := stripEnclosingRowDelimiter(expression, '[', ']'); isList && use == dynamicTokenLabel {
		literals = splitTopLevelComma(inner)
	}
	for _, literal := range literals {
		literal = strings.TrimSpace(literal)
		if strings.EqualFold(literal, "null") {
			return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType", localization.CypherCoreTokenNameNull())
		}
		if value, ok := parseLiteralValueFromComputedRow(literal); ok {
			if text, isText := value.(string); isText && text == "" {
				return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType", localization.CypherCoreTokenNameInvalid(""))
			}
		}
	}
	operand := scope.operandOf(ctx, expression)
	if use == dynamicTokenLabel {
		if operand.excludes(isLabelTokenTypeName) {
			if operand.parameter != "" {
				return operandMismatch(operand, "String or List<String>")
			}
			return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType", localization.CypherCoreDynamicLabelTypeMismatch(operand.typeName()))
		}
		return nil
	}
	if operand.excludes(isKeyTokenTypeName) {
		if operand.parameter != "" {
			return operandMismatch(operand, "String")
		}
		return localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType", localization.CypherCoreEntityPropertyKeyTypeMismatch(operand.typeName()))
	}
	return nil
}

// dynamicLabelTestFunction is the predicate a dynamic label or type in a
// MATCH pattern becomes when its value depends on the row
// (labelExpression.predicate): __nornic_haslabels(entity, value, any) is
// whether a node has every label value names (any: one of them), or a
// relationship's type is every (any: one) name. A constant value is
// resolved to plain labels instead (resolveDynamicChain).
const dynamicLabelTestFunction = "__nornic_haslabels"

// This spelling retains predicate provenance through the pattern rewrite:
// its argument types are checked only when a row reaches the predicate.
const dynamicLabelPredicateFunction = "__nornic_labelpredicate"

func init() {
	cypherfn.Register(dynamicLabelTestFunction, fnDynamicLabelTest, cypherfn.CanonicalReads, cypherfn.HeaderInputImage)
	cypherfn.Register(dynamicLabelPredicateFunction, fnDynamicLabelTest, cypherfn.CanonicalReads, cypherfn.HeaderInputImage)
}

func fnDynamicLabelTest(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if len(args) != 3 {
		return nil, localizedStatusError("Neo.ClientError.Statement.SyntaxError", "InvalidArgumentType",
			localization.CypherCoreFunctionArgumentCount(dynamicLabelTestFunction, "3", len(args)))
	}
	values := make([]interface{}, len(args))
	for i, arg := range args {
		value, err := ctx.Eval(arg)
		if err != nil {
			return nil, err
		}
		values[i] = value
	}
	names, err := dynamicLabelNames(values[1])
	if err != nil {
		return nil, err
	}
	any, _ := values[2].(bool)
	if mode, ok := values[2].(string); ok && mode == labelWildcardMode {
		// The wildcard label % (entityPredicate): a node with any label,
		// any relationship.
		switch entity := values[0].(type) {
		case *storage.Node:
			return len(entity.Labels) > 0, nil
		case *storage.Edge:
			return true, nil
		}
		return nil, nil
	}
	switch entity := values[0].(type) {
	case *storage.Node:
		return labelsSatisfyNames(entity.Labels, names, any), nil
	case *storage.Edge:
		return labelsSatisfyNames([]string{entity.Type}, names, any), nil
	}
	return nil, nil
}

// labelsSatisfyNames reports whether labels hold every one of names (any:
// one of them). Every is true for no names, one is false.
func labelsSatisfyNames(labels, names []string, any bool) bool {
	for _, name := range names {
		if containsString(labels, name) == any {
			return any
		}
	}
	return !any
}

// hasDynamicToken reports whether text holds a dynamic label or type ($(e),
// $all(e), $any(e)) outside quoted text.
func hasDynamicToken(text string) bool {
	if strings.IndexByte(text, '$') < 0 {
		return false
	}
	for i := 0; i < len(text); i++ {
		switch c := text[i]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			i = skipCypherQuotedText(text, i, c) - 1
		case '$':
			if dynamicLabelStartsAt(text, i) {
				return true
			}
		}
	}
	return false
}

// resolveRowDynamicTokens replaces the dynamic labels and types of a CREATE
// or MERGE pattern whose values depend on the row (the label-expression
// rewrite resolves the constant ones) with the names their values give in
// the row's context: a node gets every label ($(e), $all(e); an empty list
// none), a relationship exactly one type, or Neo4j's ExecutionFailed. A
// property map's text is left as it is. The result knows what was written.
func (e *StorageExecutor) resolveRowDynamicTokens(ctx context.Context, part expressionFragment, nodes map[string]*storage.Node, rels map[string]*storage.Edge) (*cyphertext.Source, error) {
	pattern := part.text
	resolved := &cyphertext.Source{Original: pattern, Text: pattern}
	var out strings.Builder
	out.Grow(len(pattern))
	last, brackets := 0, 0
	for i := 0; i < len(pattern); i++ {
		switch c := pattern[i]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			i = skipCypherQuotedText(pattern, i, c) - 1
		case '{':
			if closing := cyphertext.FindMatchingDelimiter(pattern, i, '{', '}', cyphertext.OpeningDelimiter); closing > 0 {
				i = closing
			}
		case '[':
			brackets++
		case ']':
			brackets--
		case '$':
			if !dynamicLabelStartsAt(pattern, i) {
				continue
			}
			open := i + strings.IndexByte(pattern[i:], '(')
			closing := cyphertext.FindMatchingDelimiter(pattern, open, '(', ')', cyphertext.OpeningDelimiter)
			if closing < 0 {
				return &cyphertext.Source{Original: pattern, Text: pattern}, nil
			}
			value, err := e.dynamicTokenValue(ctx, part.window(open+1, closing), nodes, rels)
			if err != nil {
				return nil, err
			}
			names, err := dynamicLabelNames(value)
			if err != nil {
				return nil, err
			}
			start := i
			if brackets > 0 {
				if len(names) != 1 {
					return nil, localizedStatusError("Neo.DatabaseError.Statement.ExecutionFailed", "ExecutionFailed",
						localization.CypherCoreDynamicRelationshipTypeCount(len(names)))
				}
			} else if len(names) == 0 {
				// No labels: the colon before goes too.
				for start > last && cyphertext.IsWhitespaceAt(pattern, start-1) {
					start--
				}
				if start > last && pattern[start-1] == ':' {
					start--
				}
			}
			out.WriteString(pattern[last:start])
			begin := out.Len()
			for index, name := range names {
				if index > 0 {
					out.WriteByte(':')
				}
				out.WriteString(labelExpressionNameText(name))
			}
			resolved.Edits = append(resolved.Edits, cyphertext.SourceEdit{Original: cyphertext.Span{Start: start, End: closing + 1}, Accepted: cyphertext.Span{Start: begin, End: out.Len()}})
			last = closing + 1
			i = closing
		}
	}
	if last == 0 {
		return resolved, nil
	}
	out.WriteString(pattern[last:])
	resolved.Text = out.String()
	return resolved, nil
}

// staticPatternTokenError checks the dynamic labels and types of a clause's
// patterns whose values depend on the row against their static types (a
// variable bound to a literal by WITH or UNWIND): the MATCH predicates they
// became (dynamicLabelTestFunction) and the $(e) a CREATE or MERGE pattern
// keeps until its rows run.
func staticPatternTokenError(ctx context.Context, clause pipelineClause, scope staticTypeScope) error {
	text := clause.text
	if strings.IndexByte(text, '$') < 0 && !strings.Contains(text, dynamicLabelTestFunction) && !strings.Contains(text, dynamicLabelPredicateFunction) {
		return nil
	}
	for i := 0; i < len(text); i++ {
		switch c := text[i]; cypherLexicalByte(c) {
		case cypherQuoteClass:
			i = skipCypherQuotedText(text, i, c) - 1
		case '$':
			if (clause.kind != pipelineClauseCreate && clause.kind != pipelineClauseMerge) || !dynamicLabelStartsAt(text, i) {
				continue
			}
			open := i + strings.IndexByte(text[i:], '(')
			closing := cyphertext.FindMatchingDelimiter(text, open, '(', ')', cyphertext.OpeningDelimiter)
			if closing < 0 {
				return nil
			}
			if err := staticDynamicTokenError(ctx, text[open+1:closing], scope, dynamicTokenLabel); err != nil {
				return err
			}
			i = closing
		case '_':
			function := dynamicLabelTestFunction
			predicate := strings.HasPrefix(text[i:], dynamicLabelPredicateFunction+"(")
			if predicate {
				function = dynamicLabelPredicateFunction
			}
			if !strings.HasPrefix(text[i:], function+"(") {
				continue
			}
			open := i + len(function)
			closing := cyphertext.FindMatchingDelimiter(text, open, '(', ')', cyphertext.OpeningDelimiter)
			if closing < 0 {
				return nil
			}
			if args := splitTopLevelComma(text[open+1 : closing]); len(args) == 3 {
				if predicate && scope.kinds[simpleSemanticIdentifier(strings.Trim(args[0], "() "))] != matchBindingRelationship {
					i = closing
					continue
				}
				if err := staticDynamicTokenError(ctx, args[1], scope, dynamicTokenLabel); err != nil {
					// all(l IN ['A'] WHERE x:$(l)) reads the list's l.
					local, shadowed := withoutLocalVariables(scope, text, open)
					if !shadowed || staticDynamicTokenError(ctx, args[1], local, dynamicTokenLabel) != nil {
						if predicate {
							return runtimeTypeError(err.Error())
						}
						return err
					}
				}
			}
			i = closing
		}
	}
	return nil
}
