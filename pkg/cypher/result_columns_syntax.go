package cypher

import (
	"context"
	"strings"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
)

// canonicalQueryClause adapts standalone execution helpers to the same grammar
// product. The bound compiler supplies the retained clause node directly.
func canonicalQueryClause(ctx context.Context, source string) (cypherantlr.SyntaxNode, bool) {
	syntax, err := cypherantlr.ParseSyntax(ctx, source, cypherantlr.FragmentEntry, cypherVersionFromContext(ctx) == "25", cypherantlr.AcceptedSource)
	if err != nil {
		return cypherantlr.SyntaxNode{}, false
	}
	root := statementSyntaxQuery(syntax)
	if !root.Valid() {
		root, _ = syntax.Window(0, len(source), cypherantlr.CypherParserRULE_subqueryBody)
	}
	body := queryBodyFromSyntax(root)
	if len(body.branches) == 0 || len(body.branches[0].clauses) == 0 {
		return cypherantlr.SyntaxNode{}, false
	}
	return body.branches[0].clauses[0].syntax, true
}

func syntaxSymbolName(node cypherantlr.SyntaxNode) string {
	if !node.Valid() {
		return ""
	}
	name, _ := node.Name()
	return name
}

func projectionPlanFromSyntax(clause cypherantlr.SyntaxNode, expressions ...func(cypherantlr.SyntaxNode)) *returnProjectionPlan {
	plan := &returnProjectionPlan{}
	body := clause.ChildRule(cypherantlr.CypherParserRULE_projectionBody)
	if !body.Valid() {
		return plan
	}
	// The projection body's modifier is read through its one owner, which
	// reads the body's own text (projectionBodyDistinct): a body whose
	// leading word the classifier reads as the DISTINCT keyword but whose
	// retained items keep it as a name has no projection to plan, and the
	// statement's validation reports the SyntaxError.
	distinct, err := projectionBodyDistinct(body)
	if err != nil {
		return &returnProjectionPlan{err: err}
	}
	plan.distinct = distinct
	var modifiers []string
	for i := 0; i < body.ChildCount(); i++ {
		node := body.Child(i)
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_orderSt, cypherantlr.CypherParserRULE_skipSt, cypherantlr.CypherParserRULE_limitSt:
			modifiers = append(modifiers, node.Code())
		}
	}
	plan.modifiers = strings.Join(modifiers, " ")
	// An item's expression origin is read in the clause's own coordinates, so
	// it is the same for every statement whose clause text is this one.
	clauseStart := 0
	if clause.Valid() {
		clauseStart, _ = clause.Span()
	}
	if !body.ChildRule(cypherantlr.CypherParserRULE_projectionItems).Valid() {
		return plan
	}
	for _, itemSource := range projectionItemsFromSyntax(clause) {
		if itemSource.star {
			plan.star = true
			continue
		}
		item := itemSource.syntax
		expression := item.ChildRule(cypherantlr.CypherParserRULE_expression)
		if !expression.Valid() {
			return &returnProjectionPlan{}
		}
		definition := item.ChildRule(cypherantlr.CypherParserRULE_symbol)
		target := plan
		if plan.star {
			target = &returnProjectionPlan{}
		}
		target.addProjection(itemSource.expression, itemSource.alias)
		projection := &target.projections[len(target.projections)-1]
		projection.variable, projection.direct, projection.grouped = projectionVariableFromSyntax(expression)
		projection.named = projectionNamesColumn(definition.Valid(), projection.direct, projection.grouped)
		for _, visit := range expressions {
			visit(expression)
		}
		if !definition.Valid() {
			definition = expression
		}
		projection.definitionStart, projection.definitionEnd = definition.Span()
		expressionStart, _ := expression.Span()
		projection.expressionStart = expressionStart - clauseStart
		if plan.star {
			plan.starItems = append(plan.starItems, item.Code())
			plan.starProjections = append(plan.starProjections, *projection)
			plan.hasAggregate = plan.hasAggregate || projection.isAggr
		}
	}
	plan.valid = plan.star || len(plan.projections) > 0
	return plan
}

// projectionNamesColumn reports whether a projection item's column is a name:
// an explicit AS alias or a bare variable identity. Any other item's column is
// its expression text as written, which a source rewrite maps back.
func projectionNamesColumn(aliased, variable, grouped bool) bool {
	return aliased || variable && !grouped
}

// projectionItemNamesColumn reads the same fact from one retained projection
// item, for plan builders that hold the item rather than its analysis.
func projectionItemNamesColumn(item cypherantlr.SyntaxNode) bool {
	if !item.Valid() {
		return false
	}
	_, variable, grouped := projectionVariableFromSyntax(item.ChildRule(cypherantlr.CypherParserRULE_expression))
	return projectionNamesColumn(item.ChildRule(cypherantlr.CypherParserRULE_symbol).Valid(), variable, grouped)
}

// A bare variable's column is its decoded identity. Other unaliased columns
// retain their original expression text, including internal comments. Code is
// the separate evaluation view; using it as a label loses source information.
func projectionNameFromSyntax(expression cypherantlr.SyntaxNode) string {
	if name, variable, grouped := projectionVariableFromSyntax(expression); variable && !grouped {
		return name
	}
	return expression.Text()
}

// projectionVariableFromSyntax distinguishes binding identity from presentation:
// grouping preserves the binding, while its written parentheses remain part of
// an unaliased result column's expression name.
func projectionVariableFromSyntax(expression cypherantlr.SyntaxNode) (name string, variable, grouped bool) {
	core := projectionSyntaxCore(expression)
	if !core.Valid() {
		return "", false, false
	}
	name, variable = core.Name()
	start, end := expression.Span()
	at, until := core.Span()
	return name, variable, variable && (start != at || end != until)
}

// column is the one decoded output identity used by scope, validation and
// execution. An explicitly empty alias is distinct from no AS clause.
// Existing constructed items with a nonempty alias retain their contract.
func (item yieldItem) column() string {
	if item.aliased || item.alias != "" {
		return item.alias
	}
	return item.name
}

// yieldFromSyntax owns decoded output identities for both execution and facts.
// Modifiers are existing expression views, never comma/keyword text slices.
func yieldFromSyntax(clause cypherantlr.SyntaxNode) *yieldClause {
	if _, found := clause.DirectToken(cypherantlr.CypherLexerYIELD); !found {
		return nil
	}
	yield := &yieldClause{items: []yieldItem{}}
	_, yield.yieldAll = clause.DirectToken(cypherantlr.CypherLexerMULT)
	items := clause.ChildRule(cypherantlr.CypherParserRULE_yieldItems)
	if items.Valid() {
		for i := 0; i < items.ChildCount(); i++ {
			item := items.Child(i)
			if item.Rule() != cypherantlr.CypherParserRULE_yieldItem {
				continue
			}
			var symbols []string
			for j := 0; j < item.ChildCount(); j++ {
				symbol := item.Child(j)
				if name, ok := symbol.Name(); ok {
					symbols = append(symbols, name)
				}
			}
			if len(symbols) == 0 {
				continue
			}
			output := yieldItem{name: symbols[0]}
			if len(symbols) > 1 {
				output.alias = symbols[1]
				output.aliased = true
			}
			yield.items = append(yield.items, output)
		}
		where := items.ChildRule(cypherantlr.CypherParserRULE_where)
		if where.Valid() {
			yield.where = where.ChildRule(cypherantlr.CypherParserRULE_expression).Code()
		}
	}
	for i := 0; i < clause.ChildCount(); i++ {
		part := clause.Child(i)
		switch part.Rule() {
		case cypherantlr.CypherParserRULE_where:
			yield.where = part.ChildRule(cypherantlr.CypherParserRULE_expression).Code()
			yield.misplacedWhere = yield.orderBy != "" || yield.skip != "" || yield.limit != ""
		case cypherantlr.CypherParserRULE_orderSt:
			var terms []string
			for j := 0; j < part.ChildCount(); j++ {
				item := part.Child(j)
				if item.Rule() == cypherantlr.CypherParserRULE_orderItem {
					terms = append(terms, item.Code())
				}
			}
			yield.orderBy = strings.Join(terms, ", ")
		case cypherantlr.CypherParserRULE_skipSt:
			yield.skip = part.ChildRule(cypherantlr.CypherParserRULE_expression).Code()
		case cypherantlr.CypherParserRULE_limitSt:
			yield.limit = part.ChildRule(cypherantlr.CypherParserRULE_expression).Code()
		}
	}
	return yield
}
