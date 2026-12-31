package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// chainGroupingTail binds an admitted prefix once and consumes each final
// typed hop synchronously. Its row is owned by the grouping source.
type chainGroupingTail struct {
	bind func(PathResult)
	emit func(*storage.Node, *storage.Edge) bool
}

// pipelineChainedGroupingSource feeds complete fixed chains to the existing
// grouping operator without collecting path results and converting them through
// a second table of bindings. Selective, correlated and path-valued MATCH
// clauses retain the general traversal planner.
func (e *StorageExecutor) pipelineChainedGroupingSource(ctx context.Context, input pipelineRowSource, clause *matchClauseShape, hint pipelineMatchPhysicalHint) (pipelineRowSource, bool, error) {
	if !hint.first || clause.where != "" || clause.shortest || clause.quantified || clause.edgeEndpoints || clause.repeatable {
		return nil, false, nil
	}
	names := clause.traversalNames(ctx)
	metadata, readOnly := statementReadsMetadata(ctx)
	if names.path != "" || !metadata || !readOnly || !storage.SupportsQueryNodeSelection(e.getStorage(ctx)) {
		return nil, false, nil
	}
	shape := clause.traversalStructure(ctx, e)
	if len(shape.StartNode.labels) == 0 {
		return nil, false, nil
	}
	for _, segment := range shape.Segments {
		hop := segment.Relationship
		if hop.VariableLength || hop.MinHops != 1 || hop.MaxHops != 1 ||
			len(segment.FromNode.properties)+len(segment.ToNode.properties)+len(hop.Properties) != 0 {
			return nil, false, nil
		}
	}

	lastRelationship := shape.Segments[len(shape.Segments)-1].Relationship.Variable
	borrowProperties := hint.terminalReturnSource && !e.queryPropertyDecayEnabled() && groupedReturnConsumesEdgeProperties(ctx, hint.readTail, lastRelationship)

	return func(yield func(pipelineRow) bool) bool {
		valid := true
		input(func(row pipelineRow) bool {
			if pipelinePatternJoinsOuterBinding(row, names.variables) {
				rows, handled, err := e.pipelineApplySeededTraversalMatch(ctx, []pipelineRow{row}, clause, hint)
				if err != nil {
					recordExpressionFailure(ctx, err)
				}
				valid = handled && err == nil
				if valid {
					return pipelineRowsSource(rows)(yield) && ctx.Err() == nil
				}
				return false
			}

			rowCtx := withValueBindings(ctx, row)
			match := e.parseTraversalPattern(rowCtx, clause.pattern)
			if match == nil {
				valid = false
				return false
			}
			match.UnusedPropertyVariables = e.traversalUnusedPropertyVariablesForTail(rowCtx, match, "", hint.readTail)
			match.segmentProperties = traversalChainPropertyDemand(rowCtx, match.Segments, "", hint.readTail)
			match.streamLastSegment = true
			match.borrowEdgeProperties = borrowProperties

			bound := make(pipelineRow, len(row)+len(names.variables))
			keepGoing := true
			bind := func(path PathResult) {
				clear(bound)
				for name, value := range row {
					bound[name] = value
				}
				if name := match.StartNode.variable; name != "" {
					bound[name] = path.Nodes[0]
				}
				for index, edge := range path.Relationships {
					bindChainGroupingHop(bound, &match.Segments[index], path.Nodes[index+1], edge)
				}
			}
			emit := func() bool {
				keepGoing = yield(bound)
				return keepGoing
			}
			if borrowProperties {
				last := &match.Segments[len(match.Segments)-1]
				match.groupingTail = &chainGroupingTail{bind: bind, emit: func(node *storage.Node, edge *storage.Edge) bool {
					bindChainGroupingHop(bound, last, node, edge)
					return emit()
				}}
			}
			e.traverseChainedGraphYield(rowCtx, match, nil, func(path PathResult) bool {
				bind(path)
				return emit()
			})
			valid = getExpressionFailure(rowCtx) == nil && ctx.Err() == nil
			return valid && keepGoing
		})
		return valid
	}, true, nil
}

func bindChainGroupingHop(row pipelineRow, segment *TraversalSegment, node *storage.Node, edge *storage.Edge) {
	if name := segment.ToNode.variable; name != "" {
		row[name] = node
	}
	if name := segment.Relationship.Variable; name != "" {
		row[name] = edge
	}
}

// groupedReturnConsumesEdgeProperties proves a terminal projection reads the
// edge during the row callback. Grouping saves the projected keys. Standalone
// aggregates only need their accumulated values, and sorting by result
// aliases cannot read the group's saved first row.
func groupedReturnConsumesEdgeProperties(ctx context.Context, tail []pipelineClause, variable string) bool {
	if variable == "" || len(tail) != 1 || tail[0].kind != pipelineClauseReturn || memoryScopeFromContext(ctx) != nil {
		return false
	}
	plan := pipelineClauseProjection(ctx, tail[0])
	if !plan.valid || plan.star || plan.distinct || !plan.hasAggregate {
		return false
	}
	props, known := pipelineNodePropertyDemand(ctx, variable, "", nil, tail)
	if !known || len(props) == 0 {
		return false
	}
	for _, projection := range plan.projections {
		expression := projection.expr
		if projection.isAggr {
			name, argument, _, standalone := parsePipelineAggregate(expression)
			if !standalone {
				return false
			}
			switch name {
			case "count", "sum", "avg", "min", "max":
			default:
				return false
			}
			if name == "count" && argument == "*" {
				continue
			}
			expression = argument
		}
		if !groupPropertyExpression(ctx, expression) {
			return false
		}
	}
	terms := orderTermsFor(ctx, plan.modifiers)
	return len(terms) == 0 || projectedOrderColumns(plan.columns, terms) != nil
}

// Only direct property values and arithmetic can leave this callback.
// A property value was decoded independently of the pooled outer map.
func groupPropertyExpression(ctx context.Context, expression string) bool {
	if _, _, property := nullTestPropertyOperand(expression); property {
		return true
	}
	if _, literal := parseLiteralValue(expression); literal {
		return true
	}
	if inner, enclosed := stripEnclosingExpressionParentheses(expression); enclosed {
		return groupPropertyExpression(ctx, inner)
	}
	op := splitRowOperation(ctx, expression, nil)
	return op.kind == rowArithmeticOperation &&
		groupPropertyExpression(ctx, op.left) && groupPropertyExpression(ctx, op.right)
}
