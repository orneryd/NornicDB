package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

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

			bound := make(pipelineRow, len(row)+len(names.variables))
			keepGoing := true
			e.traverseChainedGraphYield(rowCtx, match, nil, func(path PathResult) bool {
				clear(bound)
				for name, value := range row {
					bound[name] = value
				}
				if name := match.StartNode.variable; name != "" {
					bound[name] = path.Nodes[0]
				}
				for index, segment := range match.Segments {
					if name := segment.ToNode.variable; name != "" {
						bound[name] = path.Nodes[index+1]
					}
					if name := segment.Relationship.Variable; name != "" {
						bound[name] = path.Relationships[index]
					}
				}
				keepGoing = yield(bound)
				return keepGoing
			})
			valid = getExpressionFailure(rowCtx) == nil && ctx.Err() == nil
			return valid && keepGoing
		})
		return valid
	}, true, nil
}
