package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineOptionalGroupSource handles an optional expand over a bound endpoint
// when a terminal grouping consumes the rows. It uses the same walker and
// endpoint windows as a fixed chain, preserving a left row on a miss.
func (e *StorageExecutor) pipelineOptionalGroupSource(ctx context.Context, rows []pipelineRow, clause pipelineClause, tail []pipelineClause) (pipelineRowSource, bool) {
	if len(rows) < 32 || len(tail) != 1 || tail[0].kind != pipelineClauseReturn ||
		!pipelineClauseGroupsSource(ctx, tail[0]) || pipelineMutationSourcesEnabled(ctx) {
		return nil, false
	}
	optional := optionalMatchShapeFor(ctx, clause.text)
	texts := matchTextsFor(ctx, clause.text, "OPTIONAL MATCH")
	if optional.shortest || optional.edgeEndpoints || optional.repeatable || texts.where != "" || len(texts.parts) != 1 ||
		extractPathAssignmentVariable(texts.pattern) != "" {
		return nil, false
	}
	// The form alone, without values: no row is bound here, so a value of the row in the
	// brackets would fail, and the statement with it, although the ordinary way answers
	// (N152-1514). None is needed: chainFrontierReader takes no pattern with a value.
	match := e.parseTraversalPatternStructure(ctx, texts.pattern)
	if match == nil || match.IsChained {
		return nil, false
	}
	if match.StartNode.variable == "" || match.EndNode.variable == "" || match.StartNode.variable == match.EndNode.variable {
		return nil, false
	}
	if _, bound := rows[0][match.StartNode.variable]; !bound {
		match = reverseTraversalMatch(match)
		if match == nil {
			return nil, false
		}
	}
	start, end, relationship := match.StartNode.variable, match.EndNode.variable, match.Relationship.Variable
	match.endpointProperties = traversalSourceProperties(ctx, match.EndNode, "", tail, "")
	if match.endpointProperties == nil || containsString(match.endpointProperties, "has_embedding") {
		return nil, false
	}
	match.UnusedPropertyVariables = e.traversalUnusedPropertyVariablesForTail(ctx, match, "", tail)
	match.endpointMemo = e.newTraversalEndpointMemo(ctx)
	frontier := e.chainFrontierReader(ctx, match, len(rows), true)
	if frontier == nil {
		return nil, false
	}
	nodes := make([]*storage.Node, len(rows))
	for index, row := range rows {
		value, bound := row[start]
		_, endBound := row[end]
		_, relationshipBound := row[relationship]
		if !bound || endBound || (relationship != "" && relationshipBound) {
			return nil, false
		}
		if value != nil {
			node, ok := value.(*storage.Node)
			if !ok {
				return nil, false
			}
			nodes[index] = node
		}
	}

	return func(yield func(pipelineRow) bool) bool {
		bound := make(pipelineRow)
		seeds := initialChainPaths(nodes)
		windowEnd := 0
		for index, row := range rows {
			if index == windowEnd {
				loaded, valid := frontier.load(seeds[index:])
				if !valid {
					return false
				}
				windowEnd = index + loaded
			}
			clear(bound)
			for name, value := range row {
				bound[name] = value
			}
			matched, keepGoing := false, true
			if source := nodes[index]; source != nil {
				e.traverseFromNodeYield(ctx, source, match, func(path PathResult) bool {
					matched = true
					bound[end] = path.Nodes[1]
					if relationship != "" {
						bound[relationship] = path.Relationships[0]
					}
					keepGoing = yield(bound)
					return keepGoing
				})
			}
			if getExpressionFailure(ctx) != nil || ctx.Err() != nil {
				return false
			}
			if !matched {
				bound[end] = nil
				if relationship != "" {
					bound[relationship] = nil
				}
				keepGoing = yield(bound)
			}
			if !keepGoing {
				return true
			}
		}
		return true
	}, true
}
