package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// traverseFromNode traverses from a specific node rather than finding start nodes by label.
// A walk may start only from a node its own pattern admits as a row, whichever
// route bound it: a node bound by an earlier clause, an indexed end seed whose
// walk runs reversed, or a chain segment's start. pipelineNodeMatchesPattern is
// that one acceptance test (every required label, the inline properties and the
// query's own node visibility), so a walk from a known node keeps exactly the
// admission a start-side scan applies instead of a second, partial copy of it.
// The reversed walk of an end-seeded pattern admits the original end node here,
// which is why an indexed end seed cannot become a row the end pattern itself
// would reject.
func (e *StorageExecutor) traverseFromNode(traversalCtx context.Context, startNode *storage.Node, match *TraversalMatch) []PathResult {
	return e.traverseFromNodeYield(traversalCtx, startNode, match, nil)
}

// traverseFromNodeYield shares traversal admission and expansion with collecting
// callers while allowing a consumer to stop after an accepted complete path.
func (e *StorageExecutor) traverseFromNodeYield(traversalCtx context.Context, startNode *storage.Node, match *TraversalMatch, yield func(PathResult) bool) []PathResult {
	return e.traverseFromNodeWithContext(traversalCtx, startNode, match, nil, yield)
}

func (e *StorageExecutor) traverseFromNodeWithContext(traversalCtx context.Context, startNode *storage.Node, match *TraversalMatch, ctx *TraversalContext, yield func(PathResult) bool) []PathResult {
	if !e.pipelineNodeMatchesPattern(traversalCtx, startNode, match.StartNode) {
		return nil
	}
	if ctx == nil {
		ctx = e.newTraversalContext(traversalCtx, startNode, &match.Relationship)
	} else {
		// The fixed segment owns these maps and options for an entire
		// window. Reset only source-local traversal state.
		ctx.startNode = startNode
		ctx.limit, ctx.resultCount, ctx.deepest = 0, 0, 0
	}
	ctx.pathYield = yield
	ctx.hopYield = match.hopYield
	ctx.edgeWhere = match.edgeWhere
	ctx.endNodeID = walkEndNodeID(match, startNode)
	// Single-segment traversals (including each segment of a chain) share the
	// planner's endpoint/relationship read analysis so the header and
	// labels-only fast paths apply to chained patterns too (#1110).
	ctx.endpointsNeedOnlyExist = traversalEndpointsNeedOnlyExist(match)
	ctx.nodeProperties = match.endpointProperties
	ctx.endpointMemo = match.endpointMemo
	if match.endpointBatch != nil {
		ctx.nodeCache = match.endpointBatch
	}
	ctx.endpointsNeedOnlyLabels = traversalEndpointsNeedOnlyLabels(match)
	ctx.relationshipsNeedOnlyHeaders = traversalRelationshipsNeedOnlyHeaders(traversalCtx, match)
	ctx.pinnedRelationship = match.pinnedRelationship
	ctx.pinnedByStart = match.pinnedByStart
	return e.findPaths(ctx, startNode, []*storage.Node{startNode}, []*storage.Edge{}, 0, &match.EndNode, nil)
}

// newTraversalContext is the depth-first search state for relationship
// pattern rel from startNode: its types, properties, direction and length
// bounds, the statement's temporal viewport, and traversalCtx for
// cancellation.
func (e *StorageExecutor) newTraversalContext(traversalCtx context.Context, startNode *storage.Node, rel *RelationshipPattern) *TraversalContext {
	ctx := &TraversalContext{
		startNode:     startNode,
		relTypes:      rel.Types,
		relTypeSet:    buildRelTypeSet(rel.Types),
		relProperties: rel.Properties,
		direction:     rel.Direction,
		minHops:       rel.MinHops,
		maxHops:       rel.MaxHops,
		usedEdges:     make(map[storage.EntityIdentity]bool),
		nodeCache:     make(map[storage.NodeID]*storage.Node),
		cancelCtx:     traversalCtx,
		repeatable:    repeatableElements(traversalCtx),
	}
	if viewport, ok := TemporalViewportFromContext(traversalCtx); ok {
		ctx.temporalViewport = viewport
		if checker, canCheck := e.getStorage(traversalCtx).(temporalCurrentNodeChecker); canCheck {
			ctx.temporalChecker = checker
		}
	}
	return ctx
}
