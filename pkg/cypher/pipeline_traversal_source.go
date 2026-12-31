package cypher

import (
	"context"
	"errors"
	"math"
	"sort"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// pipelineTraversalSource feeds fixed-length relationship MATCH rows directly
// to the next operator. In particular, aggregation and Bolt projection must
// not first collect a graph-sized PathResult or binding-map slice.
func (e *StorageExecutor) pipelineTraversalSource(ctx context.Context, input pipelineRowSource, clause *matchClauseShape, hint pipelineMatchPhysicalHint) (pipelineRowSource, bool, error) {
	if materialize, _ := ctx.Value(traversalMaterializeKey{}).(bool); materialize {
		return nil, false, nil
	}
	// Keep the existing bounded/top-k physical operators for LIMIT and ORDER.
	if hint.readTail == nil || hint.orderExpr != "" || hint.needed.known {
		return nil, false, nil
	}
	if !clause.relationship {
		return nil, false, nil
	}
	ordered := !hint.orderedFirstTail && clauseTailFor(ctx, hint.readTail).orders(ctx)
	groupedReturn := len(hint.readTail) == 1 && hint.readTail[0].kind == pipelineClauseReturn &&
		pipelineClauseGroupsSource(ctx, hint.readTail[0])
	groupedWith := len(hint.readTail) == 2 && hint.readTail[0].kind == pipelineClauseWith &&
		hint.readTail[1].kind == pipelineClauseReturn && pipelineClauseGroupsSource(ctx, hint.readTail[0])
	if ordered && !groupedReturn && !groupedWith {
		return nil, false, nil
	}
	pattern, where := clause.pattern, clause.where
	if len(clause.parts) != 1 {
		return nil, false, nil
	}
	if viewport, _ := TemporalViewportFromContext(ctx); viewport.Enabled() {
		return nil, false, nil
	}
	// Admission has no input row. Inspect syntax through the shared reader;
	// the scan planner retains the existing property-seeded access paths.
	shape := clause.traversalStructure(ctx, e)
	if shape != nil && shape.IsChained && groupedReturn {
		return e.pipelineChainedGroupingSource(ctx, input, clause, hint)
	}
	if shape == nil || shape.IsChained || shape.Relationship.VariableLength || shape.Relationship.MinHops != 1 || shape.Relationship.MaxHops != 1 {
		return nil, false, nil
	}
	// Selected paths have their own dispatcher, even when their text contains
	// a fixed relationship segment. A preliminary parse of inline properties
	// would evaluate row-bound expressions before the input row exists.
	if strings.Contains(where, pathSelectorFunction) || strings.Contains(where, repeatableElementsFunction) {
		return nil, false, nil
	}
	initialPlan := planPipelineTraversalScan(shape, where, nil)
	if initialPlan.access == traversalSeededAccess {
		return nil, false, nil
	}
	pathVariable := extractPathAssignmentVariable(pattern)
	store := e.getStorage(ctx)
	// A terminal grouping sorts its own output. A native traversal can
	// batch projected endpoints while keeping a selective label seed.
	// A broad label can still use a type scan when that costs less work.
	metadata, readOnly := statementReadsMetadata(ctx)
	nativeGroup := (groupedReturn || groupedWith) && metadata && readOnly && storage.SupportsQueryNodeSelection(store)
	labelGroup := nativeGroup && initialPlan.access == traversalLabelScan && memoryScopeFromContext(ctx) == nil
	var endpointEstimate int
	if labelGroup {
		endpointEstimate = broadGroupingTypeScanPopulation(ctx, store, shape)
	}
	batchable := false
	if nativeGroup && (initialPlan.access == traversalTypeScan || labelGroup) {
		startDemand := traversalSourceProperties(ctx, shape.StartNode, where, hint.readTail, pathVariable)
		endDemand := traversalSourceProperties(ctx, shape.EndNode, where, hint.readTail, pathVariable)
		headersOnly := startDemand != nil && len(startDemand) == 0 && endDemand != nil && len(endDemand) == 0
		batchable = headersOnly || labelGroup && startDemand != nil && endDemand != nil &&
			!containsString(startDemand, "has_embedding") && !containsString(endDemand, "has_embedding")
	}
	broadLabel := endpointEstimate > 0 && batchable
	if ordered && !batchable {
		return nil, false, nil
	}
	predicate := prepareRowPredicate(where)
	endpoints := e.newRelationshipEndpointReader(store)
	return func(yield func(pipelineRow) bool) bool {
		valid := true
		// Only a runtime seeded continuation needs these planning estimates.
		// Reuse them across this iterator's rows, never across invocations.
		seededHint := hint
		endpointValues := &endpointPropertyCache{}
		current := make(pipelineRow)
		completed := input(func(row pipelineRow) bool {
			// Validate the common MATCH contract before choosing either a scan
			// or its runtime seeded continuation, as the materializing dispatcher does.
			if err := validateBoundNodeVariables([]pipelineRow{row}, clause.variables); err != nil {
				recordExpressionFailure(ctx, err)
				valid = false
				return false
			}
			plan := planPipelineTraversalScan(shape, where, row)
			if plan.access == traversalSeededAccess {
				if seededHint.statistics == nil {
					seededHint.statistics = &traversalSeedStatistics{}
				}
				rows, _, err := e.pipelineApplySeededTraversalMatch(ctx, []pipelineRow{row}, clause, seededHint)
				if err != nil {
					recordExpressionFailure(ctx, err)
					valid = false
					return false
				}
				for _, selected := range rows {
					if !yield(selected) {
						return false
					}
				}
				return true
			}
			if broadLabel && plan.access == traversalLabelScan {
				plan.access = traversalTypeScan
			}
			rowCtx := withValueBindings(ctx, row)
			match := e.parseTraversalPattern(rowCtx, pattern)
			if match == nil {
				valid = false
				return false
			}
			match.PathVariable = pathVariable
			match.UnusedPropertyVariables = e.traversalUnusedPropertyVariablesForTail(ctx, match, where, hint.readTail)
			startProperties := traversalSourceProperties(ctx, match.StartNode, where, hint.readTail, pathVariable)
			endProperties := traversalSourceProperties(ctx, match.EndNode, where, hint.readTail, pathVariable)
			// Only metadata-only nodes enter this fixed-size cache; arbitrary
			// property bodies are never retained between rows.
			headers := make(map[storage.NodeID]*storage.Node)
			load := func(id storage.NodeID, properties []string) (*storage.Node, error) {
				if properties != nil && len(properties) == 0 && headers[id] != nil {
					return headers[id], nil
				}
				node, err := endpoints.readRetained(ctx, id, properties)
				if err == nil && node != nil && properties != nil && len(properties) == 0 {
					if len(headers) == 1024 {
						clear(headers)
					}
					headers[id] = node
				}
				return node, err
			}
			bind := func(name string, value interface{}) bool {
				if name == "" {
					return true
				}
				if previous, exists := current[name]; exists {
					return pipelineBindingValuesEqual(previous, value)
				}
				current[name] = value
				return true
			}
			emit := func(edge *storage.Edge, startID, endID storage.NodeID, load func(storage.NodeID, []string) (*storage.Node, error)) error {
				clear(current)
				for name, value := range row {
					current[name] = value
				}
				current[endpointPropertyCacheKey] = endpointValues
				// Check bound identities before any property read.
				for _, endpoint := range []struct {
					variable string
					id       storage.NodeID
				}{{match.StartNode.variable, startID}, {match.EndNode.variable, endID}} {
					if bound, ok := pipelineBoundNode(row, endpoint.variable); ok {
						id, valid := bound.Identity().NodeLookupID(store)
						if !valid || id != endpoint.id {
							return nil
						}
					}
				}
				start, err := load(startID, startProperties)
				if err != nil || start == nil || !e.matchesEndPattern(start, &match.StartNode) {
					return nil
				}
				end, err := load(endID, endProperties)
				if err != nil || end == nil || !e.matchesEndPattern(end, &match.EndNode) {
					return nil
				}
				if !bind(match.StartNode.variable, start) || !bind(match.EndNode.variable, end) || !bind(match.Relationship.Variable, edge) {
					return nil
				}
				if pathVariable != "" {
					path := PathResult{Nodes: []*storage.Node{start, end}, Relationships: []*storage.Edge{edge}, Length: 1}
					if !bind(pathVariable, e.pathContextRowValue(ctx, &path)) {
						return nil
					}
				}
				if where != "" && !predicate.holds(e, rowCtx, current) {
					return getExpressionFailure(ctx)
				}
				if !yield(current) {
					return storage.ErrIterationStopped
				}
				return nil
			}
			// A short window shares a native read view without holding user
			// property values from a whole traversal.
			batchable := batchable && (plan.access == traversalTypeScan || plan.access == traversalLabelScan)
			const maxBatchBytes = 512 << 10
			maxBatchEdges := 2048
			var batchProperties []string
			if batchable {
				batchProperties = append([]string{}, startProperties...)
				for _, name := range endProperties {
					batchProperties = appendUniquePipelineBinding(batchProperties, name)
				}
				if len(batchProperties) != 0 {
					maxBatchEdges = 512
				}
			}
			// Runtime pattern bindings define the projection for this row.
			// Never use a prior row's endpoint images for a different demand.
			var memo *traversalEndpointMemo
			batchEstimate := endpointEstimate
			reuseEndpoints := broadLabel
			if batchable && !reuseEndpoints && plan.access == traversalTypeScan &&
				len(match.Relationship.Types) == 1 && len(batchProperties) == 0 &&
				memoryScopeFromContext(ctx) == nil {
				edges, err := store.EdgeCountByType(ctx, match.Relationship.Types[0])
				if err == nil && edges >= int64(4*maxBatchEdges) {
					reuseEndpoints = true
					batchEstimate = int(min(edges, int64(math.MaxInt)))
				}
			}
			if reuseEndpoints && batchable {
				memo = e.newTraversalEndpointMemo(ctx)
				if memo != nil {
					const broadMemoLimit = 12 << 20
					memo.left = broadMemoLimit
				}
			}
			var batch []traversalEdgeBatchRow
			var batchBytes int64
			flush := func() error {
				if len(batch) == 0 {
					return nil
				}
				images, err := readTraversalBatchEndpoints(ctx, store, batch, batchProperties, batchEstimate, memo)
				if err != nil {
					return err
				}
				loadBatch := func(id storage.NodeID, _ []string) (*storage.Node, error) {
					return images[id], nil
				}
				for _, row := range batch {
					if err := emit(row.edge, row.start, row.end, loadBatch); err != nil {
						return err
					}
				}
				clear(batch)
				batch = batch[:0]
				batchBytes = 0
				return nil
			}
			err := plan.visitEdges(rowCtx, e, match, func(edge *storage.Edge, start, end storage.NodeID) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(match.Relationship.Types) > 0 && !containsString(match.Relationship.Types, edge.Type) || !e.edgeMatchesProps(edge, match.Relationship.Properties) {
					return nil
				}
				if !batchable {
					return emit(edge, start, end, load)
				}
				bytes := storage.EstimateEdgeReadCacheBytes(edge)
				if len(batch) == maxBatchEdges || bytes > maxBatchBytes-batchBytes {
					if err := flush(); err != nil {
						return err
					}
				}
				if bytes > maxBatchBytes {
					return emit(edge, start, end, load)
				}
				batchBytes += bytes
				batch = append(batch, traversalEdgeBatchRow{edge: edge, start: start, end: end})
				return nil
			})
			if err == nil {
				err = flush()
			}
			if err != nil {
				if !errors.Is(err, storage.ErrIterationStopped) {
					recordExpressionFailure(ctx, err)
					valid = false
				}
				return false
			}
			return true
		})
		return completed && valid
	}, true, nil
}

// A labelled seek is normally more selective than a type scan. A broad
// label with a bounded type-to-seed ratio pays for one ordered scan instead
// of opening an adjacency reader at every node. Both endpoints still have to
// satisfy their original labels in the row admission. Return the population
// estimate so each batch can apply admission at the scan's scale.
func broadGroupingTypeScanPopulation(ctx context.Context, store storage.Engine, match *TraversalMatch) int {
	if len(match.StartNode.labels) != 1 || len(match.Relationship.Types) != 1 {
		return 0
	}
	nodes, answer, err := countStoreRead(ctx, store, storage.CountStoreReadRequest{Kind: storage.CountStoreNodesByLabel, Name: match.StartNode.labels[0], Estimate: true})
	if err != nil || !answer.available() || nodes < 8192 {
		return 0
	}
	edges, err := store.EdgeCountByType(ctx, match.Relationship.Types[0])
	if err != nil || edges <= 0 || edges/6 > nodes {
		return 0
	}
	return int(min(nodes, int64(math.MaxInt)))
}

// traversalSourceProperties is the projection a traversal endpoint asks storage
// for: the demand of the endpoint's inline map and WHERE plus the read-only
// clauses after the MATCH, read from the one owner a label scan reads too
// (pipelineNodePropertyDemand). A path variable exposes the whole node, so the
// endpoint keeps every body, as it does when ctx's statement was canceled
// before the demand was complete.
func traversalSourceProperties(ctx context.Context, node nodePatternInfo, where string, tail []pipelineClause, pathVariable string) []string {
	if pathVariable != "" {
		return nil
	}
	if node.variable == "" && ctx.Err() == nil {
		// No later expression can address an anonymous endpoint. Only its
		// inline pattern can demand properties when no path is returned.
		properties := make([]string, 0, len(node.properties))
		for name := range node.properties {
			properties = append(properties, name)
		}
		sort.Strings(properties)
		return properties
	}
	properties, complete := pipelineNodePropertyDemand(ctx, node.variable, where, node.properties, tail)
	if !complete {
		return nil
	}
	return properties
}
