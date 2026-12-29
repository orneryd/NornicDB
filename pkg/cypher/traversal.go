// Package cypher provides graph traversal operations for NornicDB.
// This file implements relationship pattern matching, variable-length paths,
// and shortest path algorithms for Neo4j-compatible traversal queries.

package cypher

import (
	"context"
	"errors"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

// VarLengthUnboundedMaxHops is the depth cap applied when a variable-length
// relationship pattern is written without an explicit upper bound — for
// example `[*]`, `[*..]`, or `[*N..]`. The previous defaults (10 and 100) were
// surprising in practice: BFS traversals silently returned no rows on graphs
// whose actual diameter exceeded the cap. This sentinel is large enough that
// it acts effectively unbounded for any realistic graph (BFS terminates when
// the frontier is exhausted) while still keeping the field a plain int so all
// downstream `>=` comparisons stay correct.
const VarLengthUnboundedMaxHops = 1 << 24 // ~16.7M

// PathResult represents a path through the graph
type PathResult struct {
	Nodes          []*storage.Node
	Relationships  []*storage.Edge
	Length         int
	SegmentLengths []int
}

// TraversalContext holds state during graph traversal
type TraversalContext struct {
	edgeEndpoints map[storage.NodeID]*storage.Edge
	probeFirst    bool
	// pathYield consumes complete paths and returns false to stop expansion.
	pathYield        func(PathResult) bool
	startNode        *storage.Node
	endNode          *storage.Node
	relTypes         []string // Allowed relationship types (empty = any)
	relTypeSet       map[string]struct{}
	relProperties    map[string]interface{}
	edgeWhere        map[string]any
	direction        string // "outgoing", "incoming", "both"
	minHops          int
	maxHops          int
	usedEdges        map[storage.EntityIdentity]bool
	edgePopulation   int
	endpointMemo     *traversalEndpointMemo
	nodeProperties   []string                         // nil requires full entities; otherwise only demanded fields
	nodeCache        map[storage.NodeID]*storage.Node // Cache for batch-fetched nodes
	limit            int                              // OPTIMIZATION: Early termination limit (0 = no limit)
	resultCount      int                              // Count of results found so far
	temporalViewport TemporalViewport
	temporalChecker  temporalCurrentNodeChecker
	// cancelCtx is the required originating statement context. Every production
	// initializer supplies it; private zero-value traversal states are invalid.
	// DFS entry and sibling expansion retain its cancellation and ownership.
	cancelCtx            context.Context
	cancelDone           <-chan struct{}
	cancelParentDone     <-chan struct{}
	cancelInitialized    bool
	cancellationObserved bool
	// memory is the traversal's account in the statement's memory scope,
	// resolved once from cancelCtx (#1343).
	memory         memoryAccount
	memoryResolved bool
	// endNodeID, when set, is the only node a path may end at (a shortestPath
	// pair, #863).
	endNodeID storage.NodeID
	// deepest is the greatest depth the search reached.
	deepest int
	// endpointsNeedOnlyExist is set when nothing in the statement reads the
	// nodes the traversal reaches (traversalEndpointsNeedOnlyExist).
	endpointsNeedOnlyExist bool
	// endpointsNeedOnlyLabels is set when the nodes the traversal reaches
	// need only their labels checked: a labelled, property-less endpoint
	// with no path variable exposing it (traversalEndpointsNeedOnlyLabels).
	// The traversal retains ID + labels after the canonical visibility read.
	endpointsNeedOnlyLabels bool
	// relationshipsNeedOnlyHeaders is set when nothing in the statement reads
	// the relationships' properties (traversalRelationshipsNeedOnlyHeaders).
	relationshipsNeedOnlyHeaders bool
	// repeatable lets a path repeat relationships: a walk, under MATCH
	// REPEATABLE ELEMENTS (repeatable_elements.go).
	repeatable bool
	// pinnedRelationship, when set, is the only relationship the path's first
	// step may traverse. Its start nodes are that relationship's own endpoints
	// (pinRelationshipSeeds), so the step lists no adjacency.
	pinnedRelationship *storage.Edge
	pinnedByStart      map[storage.EntityIdentity][]*storage.Edge
}

// traversalEndpointsNeedOnlyExist reports whether the nodes a traversal
// reaches are needed only to exist and be visible: the end node is anonymous
// with no labels or property map, and no path variable exposes the nodes.
// The traversal checks canonical query visibility before retaining a header.
func traversalEndpointsNeedOnlyExist(match *TraversalMatch) bool {
	if match.IntermediateNode {
		return false
	}
	return !match.IsChained && match.PathVariable == "" && match.EndNode.variable == "" &&
		len(match.EndNode.labels) == 0 && len(match.EndNode.properties) == 0
}

// traversalEndpointsNeedOnlyLabels reports whether the nodes a traversal
// reaches need only their labels checked: a labelled endpoint with no inline
// property map, no path variable exposing the node, and either an anonymous
// endpoint variable or a named one whose properties no later clause reads
// (match.UnusedPropertyVariables). The traversal retains ID + labels after
// checking canonical query visibility (#1110).
func traversalEndpointsNeedOnlyLabels(match *TraversalMatch) bool {
	if match.IntermediateNode {
		return false
	}
	if match.IsChained || match.PathVariable != "" ||
		len(match.EndNode.labels) == 0 || len(match.EndNode.properties) > 0 {
		return false
	}
	if match.EndNode.variable == "" {
		return true
	}
	return match.UnusedPropertyVariables[match.EndNode.variable]
}

// traversalRelationshipsNeedOnlyHeaders reports whether a traversal needs
// its relationships only for their ID, type and endpoints: the relationship
// is anonymous with no property map and no path variable exposes it. The
// traversal then asks the storage read for headers only, so it can answer
// without reading the relationship records. An internal name of an anonymous
// one (pipelineNamedMatch) is there for its identity only.
func traversalRelationshipsNeedOnlyHeaders(ctx context.Context, match *TraversalMatch) bool {
	variable := match.Relationship.Variable
	return len(match.edgeWhere) == 0 && !match.IsChained && match.PathVariable == "" && len(match.Relationship.Properties) == 0 &&
		(variable == "" || match.UnusedPropertyVariables[variable] ||
			pipelineMutationSourcesEnabled(ctx) && strings.HasPrefix(variable, patternElementPrefixIn(ctx)))
}

// profileKindExpand names the relationship expansion a PROFILE statement
// actually performed: the plan operator that claims it.
const profileKindExpand = "Expand"

// adjacencyDirectionName names the direction an adjacency request selected, as
// the profile record spells it.
func adjacencyDirectionName(direction storage.AdjacentEdgeDirection) string {
	switch direction {
	case storage.AdjacentIncoming:
		return "incoming"
	case storage.AdjacentBoth:
		return "both"
	case storage.AdjacentBetween:
		return "between"
	}
	return "outgoing"
}

// recordAdjacentPopulation reports the entries one adjacency read handed over,
// as the Expand the statement performed: each entry is one entity read, and the
// record keeps the direction the request selected and the relationship types it
// asked the reader for. It is the one recorder for both a traversal step's
// typed read and the identity graph reader the algorithms and path expanders
// read through, so one physical read is reported once - where the reader hands
// the entries over, before it projects identities or a consumer applies its own
// type selection. Resolving the observer and formatting the detail happen only
// while the statement is profiled, so an ordinary statement pays one observer
// lookup and allocates nothing.
func recordAdjacentPopulation(ctx context.Context, request storage.AdjacentEdgeRead, edges []*storage.Edge) {
	if queryprofile.FromContext(ctx) == nil {
		return
	}
	detail := adjacencyDirectionName(request.Direction)
	if len(request.Types) > 0 {
		detail += ":" + strings.Join(request.Types, "|")
	}
	queryprofile.Access(ctx, profileKindExpand, detail).Add(int64(len(edges)), int64(len(edges)))
}

// traversalEdges lists the relationships a traversal step expands from node in
// direction ("outgoing" or "incoming"). The pattern's types select them at the
// storage read, so a step lists only the relationships its type can match, and
// headers are requested when the statement needs no relationship properties.
func (e *StorageExecutor) traversalEdges(ctx *TraversalContext, nodeID storage.NodeID, direction storage.AdjacentEdgeDirection) []*storage.Edge {
	request := storage.AdjacentEdgeRead{
		Direction:           direction,
		Node:                nodeID,
		Types:               ctx.relTypes,
		Headers:             ctx.relationshipsNeedOnlyHeaders,
		ProbeFirst:          ctx.probeFirst,
		EstimatedPopulation: ctx.edgePopulation,
	}
	if ctx.maxHops == 1 && ctx.endNodeID != "" {
		other, valid := storage.EntityIdentityFromKey(string(ctx.endNodeID)).NodeLookupID(e.getStorage(ctx.cancelCtx))
		if !valid {
			return nil
		}
		request.Other = other
	}
	edges, err := readMutationAdjacentEdges(ctx.cancelCtx, e.getStorage(ctx.cancelCtx), statementAdjacentRead(ctx.cancelCtx, request))
	if err == nil {
		err = ctx.cancelCtx.Err()
	}
	if err != nil {
		recordExpressionFailure(ctx.cancelCtx, err)
		return edges
	}
	// A PROFILE statement counts the relationships this typed read returned:
	// each entry is one entity read, and the record keeps the direction and the
	// types the read selected. A read that failed returned no entry and the
	// statement fails with it.
	recordAdjacentPopulation(ctx.cancelCtx, request, edges)
	return edges
}

func buildRelTypeSet(relTypes []string) map[string]struct{} {
	if len(relTypes) <= 1 {
		return nil
	}
	set := make(map[string]struct{}, len(relTypes))
	for _, relType := range relTypes {
		set[relType] = struct{}{}
	}
	return set
}

// RelationshipPattern represents a parsed relationship pattern
type RelationshipPattern struct {
	Variable       string   // r in [r:TYPE]
	Types          []string // TYPE in [r:TYPE|OTHER]
	Direction      string   // "outgoing" (-[r]->), "incoming" (<-[r]-), "both" (-[r]-)
	MinHops        int      // min in [*min..max]
	MaxHops        int      // max in [*min..max]
	VariableLength bool     // whether the pattern explicitly uses `*`
	Properties     map[string]interface{}
}

// parseRelationshipPattern parses patterns like -[r:TYPE {props}]->
func (e *StorageExecutor) parseRelationshipPattern(ctx context.Context, pattern string) (*RelationshipPattern, error) {
	return readRelationshipPattern(ctx, pattern, e.parsePropertyMap)
}

// relationshipArrows classifies the existing endpoint markers together so a
// two-headed relationship retains the same both-direction semantics everywhere.
func relationshipArrows(pattern string) (direction string, incoming, outgoing bool) {
	incoming = strings.HasPrefix(pattern, "<-")
	outgoing = strings.HasSuffix(pattern, "->")
	switch {
	case incoming && outgoing:
		return "both", incoming, outgoing
	case incoming:
		return "incoming", incoming, outgoing
	case outgoing:
		return "outgoing", incoming, outgoing
	default:
		return "both", incoming, outgoing
	}
}

func readRelationshipPattern(ctx context.Context, pattern string, properties patternPropertyReader) (*RelationshipPattern, error) {
	direction, hasIncomingArrow, hasOutgoingArrow := relationshipArrows(pattern)
	result := &RelationshipPattern{Direction: direction, MinHops: 1, MaxHops: 1, Properties: make(map[string]interface{})}
	if hasIncomingArrow {
		pattern = pattern[2:]
	} else if strings.HasPrefix(pattern, "-") {
		pattern = pattern[1:]
	}
	if hasOutgoingArrow {
		pattern = pattern[:len(pattern)-2]
	} else if strings.HasSuffix(pattern, "-") {
		pattern = pattern[:len(pattern)-1]
	}

	// Extract [r:TYPE {props}] part, read outside backticks: a quoted type
	// may hold any character, a * or : included (#879, #907).
	if strings.HasPrefix(pattern, "[") && strings.HasSuffix(pattern, "]") {
		declaration := relationshipDeclarationOf(pattern[1 : len(pattern)-1])

		// Variable length: [*], [*2], [*1..3], [*2..], [*..5].
		if declaration.hasLength {
			result.VariableLength = true
			spec := declaration.length
			hasRange := strings.Contains(spec, "..")
			switch {
			case spec == "":
				// `[*]` — fully unbounded.
				result.MinHops = 1
				result.MaxHops = VarLengthUnboundedMaxHops
			case hasRange:
				parts := strings.SplitN(spec, "..", 2)
				result.MinHops = 1
				if parts[0] != "" {
					result.MinHops, _ = strconv.Atoi(parts[0])
				}
				if parts[1] != "" {
					result.MaxHops, _ = strconv.Atoi(parts[1])
				} else {
					// `[*N..]` — open-ended upper bound.
					result.MaxHops = VarLengthUnboundedMaxHops
				}
			default:
				result.MinHops, _ = strconv.Atoi(spec)
				result.MaxHops = result.MinHops
			}
		}

		// Property maps are valid with or without a relationship type, e.g.
		// [r {name: 'value'}] and [r:TYPE {name: 'value'}].
		if declaration.properties != "" {
			var err error
			result.Properties, err = properties(ctx, declaration.properties, true)
			if err != nil {
				return nil, err
			}
		}
		result.Variable = declaration.variable
		result.Types = declaration.types
	}

	return result, nil
}

// walkEndNodeID is the one node a walk that starts at startNode may end at: the
// end node a pipeline row already bound, or, for a pattern that names one
// variable at both ends, the walk's own start node. findPaths rejects every
// other endpoint before it counts toward the traversal limit, so the endpoint
// identity decides the paths and a LIMIT may stop the walk as soon as one
// qualifying path exists.
func walkEndNodeID(match *TraversalMatch, startNode *storage.Node) storage.NodeID {
	if !match.IsChained && match.StartNode.variable != "" && match.StartNode.variable == match.EndNode.variable {
		if startNode == nil {
			return ""
		}
		return storage.NodeID(startNode.IdentityKey())
	}
	return match.boundEndNodeID
}

// executeMatchWithRelationshipsWithPathSeeded is the single traversal entry
// with an additional endSeedNodes parameter. When a pipeline row already binds
// the pattern's end-node variable (but not its start-node variable), the
// caller passes that node here so the traversal starts from the known
// endpoint and walks backwards, instead of expanding the pattern over every
// relationship in the store and joining the bound value afterward. seedNodes
// (start-side) takes priority when both are supplied. relationship, when the
// caller's own id / elementId lookup supplies it, is the one relationship the
// pattern may walk: the traversal then starts from that relationship's own
// endpoints and lists no adjacency.
// hint carries the pipeline's downstream row requirements: the read-only tail
// used for property projection, the early limit, and the enclosing MATCH
// invocation's statistics memo, which the seed estimates reuse.
func (e *StorageExecutor) executeMatchWithRelationshipsWithPathSeeded(ctx context.Context, pattern string, whereClause string, returnItems []returnItem, seedNodes []*storage.Node, endSeedNodes []*storage.Node, relationship *storage.Edge, pathVariable string, hint pipelineMatchPhysicalHint) (*ExecuteResult, error) {
	result := &ExecuteResult{
		Columns: []string{},
		Rows:    [][]interface{}{},
		Stats:   &QueryStats{},
	}
	collector := newTraversalResultCollector(ctx, result)
	defer collector.close()

	// Parse the pattern: (a:Label)-[r:TYPE]->(b:Label)
	matches := e.parseTraversalPattern(ctx, pattern)
	if matches == nil {
		if err := getExpressionFailure(ctx); err != nil {
			return nil, err
		}
		return result, localizedError(localization.CypherMatchingTraversalPatternInvalid(pattern), nil)
	}
	if !matches.IsChained && len(seedNodes) > 0 && len(endSeedNodes) == 1 {
		matches.boundEndNodeID = storage.NodeID(endSeedNodes[0].IdentityKey())
	}
	returnItems = expandTraversalWildcardReturnItems(returnItems, matches, pathVariable)
	for _, item := range returnItems {
		result.Columns = append(result.Columns, item.column())
	}

	// Store the path variable for path functions (relationships(path), nodes(path), length(path))
	if pathVariable != "" {
		matches.PathVariable = pathVariable
	}
	// Record which pattern node variables' properties no later clause reads,
	// so a named labelled endpoint can load by ID + labels only (#1110). The
	// pipeline supplies the read-only clauses after this MATCH (readTail);
	// direct callers supply the RETURN items themselves.
	if hint.readTail != nil {
		matches.UnusedPropertyVariables = e.traversalUnusedPropertyVariablesForTail(ctx, matches, whereClause, hint.readTail)
		if matches.PathVariable == "" {
			if matches.IsChained {
				matches.segmentProperties = traversalChainPropertyDemand(ctx, matches.Segments, whereClause, hint.readTail)
			} else {
				matches.endpointProperties = traversalSourceProperties(ctx, matches.EndNode, whereClause, hint.readTail, "")
			}
		}
	} else {
		matches.UnusedPropertyVariables = e.unusedPropertyVariablesFor(ctx, pattern, matches, returnItems, whereClause)
	}
	if hint.needed.none() {
		return result, nil
	}
	if hint.needed.known && whereClause == "" {
		matches.TraversalLimit = hint.needed.rows
	}

	// A plain relationship count is answered from the counters when they can
	// (relationshipCountFromStore decides), instead of materializing paths.
	if whereClause == "" && pathVariable == "" && len(returnItems) == 1 {
		if count, ok, err := e.relationshipCountFromStore(ctx, matches, returnItems[0]); ok.available() {
			if err != nil {
				return nil, err
			}
			if err := collector.appendRow([]interface{}{count}); err != nil {
				return nil, err
			}
			return result, nil
		}
	}

	// ID and property seeks supply the first hop. A handled empty result
	// must never fall through to a type or adjacency scan.
	if !matches.IsChained {
		var candidates []*storage.Edge
		if relationship != nil {
			candidates = []*storage.Edge{relationship}
		} else {
			predicate := hint.relationshipSeedWhere
			if predicate == "" {
				predicate = whereClause
			}
			selected, handled, err := e.relationshipPropertySeeds(ctx, matches, predicate)
			if err != nil {
				return nil, err
			}
			if handled {
				if len(selected) == 0 {
					return result, nil
				}
				candidates = selected
			}
		}
		if len(candidates) > 0 {
			unbound := len(seedNodes) == 0 && len(endSeedNodes) == 0
			reverse := len(seedNodes) == 0 && len(endSeedNodes) > 0
			nodes, err := e.pinRelationshipSeeds(ctx, candidates, matches, unbound, reverse)
			if err != nil {
				return nil, err
			}
			if unbound {
				if len(nodes) == 0 {
					return result, nil
				}
				seedNodes = nodes
			}
		}
	}

	// OPTIMIZATION: If WHERE clause filters by id(startNode) = value, filter start nodes before traversal
	// This avoids traversing from all nodes when we only need one specific node
	var optimizedStartNodes []*storage.Node
	usedPropertyIndex := false
	// startDecided records that the start node's candidates were decided,
	// possibly as none: an index seek or the start-property pre-scan
	// answered. An empty answer means no path starts anywhere; scanning the
	// start label again would only find the same nothing.
	startDecided := false
	// Under a LIMIT the start nodes are read as they are needed. Without a WHERE
	// and properties any start is; otherwise one with a label or properties, which
	// no relationship type can seed.
	streamStart := hint.needed.known && !matches.IsChained && len(seedNodes) == 0 && len(endSeedNodes) == 0 && relationship == nil &&
		matches.pinnedRelationship == nil && matches.pinnedByStart == nil &&
		(whereClause == "" && len(matches.StartNode.properties) == 0 || planTraversalScan(matches).access == traversalLabelScan)
	// A bound end with an unbound start is the traversal seed when the
	// pattern can run backwards (traverseFromEndSeeds): searching the start side first, for
	// instance for every node whose property the WHERE requires to be non-null,
	// only finds a population the bound end reaches by its own relationships.
	endBound := len(seedNodes) == 0 && len(endSeedNodes) > 0 && matches.canSeedEnd()
	// Inline preparation without WHERE must not hydrate a common posting
	// merely to discard it after choosing the opposite endpoint. Existing
	// posting counts can prove a zero/single candidate seek before reading it.
	eagerInlineStart := false
	if len(seedNodes) == 0 && !endBound && whereClause == "" && !matches.IsChained && len(matches.StartNode.properties) > 0 {
		seek, planned, err := e.planPatternPropertySeek(ctx, matches.StartNode, e.getStorage(ctx))
		if err != nil {
			return nil, err
		}
		if planned {
			streamStart = false
			count, err := seek.estimate(ctx, 1)
			if err != nil {
				return nil, err
			}
			eagerInlineStart = count <= 1
		}
	}
	if len(seedNodes) > 0 {
		optimizedStartNodes = seedNodes
		usedPropertyIndex = true
	} else if !endBound && (whereClause != "" || eagerInlineStart) {
		// The start node's candidates come from the one node-pattern access
		// decision (collectPipelineIndexedNodeCandidates): an id seek, or the
		// most selective of the WHERE's and the start pattern's own indexed
		// predicates (NOR-414). The whole WHERE is applied to the paths
		// afterwards, so the seed may over-fetch but never under-fetch.
		if matches.StartNode.variable != "" || len(matches.StartNode.properties) > 0 {
			if nodes, _, used, idxErr := e.collectPipelineIndexedNodeCandidates(ctx, matches.StartNode, whereClause, pipelineMatchPhysicalHint{}); idxErr != nil {
				return nil, idxErr
			} else if used {
				optimizedStartNodes = nodes
				usedPropertyIndex = true
				startDecided = true
			}
			// An unindexed start-only predicate can still reject a seed
			// before any adjacency read. A failed scan is not a plan miss.
			if !usedPropertyIndex && !streamStart {
				nodes, used, err := e.tryCollectNodesFromStartPropertyScan(ctx, matches.StartNode, whereClause)
				if err != nil {
					return nil, err
				}
				if used {
					optimizedStartNodes = nodes
					startDecided = true
				}
			}
		}

	}

	// A chain's paths are filtered by the WHERE below; its conjuncts also
	// prune each path prefix as soon as they can be decided on it.
	matches.pruneWhere = whereClause
	// Only a fixed hop binds its variable to a single edge. A historical
	// traversal cannot use a current type posting to prove its properties.
	if rel := matches.Relationship; whereClause != "" && !matches.IsChained && !rel.VariableLength && rel.MinHops == 1 && rel.MaxHops == 1 {
		if viewport, active := TemporalViewportFromContext(ctx); !active || !viewport.Enabled() {
			matches.edgeWhere = e.relationshipWhereEqualityValues(ctx, rel.Variable, whereClause)
		}
	}

	// Unbound single segments compare both orientations here. A fixed chain
	// can also start at a single-candidate indexed inline end; the chooser limits that
	// case to at most one candidate before any reverse traversal starts.
	if len(seedNodes) == 0 && len(endSeedNodes) == 0 && matches.pinnedRelationship == nil && matches.pinnedByStart == nil &&
		(!matches.IsChained || matches.canSeedEnd() && len(matches.EndNode.properties) > 0) {
		endNodes, selected, err := e.chooseTraversalEndSeeds(ctx, matches, optimizedStartNodes, startDecided, whereClause, hint.statistics)
		if err != nil {
			return nil, err
		}
		if selected {
			endSeedNodes = endNodes
			optimizedStartNodes, startDecided = nil, len(endNodes) == 0
		}
	}

	// Execute traversal with optimized start nodes if available
	var paths []PathResult
	if endSeededPaths, endSeeded := e.traverseFromEndSeeds(ctx, matches, seedNodes, endSeedNodes, whereClause); endSeeded {
		// Final even when empty: a bound end node with no qualifying path must
		// not fall through to the store-wide scan below.
		paths = endSeededPaths
	} else if startDecided && len(optimizedStartNodes) == 0 {
		// The start node's access decision found no candidate: no path.
		paths = nil
	} else if len(optimizedStartNodes) > 0 {
		// Use optimized start nodes for non-chained traversal. Chained traversal uses
		// segment-aware expansion; feeding it through traverseGraphSequential can break
		// semantics because it ignores segment topology.
		if matches.IsChained && len(matches.Segments) > 1 {
			paths = e.traverseChainedGraph(ctx, matches, optimizedStartNodes)
		} else {
			viewport, _ := TemporalViewportFromContext(ctx)
			checker, _ := e.getStorage(ctx).(temporalCurrentNodeChecker)
			optimizedStartNodes = e.admitTraversalStartNodes(ctx, matches.StartNode, optimizedStartNodes)
			paths = e.traverseGraphSequential(ctx, matches, optimizedStartNodes, viewport, checker)
		}
		// Still need to apply WHERE clause filter (in case there are other conditions)
		if whereClause != "" {
			paths = e.filterPathsByWhere(ctx, paths, matches, whereClause, nil, 0)
		}
	} else if streamStart {
		viewport, _ := TemporalViewportFromContext(ctx)
		checker, _ := e.getStorage(ctx).(temporalCurrentNodeChecker)
		var streamed bool
		var streamErr error
		paths, streamed, streamErr = e.traverseGraphWithStreamingStartNodes(ctx, matches, whereClause, hint.needed.rows, viewport, checker)
		if streamErr != nil {
			return nil, streamErr
		}
		if !streamed {
			paths = e.filterPathsByWhere(ctx, e.traverseGraph(ctx, matches), matches, whereClause, nil, 0)
		}
	} else {
		// Normal traversal from all matching nodes
		paths = e.traverseGraph(ctx, matches)
		// Apply WHERE clause filter if present
		if whereClause != "" {
			paths = e.filterPathsByWhere(ctx, paths, matches, whereClause, nil, 0)
		}
	}
	// Aggregates are the row pipeline's: its states (pipelineAggregateState)
	// group by the grouping values and aggregate every item on its own, as
	// every other MATCH ... RETURN does (NOR-70).
	for _, item := range returnItems {
		if containsAggregateFunc(item.expr) {
			rows := make([]traversalOptRow, 0, len(paths))
			for _, path := range paths {
				pathContext := e.buildPathContext(path, matches)
				rows = append(rows, traversalOptRow{values: e.pathContextValues(ctx, pathContext)})
			}
			aggregated, err := e.aggregateTraversalOptionalRows(ctx, rows, returnItems)
			if err != nil {
				return nil, err
			}
			if err := collector.appendRows(aggregated); err != nil {
				return nil, err
			}
			return result, nil
		}
	}

	// Build result rows (non-aggregation)
	if err := collector.appendPathRows(e, ctx, paths, matches, returnItems, hint.needed.of(len(paths))); err != nil {
		return nil, err
	}

	return result, nil
}

func expandTraversalWildcardReturnItems(items []returnItem, match *TraversalMatch, pathVariable string) []returnItem {
	if len(items) != 1 || strings.TrimSpace(items[0].expr) != "*" || match == nil {
		return items
	}
	names := make(map[string]struct{})
	bind := func(name string) {
		if name = strings.TrimSpace(name); name != "" && !isGeneratedVariable(name) {
			names[name] = struct{}{}
		}
	}
	bind(pathVariable)
	bind(match.StartNode.variable)
	bind(match.EndNode.variable)
	bind(match.Relationship.Variable)
	for _, node := range match.IntermediateNodes {
		bind(node.variable)
	}
	for _, segment := range match.Segments {
		bind(segment.FromNode.variable)
		bind(segment.ToNode.variable)
		bind(segment.Relationship.Variable)
	}
	columns := make([]string, 0, len(names))
	for name := range names {
		columns = append(columns, name)
	}
	sort.Strings(columns)
	expanded := make([]returnItem, len(columns))
	for index, name := range columns {
		expanded[index] = returnItem{expr: name, alias: name}
	}
	return expanded
}

// traversalResultCollector is the one owner for rows returned by every
// traversal route, including count, grouping and the end-seeded fast path.
type traversalResultCollector struct {
	result *ExecuteResult
	memory memoryAccount
}

func newTraversalResultCollector(ctx context.Context, result *ExecuteResult) traversalResultCollector {
	return traversalResultCollector{result: result, memory: memoryAccount{scope: memoryScopeFromContext(ctx)}}
}

func (c *traversalResultCollector) close() { c.memory.close() }

func (c *traversalResultCollector) appendRow(row []interface{}) error {
	if c.memory.scope != nil {
		if err := c.memory.grow(estimateResultRowBytes(row, c.memory.scope.knownLists())); err != nil {
			return err
		}
	}
	c.result.Rows = append(c.result.Rows, row)
	return nil
}

func (c *traversalResultCollector) appendRows(rows [][]interface{}) error {
	for _, row := range rows {
		if err := c.appendRow(row); err != nil {
			return err
		}
	}
	return nil
}

func (c *traversalResultCollector) appendPathRows(e *StorageExecutor, ctx context.Context, paths []PathResult, matches *TraversalMatch, returnItems []returnItem, rowLimit int) error {
	for _, path := range paths {
		if rowLimit >= 0 && len(c.result.Rows) >= rowLimit {
			break
		}
		row := make([]interface{}, len(returnItems))
		context := e.buildPathContext(path, matches)

		for i, item := range returnItems {
			if isLengthPathExpr(item.expr) {
				row[i] = int64(context.pathLength)
			} else {
				row[i] = e.evaluateExpressionWithPathContext(ctx, item.expr, context)
			}
		}
		if err := c.appendRow(row); err != nil {
			return err
		}
	}
	return nil
}

type traversalSeedSide uint8

const (
	traversalStartSeed traversalSeedSide = iota
	traversalEndSeed
)

func (e *StorageExecutor) tryExecuteTraversalSeedOrderLimit(ctx context.Context, pattern string, whereClause string, returnItems []returnItem, pathVariable string, orderExpr string, limit int, seedSide traversalSeedSide, pays ...func() (bool, error)) (*ExecuteResult, bool, error) {
	if limit <= 0 || strings.TrimSpace(orderExpr) == "" {
		return nil, false, nil
	}

	matches := e.parseTraversalPattern(ctx, pattern)
	if matches == nil || (seedSide == traversalEndSeed && matches.IsChained) {
		return nil, false, nil
	}
	if pathVariable != "" {
		matches.PathVariable = pathVariable
	}
	if seedSide == traversalStartSeed {
		if !matches.IsChained && strings.TrimSpace(matches.StartNode.variable) == "" {
			return nil, false, nil
		}
		seedWhere := e.extractTraversalSeedWhereClause(ctx, whereClause, matches.StartNode.variable)
		seedNodes, used, err := e.tryCollectTraversalStartSeedOrderNodes(ctx, matches.StartNode, seedWhere, orderExpr, limit)
		if err != nil {
			return nil, true, err
		}
		if !used {
			return nil, false, nil
		}
		var result *ExecuteResult
		for at, seed := range seedNodes {
			if err := ctx.Err(); err != nil {
				return nil, true, err
			}
			// orderedReadCompared start nodes have not filled the page: is the rest worth it?
			if at == orderedReadCompared && len(pays) > 0 && pays[0] != nil {
				if worth, err := pays[0](); err != nil || !worth {
					return nil, err != nil, err
				}
			}
			part, err := e.executeMatchWithRelationshipsWithPathSeeded(ctx, pattern, whereClause, returnItems, []*storage.Node{seed}, nil, nil, pathVariable, pipelineMatchPhysicalHint{})
			if err != nil {
				return nil, true, err
			}
			if getExpressionFailure(ctx) != nil {
				return nil, false, nil // the attempt has no answer; its caller knows why (attemptedRead)
			}
			if result == nil {
				result = part
			} else {
				result.Rows = append(result.Rows, part.Rows...)
			}
			if len(result.Rows) >= limit {
				break
			}
		}
		if result == nil {
			// Preserve the existing empty-index behavior and result columns.
			result, err = e.executeMatchWithRelationshipsWithPathSeeded(ctx, pattern, whereClause, returnItems, seedNodes, nil, nil, pathVariable, pipelineMatchPhysicalHint{})
			if err != nil {
				return nil, true, err
			}
		}
		// A bounded seed window is conclusive only after the relationship
		// pattern has produced enough rows, or the index window is exhausted.
		// Otherwise later seeds may be the first ones with qualifying paths.
		if len(result.Rows) < limit && len(seedNodes) >= topKSeedLimit(limit) {
			return nil, false, nil
		}
		if len(result.Rows) > limit {
			clear(result.Rows[limit:])
			result.Rows = result.Rows[:limit]
		}
		e.markTraversalStartSeedTopKUsed()
		return result, true, nil
	}
	if strings.TrimSpace(matches.EndNode.variable) == "" || len(matches.EndNode.labels) == 0 {
		return nil, false, nil
	}

	orderSpecs, _ := e.parseNodeOrderSpecs(ctx, orderExpr, matches.EndNode.variable)
	if len(orderSpecs) == 0 {
		return nil, false, nil
	}

	seedWhere := e.extractTraversalSeedWhereClause(ctx, whereClause, matches.EndNode.variable)
	if strings.TrimSpace(seedWhere) == "" && strings.TrimSpace(whereClause) != "" {
		return nil, false, nil
	}

	seedLimit := topKSeedLimit(limit)
	seedNodes, used, err := e.tryCollectNodesFromPropertyIndexOrderLimit(ctx, matches.EndNode, seedWhere, orderExpr, seedLimit, indexOrderGeneral)
	if err != nil {
		return nil, true, err
	}
	if !used {
		if seedNodes, used, err = e.tryCollectNodesFromPropertyIndexOrderLimit(ctx, matches.EndNode, seedWhere, orderExpr, seedLimit, indexOrderExplicitNotNull); err != nil {
			return nil, true, err
		}
		if !used {
			return nil, false, nil
		}
	}

	result := &ExecuteResult{Columns: []string{}, Rows: [][]interface{}{}, Stats: &QueryStats{}}
	for _, item := range returnItems {
		result.Columns = append(result.Columns, item.column())
	}
	if len(seedNodes) == 0 {
		e.markTraversalEndSeedTopKUsed()
		return result, true, nil
	}

	reversed := reverseTraversalMatch(matches)
	if reversed == nil {
		return nil, false, nil
	}

	paths, asked := make([]PathResult, 0, util.SafePreallocCap(len(seedNodes))), askCondition(ctx, whereClause)
	for at, endNode := range seedNodes {
		// orderedReadCompared start nodes have not filled the page: is the rest worth it?
		if at == orderedReadCompared && len(pays) > 0 && pays[0] != nil {
			if worth, err := pays[0](); err != nil || !worth {
				return nil, err != nil, err
			}
		}
		reversedPaths := e.traverseFromNode(ctx, endNode, reversed)
		if getExpressionFailure(ctx) != nil {
			return nil, false, nil // the attempt has no answer; its caller knows why (attemptedRead)
		}
		for _, reversedPath := range reversedPaths {
			path := reversePathResult(reversedPath)
			if whereClause != "" && !asked.answered(e.evaluateWhereOnPath(asked.ctx, whereClause, e.buildPathContext(path, matches))) {
				continue
			}
			paths = append(paths, path)
			if len(paths) >= limit {
				collector := newTraversalResultCollector(ctx, result)
				defer collector.close()
				if err := collector.appendPathRows(e, ctx, paths, matches, returnItems, limit); err != nil {
					return nil, true, err
				}
				e.markTraversalEndSeedTopKUsed()
				return result, true, nil
			}
		}
	}

	if len(paths) < limit && len(seedNodes) >= seedLimit {
		return nil, false, nil
	}

	collector := newTraversalResultCollector(ctx, result)
	defer collector.close()
	if err := collector.appendPathRows(e, ctx, paths, matches, returnItems, limit); err != nil {
		return nil, true, err
	}
	e.markTraversalEndSeedTopKUsed()
	return result, true, nil
}

// Only the seed is bound during an ordered index scan. Evaluate stable
// seed-only terms there and leave the full predicate for the expanded path.
func (e *StorageExecutor) extractTraversalSeedWhereClause(ctx context.Context, whereClause string, seedVar string) string {
	clause := unwrapOuterParens(strings.TrimSpace(whereClause))
	if clause == "" || seedVar == "" {
		return ""
	}
	parts := splitTopLevelAndConjuncts(ctx, clause)
	selected := parts[:0]
	for _, term := range parts {
		if name, ok := singleFreeVariable(ctx, term); ok && name == seedVar && chainConjunctIsStable(ctx, term) {
			selected = append(selected, term)
		}
	}
	return strings.Join(selected, " AND ")
}

// traverseFromEndSeeds walks a pattern backwards from nodes
// already bound to its end variable, when no start-side seed exists. Rather
// than expanding the pattern over every relationship in the store and joining
// the bound value afterward (O(|E|)), it reverses the pattern, traverses from
// each known endpoint (O(degree)), flips each path back and applies the WHERE
// clause. seeded reports whether this path ran; when it did, the returned
// paths are final even if empty. Each end seed is admitted by its own pattern
// when the reversed walk starts (traverseFromNode), so the labels, inline
// properties and node visibility the end pattern requires are the ones a
// start-side scan applies, including for a seed an index seek returned.
func (e *StorageExecutor) traverseFromEndSeeds(ctx context.Context, matches *TraversalMatch, startSeedNodes, endSeedNodes []*storage.Node, whereClause string) (paths []PathResult, seeded bool) {
	if len(startSeedNodes) > 0 || len(endSeedNodes) == 0 {
		return nil, false
	}
	reversed := reverseTraversalMatch(matches)
	if reversed == nil {
		return nil, false
	}
	paths = make([]PathResult, 0, util.SafePreallocCap(len(endSeedNodes)))
	if reversed.IsChained {
		for _, path := range e.traverseChainedGraph(ctx, reversed, endSeedNodes) {
			paths = append(paths, reversePathResult(path))
		}
	} else {
		for _, endNode := range endSeedNodes {
			for _, path := range e.traverseFromNode(ctx, endNode, reversed) {
				paths = append(paths, reversePathResult(path))
			}
		}
	}
	if whereClause != "" {
		paths = e.filterPathsByWhere(ctx, paths, matches, whereClause, nil, 0)
	}
	return paths, true
}

// canSeedEnd retains the single-segment contract and admits fixed chains
// whose segment topology can be reversed without changing their quantifiers.
func (match *TraversalMatch) canSeedEnd() bool {
	if match == nil {
		return false
	}
	if !match.IsChained {
		return true
	}
	if len(match.Segments) < 2 {
		return false
	}
	for _, segment := range match.Segments {
		relationship := segment.Relationship
		if relationship.VariableLength || relationship.MinHops != 1 || relationship.MaxHops != 1 {
			return false
		}
	}
	return true
}

func reverseTraversalMatch(match *TraversalMatch) *TraversalMatch {
	if !match.canSeedEnd() {
		return nil
	}
	reversed := *match
	reversed.StartNode, reversed.EndNode = match.EndNode, match.StartNode
	// The tail's endpoint projection names the original end. A reversed
	// walk loads the original start as its end and needs complete entities.
	reversed.endpointProperties = nil
	if !match.IsChained {
		reversed.Relationship.Direction = reverseDirection(match.Relationship.Direction)
		return &reversed
	}

	reversed.Segments = slices.Clone(match.Segments)
	slices.Reverse(reversed.Segments)
	for i := range reversed.Segments {
		segment := &reversed.Segments[i]
		segment.FromNode, segment.ToNode = segment.ToNode, segment.FromNode
		segment.Relationship.Direction = reverseDirection(segment.Relationship.Direction)
	}
	reversed.Relationship = reversed.Segments[0].Relationship
	reversed.IntermediateNodes = slices.Clone(match.IntermediateNodes)
	slices.Reverse(reversed.IntermediateNodes)
	return &reversed
}

func reversePathResult(path PathResult) PathResult {
	reversedNodes := make([]*storage.Node, len(path.Nodes))
	for i := range path.Nodes {
		reversedNodes[len(path.Nodes)-1-i] = path.Nodes[i]
	}
	reversedEdges := make([]*storage.Edge, len(path.Relationships))
	for i := range path.Relationships {
		reversedEdges[len(path.Relationships)-1-i] = path.Relationships[i]
	}
	reversedLengths := slices.Clone(path.SegmentLengths)
	slices.Reverse(reversedLengths)
	return PathResult{Nodes: reversedNodes, Relationships: reversedEdges, Length: path.Length, SegmentLengths: reversedLengths}
}

func topKSeedLimit(limit int) int {
	seedLimit, ok := util.SafeIntProduct(limit, 4)
	if !ok {
		seedLimit = int(^uint(0) >> 1)
	}
	if seedLimit < 200 {
		seedLimit = 200
	}
	return seedLimit
}

func (e *StorageExecutor) tryCollectTraversalStartSeedOrderNodes(
	ctx context.Context,
	nodePattern nodePatternInfo,
	whereClause string,
	orderExpr string,
	limit int,
) ([]*storage.Node, bool, error) {
	if limit <= 0 || strings.TrimSpace(orderExpr) == "" || strings.TrimSpace(nodePattern.variable) == "" || len(nodePattern.labels) == 0 {
		return nil, false, nil
	}

	seedNodes, used, err := e.tryCollectNodesFromPropertyIndexOrderLimit(ctx, nodePattern, whereClause, orderExpr, topKSeedLimit(limit), indexOrderGeneral)
	if err != nil || !used {
		return nil, used, err
	}

	return seedNodes, true, nil
}

// isLengthPathExpr checks if an expression is length(path) for some path variable
func isLengthPathExpr(expr string) bool {
	return matchFuncStartAndSuffix(expr, "length") && strings.Contains(lowerASCII(expr), "path")
}

// TraversalMatch represents a parsed traversal pattern
type TraversalMatch struct {
	StartNode    nodePatternInfo
	EndNode      nodePatternInfo
	Relationship RelationshipPattern
	// For chained patterns like (a)-[:R1]->(b)-[:R2]->(c), we store intermediate segments
	IntermediateNodes []nodePatternInfo
	Segments          []TraversalSegment // All segments in the chain
	IsChained         bool               // True if this is a multi-segment pattern
	PathVariable      string             // Variable name for path assignment (e.g., "path" in "path = (a)-[r]-(b)")
	TraversalLimit    int                // Early traversal cap for LIMIT-only shapes (0 = disabled)
	// boundEndNodeID filters endpoints before they count toward TraversalLimit.
	boundEndNodeID storage.NodeID
	// startRelationship selects a relationship descriptor rather than a node for indexed [s] starts.
	startRelationship bool
	// pinnedRelationship is the one relationship a WHERE id() / elementId()
	// equality names. findPaths walks it from its own endpoints instead of
	// listing a start node's adjacency (relationshipIDSeedEdge).
	pinnedRelationship *storage.Edge
	pinnedByStart      map[storage.EntityIdentity][]*storage.Edge
	// UnusedPropertyVariables lists pattern node variables whose properties no
	// later clause (RETURN, WHERE) reads, so the traversal may load a named
	// labelled endpoint by ID + labels alone. nil means "not analysed": every
	// variable is treated as property-read (the safe fallback). Computed by
	// the planner in executeMatchWithRelationshipsWithPathSeeded.
	UnusedPropertyVariables map[string]bool
	// endpointProperties is the read-only tail's projection for a single
	// segment's cached nodes. nil preserves complete entities for unknown
	// tails, path values, writes and intermediate chain bindings.
	// The demand is keyed by binding, so it also survives reversal of a
	// seeded chain. A memo lives only for one materialized segment.
	segmentProperties  map[string][]string
	endpointMemo       *traversalEndpointMemo
	endpointBatch      map[storage.NodeID]*storage.Node
	streamLastSegment  bool
	endpointProperties []string
	// IntermediateNode marks a chained segment whose end node is an
	// intermediate binding of the chain rather than the pattern's final
	// endpoint. Its properties may be read by a later segment (a zero-length
	// variable relationship binds the next segment's start to it), so the
	// traversal must not load it labels-only or exist-only.
	IntermediateNode bool
	// pruneWhere is the WHERE the caller applies to the chain's complete paths
	// (filterPathsByWhere). traverseChainedGraph also applies each of its
	// conjuncts as soon as a path prefix binds every variable it names
	// (chainPrefixPrune), so a prefix that fails it is not extended.
	pruneWhere string
	// edgeWhere narrows candidates only. The complete WHERE still owns
	// evaluation on each surviving path, including endpoint predicates.
	edgeWhere map[string]any
	// preparedPrune is immutable statement-owned prefix syntax, when supplied.
	// Each evaluation keeps its predicate selection state local.
	preparedPrune *chainPrefixPrune
}

// TraversalSegment represents one segment in a chained pattern
type TraversalSegment struct {
	FromNode     nodePatternInfo
	ToNode       nodePatternInfo
	Relationship RelationshipPattern
}

// parseTraversalPattern parses (a:Label)-[r:TYPE]->(b:Label) style patterns
// Also handles chained patterns like (a)<-[:R1]-(b)-[:R2]->(c)
// A pattern with a quantified path pattern (((x)-->(y))+) is none: only
// the clause pipeline runs one (quantified_path_pattern.go).
// Uses a state machine instead of regex to properly handle parentheses in property values
//
// A pattern without a property map or a parameter holds no value: the statement
// reads it once, and every caller gets its own copy to complete.
func (e *StorageExecutor) parseTraversalPattern(ctx context.Context, pattern string) *TraversalMatch {
	if strings.ContainsAny(pattern, "{$") {
		return e.readTraversalPattern(ctx, pattern, e.parsePropertyMap)
	}
	shared := clauseAnalysisFor(ctx, clauseAnalysisTraversal, pattern, func(pattern string) *TraversalMatch {
		return e.readTraversalPattern(ctx, pattern, e.parsePropertyMap)
	})
	if shared == nil {
		return nil
	}
	match := *shared
	return &match
}

// Structural admission uses the same string reader without evaluating values.
func (e *StorageExecutor) parseTraversalPatternStructure(ctx context.Context, pattern string) *TraversalMatch {
	return e.readTraversalPattern(ctx, pattern, patternPropertyKeys)
}

func (e *StorageExecutor) readTraversalPattern(ctx context.Context, pattern string, properties patternPropertyReader) *TraversalMatch {
	if hasQuantifiedGroup(pattern) {
		return nil
	}
	pattern = normalizeAnonymousTraversalRelationships(pattern)
	// First check if this is a chained pattern (has multiple relationship segments)
	if e.isChainedPattern(pattern) {
		return e.readChainedTraversalPattern(ctx, pattern, properties)
	}
	return e.readTraversalPatternStateMachine(ctx, pattern, properties)
}

func normalizeAnonymousTraversalRelationships(pattern string) string {
	var normalized strings.Builder
	normalized.Grow(len(pattern) + 8)
	for index := 0; index < len(pattern); {
		if end, quoted := skipCypherLexicalToken(pattern, index); quoted {
			normalized.WriteString(pattern[index:end])
			index = end
			continue
		}
		character := pattern[index]
		switch {
		case strings.HasPrefix(pattern[index:], "<-->"):
			normalized.WriteString("-[]-")
			index += len("<-->")
		case strings.HasPrefix(pattern[index:], "-->"):
			normalized.WriteString("-[]->")
			index += len("-->")
		case strings.HasPrefix(pattern[index:], "<--"):
			normalized.WriteString("<-[]-")
			index += len("<--")
		case strings.HasPrefix(pattern[index:], "--"):
			normalized.WriteString("-[]-")
			index += len("--")
		default:
			normalized.WriteByte(character)
			index++
		}
	}
	return normalized.String()
}

// isChainedPattern checks if a pattern has multiple relationship segments
// e.g., (a)<-[:R1]-(b)-[:R2]->(c) or (a)-[:R1]->(b)-[:R2]->(c)
func (e *StorageExecutor) isChainedPattern(pattern string) bool {
	count := 0
	forEachRelationshipSource(pattern, func(_, _, _, _ int, _, _ bool) bool {
		count++
		return count < 2
	})
	return count >= 2
}

// parseChainedTraversalPattern parses multi-segment patterns like (a)<-[:R1]-(b)-[:R2]->(c)
func (e *StorageExecutor) parseChainedTraversalPattern(ctx context.Context, pattern string) *TraversalMatch {
	return e.readChainedTraversalPattern(ctx, pattern, e.parsePropertyMap)
}

func (e *StorageExecutor) readChainedTraversalPattern(ctx context.Context, pattern string, properties patternPropertyReader) *TraversalMatch {
	result := &TraversalMatch{
		IsChained:         true,
		Segments:          []TraversalSegment{},
		IntermediateNodes: []nodePatternInfo{},
	}

	// Parse segments by splitting on relationship boundaries
	// We need to find each (node)-[rel]->(node) or (node)<-[rel]-(node) segment

	// Use state machine to properly handle nested parens and quotes
	type segmentPart struct {
		nodeStr string
		relStr  string
	}

	var parts []segmentPart
	var currentNode strings.Builder
	var currentRel strings.Builder
	inNode := false
	inRel := false
	parenDepth := 0
	bracketDepth := 0

	for i := 0; i < len(pattern); i++ {
		if end, quoted := skipCypherLexicalToken(pattern, i); quoted {
			if inNode {
				currentNode.WriteString(pattern[i:end])
			} else if inRel {
				currentRel.WriteString(pattern[i:end])
			}
			i = end - 1
			continue
		}
		c := pattern[i]

		switch c {
		case '(':
			if parenDepth == 0 {
				inNode = true
			}
			parenDepth++
			if inNode {
				currentNode.WriteByte(c)
			}
		case ')':
			parenDepth--
			if inNode {
				currentNode.WriteByte(c)
			}
			if parenDepth == 0 {
				inNode = false
			}
		case '[':
			// A bracket inside a node pattern belongs to a property value
			// (list, subscript or slice), not to the next relationship.
			if inNode {
				currentNode.WriteByte(c)
				continue
			}
			if bracketDepth == 0 {
				inRel = true
			}
			bracketDepth++
			if inRel {
				currentRel.WriteByte(c)
			}
		case ']':
			if inNode {
				currentNode.WriteByte(c)
				continue
			}
			if inRel {
				currentRel.WriteByte(c)
			}
			bracketDepth--
			if bracketDepth == 0 {
				inRel = false
				// Capture the direction arrows after ]
				for j := i + 1; j < len(pattern) && (pattern[j] == '-' || pattern[j] == '>'); j++ {
					currentRel.WriteByte(pattern[j])
					i = j
				}
				// Save this part
				parts = append(parts, segmentPart{
					nodeStr: currentNode.String(),
					relStr:  currentRel.String(),
				})
				currentNode.Reset()
				currentRel.Reset()
			}
		case '<', '-':
			if !inNode && !inRel && parenDepth == 0 && bracketDepth == 0 {
				// Direction marker before relationship - add to next rel
				currentRel.WriteByte(c)
			} else if inNode {
				currentNode.WriteByte(c)
			} else if inRel {
				currentRel.WriteByte(c)
			}
		default:
			if inNode {
				currentNode.WriteByte(c)
			} else if inRel {
				currentRel.WriteByte(c)
			}
		}
	}

	// Capture final node if present
	if currentNode.Len() > 0 {
		parts = append(parts, segmentPart{
			nodeStr: currentNode.String(),
			relStr:  "",
		})
	}

	// Now convert parts to segments
	if len(parts) < 2 {
		return nil // Not enough parts for a valid pattern
	}

	// Parse all nodes first
	var allNodes []nodePatternInfo
	for _, part := range parts {
		nodeStr := strings.Trim(part.nodeStr, "()")
		node, err := readNodePattern(ctx, nodeStr, properties)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil
		}
		allNodes = append(allNodes, node)
	}

	// Build segments
	for i := 0; i < len(parts)-1; i++ {
		relStr := parts[i].relStr
		if relStr == "" {
			continue
		}

		relationship, err := readRelationshipPattern(ctx, relStr, properties)
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil
		}
		segment := TraversalSegment{
			FromNode:     allNodes[i],
			ToNode:       allNodes[i+1],
			Relationship: *relationship,
		}
		result.Segments = append(result.Segments, segment)
	}

	// Set start and end nodes
	if len(allNodes) > 0 {
		result.StartNode = allNodes[0]
	}
	if len(allNodes) > 1 {
		result.EndNode = allNodes[len(allNodes)-1]
	}

	// Intermediate nodes are all nodes except first and last
	if len(allNodes) > 2 {
		result.IntermediateNodes = allNodes[1 : len(allNodes)-1]
	}

	// For backward compatibility, set single Relationship to first segment
	if len(result.Segments) > 0 {
		result.Relationship = result.Segments[0].Relationship
	}

	return result
}

// parseTraversalPatternStateMachine parses patterns with a state machine
// to properly handle parentheses and special characters inside quoted property values.
func (e *StorageExecutor) parseTraversalPatternStateMachine(ctx context.Context, pattern string) *TraversalMatch {
	return e.readTraversalPatternStateMachine(ctx, pattern, e.parsePropertyMap)
}

func (e *StorageExecutor) readTraversalPatternStateMachine(ctx context.Context, pattern string, properties patternPropertyReader) *TraversalMatch {
	// Find the boundaries of (startNode), -[rel]->, and (endNode)
	// respecting quotes and nested parentheses

	// Find start node: first balanced parentheses
	startIdx := strings.Index(pattern, "(")
	if startIdx < 0 {
		return nil
	}
	startEnd := findMatchingParen(pattern, startIdx)
	if startEnd < 0 {
		return nil
	}
	startNodeStr := pattern[startIdx+1 : startEnd]

	// Find relationship: -[...]-> or <-[...]-
	relStart := strings.Index(pattern[startEnd:], "[")
	if relStart < 0 {
		return nil
	}
	relStart += startEnd
	relEnd := findMatchingBracket(pattern, relStart)
	if relEnd < 0 {
		return nil
	}

	// Extract full relationship pattern including arrows
	relPatternStart := startEnd + 1
	relPatternEnd := relEnd + 1
	// Include the arrow after ]
	for relPatternEnd < len(pattern) && (pattern[relPatternEnd] == '-' || pattern[relPatternEnd] == '>') {
		relPatternEnd++
	}
	relStr := pattern[relPatternStart:relPatternEnd]

	// Find end node: next balanced parentheses after relationship
	endStart := strings.Index(pattern[relEnd:], "(")
	if endStart < 0 {
		return nil
	}
	endStart += relEnd
	endEnd := findMatchingParen(pattern, endStart)
	if endEnd < 0 {
		return nil
	}
	endNodeStr := pattern[endStart+1 : endEnd]

	start, err := readNodePattern(ctx, startNodeStr, properties)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}
	end, err := readNodePattern(ctx, endNodeStr, properties)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}
	relationship, err := readRelationshipPattern(ctx, relStr, properties)
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}
	return &TraversalMatch{StartNode: start, Relationship: *relationship, EndNode: end}
}

func findMatchingBracket(s string, startIdx int) int {
	return cyphertext.FindMatchingDelimiter(s, startIdx, '[', ']', cyphertext.OpeningDelimiter)
}

// findMatchingParen finds the index of the closing paren that matches the
// opening paren at startIdx. It shares the comment- and quote-aware matcher
// so a ')' inside a string, backtick name or comment never closes early.
func findMatchingParen(s string, startIdx int) int {
	return cyphertext.FindMatchingDelimiter(s, startIdx, '(', ')', cyphertext.OpeningDelimiter)
}

// parseNodePatternFromString parses n:Label {props} from a string
func (e *StorageExecutor) parseNodePatternFromString(ctx context.Context, s string) (nodePatternInfo, error) {
	return e.parseNodePattern(ctx, s)
}

// traverseGraph executes the traversal and returns all matching paths
func (e *StorageExecutor) traverseGraph(ctx context.Context, match *TraversalMatch) []PathResult {
	viewport, _ := TemporalViewportFromContext(ctx)
	checker, _ := e.getStorage(ctx).(temporalCurrentNodeChecker)
	// Handle chained patterns differently (multi-segment traversal)
	if match.IsChained && len(match.Segments) > 1 {
		return e.traverseChainedGraph(ctx, match, nil)
	}

	startNodes, seeded, err := e.relationshipTypeSeedNodes(ctx, match)
	if !seeded && err == nil {
		startNodes, _, err = e.collectPipelineInitialNodeCandidates(ctx, match.StartNode, "", pipelineMatchPhysicalHint{})
	}
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}

	startNodes = e.admitTraversalStartNodes(ctx, match.StartNode, startNodes)

	// OPTIMIZATION: Use parallel traversal for large start node sets
	// Threshold is MinBatchSize (default 200) - goroutine overhead hurts small traversals
	config := GetParallelConfig()
	// Keep traversal single-threaded when early LIMIT short-circuiting is active so
	// we can stop globally once enough paths are found.
	if config.Enabled && len(startNodes) >= config.MinBatchSize && match.TraversalLimit <= 0 {
		return e.traverseGraphParallel(ctx, match, startNodes, config, viewport, checker)
	}

	return e.traverseGraphSequential(ctx, match, startNodes, viewport, checker)
}

// relationshipTypeSeedNodes is the start nodes of a one-hop match whose start
// node has no label or property and whose relationship has types, such as
// ()-[r:T {id: $id}]->(): the endpoints the direction starts from, of the
// relationships of those types, read from the type index. A label-less scan
// would read and decode every node, for a relationship among a few. seeded is
// false for any other match, which collectPipelineInitialNodeCandidates seeds.
// The traversal still checks the whole pattern from each start node.
func (e *StorageExecutor) relationshipTypeSeedNodes(ctx context.Context, match *TraversalMatch) (nodes []*storage.Node, seeded bool, err error) {
	relationship := match.Relationship
	if planTraversalScan(match).access != traversalTypeScan {
		return nil, false, nil
	}
	store := e.getStorage(ctx)
	// Narrow the type-index endpoints with mandatory relationship-local
	// equalities before loading nodes and traversing their adjacency. The
	// complete WHERE is still evaluated for every resulting path.
	whereValues := match.edgeWhere
	if err := validateEdgeCandidatePopulation(ctx, store, nil, relationship.Types, func(edge *storage.Edge) bool {
		return len(whereValues) == 0 || e.edgeMatchesProps(edge, whereValues)
	}); err != nil {
		return nil, true, err
	}
	seen := make(map[storage.NodeID]bool)
	add := func(id storage.NodeID) {
		if seen[id] {
			return
		}
		seen[id] = true
		if node, getErr := e.newRelationshipEndpointReader(store).readRetained(ctx, id, nil); getErr == nil && node != nil {
			nodes = append(nodes, node)
		}
	}
	for _, relationshipType := range relationship.Types {
		edges, err := store.GetEdgesByType(ctx, relationshipType)
		if err != nil {
			return nil, true, err
		}
		for _, edge := range edges {
			if edge == nil || (len(whereValues) > 0 && !e.edgeMatchesProps(edge, whereValues)) {
				continue
			}
			switch relationship.Direction {
			case "outgoing":
				if id, ok := edge.StartIdentity().NodeLookupID(store); ok {
					add(id)
				}
			case "incoming":
				if id, ok := edge.EndIdentity().NodeLookupID(store); ok {
					add(id)
				}
			default:
				if id, ok := edge.StartIdentity().NodeLookupID(store); ok {
					add(id)
				}
				if id, ok := edge.EndIdentity().NodeLookupID(store); ok {
					add(id)
				}
			}
		}
	}
	return nodes, true, nil
}

// traverseGraphSequential performs sequential traversal from start nodes
func (e *StorageExecutor) traverseGraphSequential(ctx context.Context, match *TraversalMatch, startNodes []*storage.Node, viewport TemporalViewport, checker temporalCurrentNodeChecker) []PathResult {
	var results []PathResult
	remaining := -1
	if match.TraversalLimit > 0 {
		remaining = match.TraversalLimit
	}

	for _, startNode := range startNodes {
		if remaining == 0 {
			break
		}
		ctxLimit := 0
		if remaining > 0 {
			ctxLimit = remaining
		}
		traversalCtx := &TraversalContext{
			startNode:                    startNode,
			endNodeID:                    walkEndNodeID(match, startNode),
			relTypes:                     match.Relationship.Types,
			relTypeSet:                   buildRelTypeSet(match.Relationship.Types),
			relProperties:                match.Relationship.Properties,
			edgeWhere:                    match.edgeWhere,
			direction:                    match.Relationship.Direction,
			minHops:                      match.Relationship.MinHops,
			maxHops:                      match.Relationship.MaxHops,
			usedEdges:                    make(map[storage.EntityIdentity]bool),
			nodeCache:                    make(map[storage.NodeID]*storage.Node),
			limit:                        ctxLimit,
			temporalViewport:             viewport,
			temporalChecker:              checker,
			cancelCtx:                    ctx,
			repeatable:                   repeatableElements(ctx),
			endpointsNeedOnlyExist:       traversalEndpointsNeedOnlyExist(match),
			nodeProperties:               match.endpointProperties,
			endpointsNeedOnlyLabels:      traversalEndpointsNeedOnlyLabels(match),
			relationshipsNeedOnlyHeaders: traversalRelationshipsNeedOnlyHeaders(ctx, match),
			pinnedRelationship:           match.pinnedRelationship,
			pinnedByStart:                match.pinnedByStart,
		}

		paths := e.findPaths(traversalCtx, startNode, []*storage.Node{startNode}, []*storage.Edge{}, 0, &match.EndNode, nil)
		traversalCtx.memory.close()
		results = append(results, paths...)
		if remaining > 0 {
			remaining -= len(paths)
		}
		if ctx.Err() != nil {
			break
		}
	}

	return results
}

// traverseGraphParallel performs parallel traversal from multiple start nodes
// Each goroutine gets its own TraversalContext to avoid data races
func (e *StorageExecutor) traverseGraphParallel(ctx context.Context, match *TraversalMatch, startNodes []*storage.Node, config ParallelConfig, viewport TemporalViewport, checker temporalCurrentNodeChecker) []PathResult {
	numWorkers := config.MaxWorkers
	if numWorkers > len(startNodes) {
		numWorkers = len(startNodes)
	}

	// Channel for collecting results from workers
	type workerResult struct {
		paths []PathResult
	}
	resultsChan := make(chan workerResult, numWorkers)

	// Divide start nodes among workers
	chunkSize := (len(startNodes) + numWorkers - 1) / numWorkers

	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		start := i * chunkSize
		end := start + chunkSize
		if start >= len(startNodes) {
			break
		}
		if end > len(startNodes) {
			end = len(startNodes)
		}

		wg.Add(1)
		go func(workerNodes []*storage.Node) {
			defer wg.Done()

			var workerPaths []PathResult
			for _, startNode := range workerNodes {
				if ctx.Err() != nil {
					break
				}
				// Each goroutine gets its own traversal state (no shared state)
				traversalCtx := &TraversalContext{
					startNode:                    startNode,
					endNodeID:                    walkEndNodeID(match, startNode),
					relTypes:                     match.Relationship.Types,
					relTypeSet:                   buildRelTypeSet(match.Relationship.Types),
					relProperties:                match.Relationship.Properties,
					edgeWhere:                    match.edgeWhere,
					direction:                    match.Relationship.Direction,
					minHops:                      match.Relationship.MinHops,
					maxHops:                      match.Relationship.MaxHops,
					usedEdges:                    make(map[storage.EntityIdentity]bool),
					nodeCache:                    make(map[storage.NodeID]*storage.Node),
					temporalViewport:             viewport,
					temporalChecker:              checker,
					cancelCtx:                    ctx,
					repeatable:                   repeatableElements(ctx),
					endpointsNeedOnlyExist:       traversalEndpointsNeedOnlyExist(match),
					nodeProperties:               match.endpointProperties,
					endpointsNeedOnlyLabels:      traversalEndpointsNeedOnlyLabels(match),
					relationshipsNeedOnlyHeaders: traversalRelationshipsNeedOnlyHeaders(ctx, match),
					pinnedRelationship:           match.pinnedRelationship,
					pinnedByStart:                match.pinnedByStart,
				}

				paths := e.findPaths(traversalCtx, startNode, []*storage.Node{startNode}, []*storage.Edge{}, 0, &match.EndNode, nil)
				workerPaths = append(workerPaths, paths...)
			}

			resultsChan <- workerResult{paths: workerPaths}
		}(startNodes[start:end])
	}

	// Close channel when all workers done
	go func() {
		wg.Wait()
		close(resultsChan)
	}()

	// Collect results
	var allResults []PathResult
	for wr := range resultsChan {
		allResults = append(allResults, wr.paths...)
	}

	return allResults
}

// traverseChainedGraph handles multi-segment patterns like (a)<-[:R1]-(b)-[:R2]->(c)
// It traverses each segment sequentially, joining results where intermediate nodes match
func (e *StorageExecutor) traverseChainedGraph(ctx context.Context, match *TraversalMatch, seedNodes []*storage.Node) []PathResult {
	if match.TraversalLimit <= 0 {
		return e.traverseChainedGraphYield(ctx, match, seedNodes, nil)
	}
	// Count complete paths after the shared owner's prefix and identity checks;
	// stopping an individual segment could discard a later qualifying chain.
	var paths []PathResult
	e.traverseChainedGraphYield(ctx, match, seedNodes, func(path PathResult) bool {
		paths = append(paths, path)
		return len(paths) < match.TraversalLimit
	})
	return paths
}

// traverseChainedGraphYield shares the collecting traversal's joins and checks.
// A non-nil consumer sees final-segment paths after prefix pruning and can stop
// traversal by returning false. Seeded consumers extend each admitted prefix
// incrementally through the same chain extension owner.
func (e *StorageExecutor) traverseChainedGraphYield(ctx context.Context, match *TraversalMatch, seedNodes []*storage.Node, yield func(PathResult) bool) []PathResult {
	if len(match.Segments) == 0 {
		return nil
	}

	// Start with first segment
	firstSeg := match.Segments[0]
	simpleMatch := &TraversalMatch{
		StartNode:    firstSeg.FromNode,
		EndNode:      firstSeg.ToNode,
		Relationship: firstSeg.Relationship,
		// A path variable exposes the chain's nodes and relationships, and the
		// planner's per-variable read analysis applies to every segment's
		// endpoint, so propagate both into each segment's traversal flags.
		PathVariable:            match.PathVariable,
		UnusedPropertyVariables: match.UnusedPropertyVariables,
		// The first segment's end node is an intermediate binding: a later
		// zero-length segment can bind it to a named variable whose
		// properties are read, so it must load fully.
		IntermediateNode: true,
	}
	repeats := chainRepeatedNodes(match.Segments)
	prune := match.preparedPrune
	if prune == nil {
		prune = e.newChainPrefixPrune(ctx, match)
	}

	if match.streamLastSegment && len(seedNodes) == 0 {
		nodes, _, err := e.collectPipelineInitialNodeCandidates(ctx, match.StartNode, "", pipelineMatchPhysicalHint{})
		if err != nil {
			recordExpressionFailure(ctx, err)
			return nil
		}
		return e.extendChainedGraph(ctx, match, initialChainPaths(e.admitTraversalStartNodes(ctx, match.StartNode, nodes)), yield, repeats, prune, 0)
	}

	if yield != nil && len(seedNodes) > 0 {
		stopped := false
		emit := func(path PathResult) bool { stopped = !yield(path); return !stopped }
		for _, startNode := range seedNodes {
			e.traverseFromNodeYield(ctx, startNode, simpleMatch, func(path PathResult) bool {
				e.extendChainedGraph(ctx, match, []PathResult{path}, emit, repeats, prune, 1)
				return !stopped
			})
			if stopped {
				return nil
			}
		}
		return nil
	}
	// Get initial paths from first segment
	var currentPaths []PathResult
	if len(seedNodes) > 0 {
		for _, startNode := range seedNodes {
			currentPaths = append(currentPaths, e.traverseFromNode(ctx, startNode, simpleMatch)...)
		}
	} else {
		currentPaths = e.traverseGraph(ctx, simpleMatch)
	}
	return e.extendChainedGraph(ctx, match, currentPaths, yield, repeats, prune, 1)
}

// extendChainedGraph owns extension, joining, and prefix admission for both
// materialized and incrementally supplied first-segment paths.
func (e *StorageExecutor) extendChainedGraph(ctx context.Context, match *TraversalMatch, currentPaths []PathResult, yield func(PathResult) bool, repeats chainNodeRepeats, prune *chainPrefixPrune, completed int) []PathResult {
	kept := currentPaths[:0]
	for _, path := range currentPaths {
		if completed == 1 {
			path.SegmentLengths = []int{len(path.Relationships)}
		}
		if repeats.consistent(path, completed) {
			kept = append(kept, path)
		}
	}
	currentPaths = prune.keep(ctx, e, kept, completed)

	// For each subsequent segment, extend paths
	for segIdx := completed; segIdx < len(match.Segments); segIdx++ {
		seg := match.Segments[segIdx]
		var extendedPaths []PathResult
		properties := match.segmentProperties[seg.ToNode.variable]
		if match.segmentProperties != nil && seg.ToNode.variable == "" && len(seg.ToNode.properties) == 0 {
			properties = []string{}
		}
		var endpointMemo *traversalEndpointMemo
		if (yield == nil || match.streamLastSegment) && len(currentPaths) >= 32 && properties != nil &&
			!containsString(properties, "has_embedding") {
			endpointMemo = e.newTraversalEndpointMemo(ctx)
		}

		segMatch := &TraversalMatch{
			StartNode:               seg.FromNode,
			EndNode:                 seg.ToNode,
			Relationship:            seg.Relationship,
			PathVariable:            match.PathVariable,
			UnusedPropertyVariables: match.UnusedPropertyVariables,
			endpointProperties:      properties,
			endpointMemo:            endpointMemo,
			// Only the final segment's end node is the pattern's endpoint;
			// every earlier one is an intermediate binding.
			IntermediateNode: segIdx < len(match.Segments)-1,
		}

		frontier := e.chainFrontierReader(ctx, segMatch, len(currentPaths), yield == nil || match.streamLastSegment)
		if frontier != nil && !frontier.preload(len(currentPaths)) {
			return nil
		}
		if frontier != nil && frontier.packed != nil {
			defer frontier.closePacked()
		}
		windowEnd := 0
		for index, path := range currentPaths {
			if frontier != nil && index == windowEnd {
				loaded, valid := frontier.load(currentPaths[index:])
				if !valid {
					return nil
				}
				windowEnd = index + loaded
			}
			if len(path.Nodes) == 0 {
				continue
			}
			lastNode := path.Nodes[len(path.Nodes)-1]

			stopped := false
			join := func(segPath PathResult) bool {
				if !repeatableElements(ctx) && pathResultsReuseRelationship(path, segPath) {
					return true
				}
				// Create extended path
				extended := PathResult{
					Nodes:          make([]*storage.Node, 0, len(path.Nodes)+len(segPath.Nodes)-1),
					Relationships:  make([]*storage.Edge, 0, len(path.Relationships)+len(segPath.Relationships)),
					Length:         path.Length + segPath.Length,
					SegmentLengths: make([]int, len(path.SegmentLengths)+1),
				}

				copy(extended.SegmentLengths, path.SegmentLengths)
				extended.SegmentLengths[len(path.SegmentLengths)] = len(segPath.Relationships)

				// Add all nodes from current path
				extended.Nodes = append(extended.Nodes, path.Nodes...)

				// Add nodes from segment path (skip first node as it's the same as last node of current)
				if len(segPath.Nodes) > 1 {
					extended.Nodes = append(extended.Nodes, segPath.Nodes[1:]...)
				}

				// Add all relationships
				extended.Relationships = append(extended.Relationships, path.Relationships...)
				extended.Relationships = append(extended.Relationships, segPath.Relationships...)

				if !repeats.consistent(extended, segIdx+1) {
					return true
				}
				if yield != nil && !match.streamLastSegment && segIdx < len(match.Segments)-1 {
					e.extendChainedGraph(ctx, match, []PathResult{extended}, func(path PathResult) bool {
						stopped = !yield(path)
						return !stopped
					}, repeats, prune, segIdx+1)
					return !stopped
				}
				if yield != nil && segIdx == len(match.Segments)-1 {
					if prune != nil && len(prune.keep(ctx, e, []PathResult{extended}, segIdx+1)) == 0 {
						return true
					}
					stopped = !yield(extended)
					return !stopped
				}
				extendedPaths = append(extendedPaths, extended)
				return true
			}
			e.traverseFromNodeYield(ctx, lastNode, segMatch, join)
			if stopped {
				return nil
			}
		}

		currentPaths = prune.keep(ctx, e, extendedPaths, segIdx+1)
	}

	return currentPaths
}

// chainNodeRepeats lists, for each node position of a chain (position j
// ends segment j-1; position 0 starts the chain), the earlier position that
// names the same variable, or -1. A variable named twice in one chain, as b
// in (a)-[:R]->(b)-[:S]->(b), binds one node: Neo4j matches only the paths
// whose two positions are that node. It is nil when no variable repeats.
type chainNodeRepeats []int

func chainRepeatedNodes(segments []TraversalSegment) chainNodeRepeats {
	variable := func(position int) string {
		if position == 0 {
			return segments[0].FromNode.variable
		}
		return segments[position-1].ToNode.variable
	}
	var repeats chainNodeRepeats
	for position := 1; position <= len(segments); position++ {
		name := variable(position)
		if name == "" {
			continue
		}
		for earlier := 0; earlier < position; earlier++ {
			if variable(earlier) != name {
				continue
			}
			if repeats == nil {
				repeats = make(chainNodeRepeats, len(segments)+1)
				for index := range repeats {
					repeats[index] = -1
				}
			}
			repeats[position] = earlier
			break
		}
	}
	return repeats
}

// consistent reports whether path, which has its first position segments
// (path.SegmentLengths), binds the node at position to the node at the
// earlier position of the same variable.
func (repeats chainNodeRepeats) consistent(path PathResult, position int) bool {
	if repeats == nil || repeats[position] < 0 {
		return true
	}
	return chainPositionNode(path, position).Identity() == chainPositionNode(path, repeats[position]).Identity()
}

func chainPositionNode(path PathResult, position int) *storage.Node {
	offset := 0
	for _, length := range path.SegmentLengths[:position] {
		offset += length
	}
	return path.Nodes[offset]
}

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

	if !e.pipelineNodeMatchesPattern(traversalCtx, startNode, match.StartNode) {
		return nil
	}

	ctx := e.newTraversalContext(traversalCtx, startNode, &match.Relationship)
	ctx.pathYield = yield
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

// loadTraversalEndpointNode skips dangling or invisible endpoints and
// reports unreadable endpoints through the statement's failure slot.
func (e *StorageExecutor) loadTraversalEndpointNode(ctx *TraversalContext, nextNodeID storage.NodeID) (*storage.Node, bool) {
	if ctx.edgeEndpoints != nil {
		if id, ok := storage.ParseEdgeEndpointID(nextNodeID); ok {
			edge := ctx.edgeEndpoints[nextNodeID]
			if edge == nil {
				edge = e.readEndpointRelationship(ctx.cancelCtx, id)
				if edge == nil {
					return nil, false
				}
				ctx.edgeEndpoints[nextNodeID] = edge
			}
			return relationshipDescriptor(edge), true
		}
	}
	nextNode, cached := ctx.nodeCache[nextNodeID]
	if cached && nextNode == nil {
		return nil, false
	}
	if nextNode == nil && ctx.endpointMemo != nil {
		nextNode = ctx.endpointMemo.get(ctx.cancelCtx, nextNodeID)
	}
	if nextNode == nil {
		properties := ctx.nodeProperties
		if ctx.temporalViewport.Enabled() {
			properties = nil
		}
		if (ctx.endpointsNeedOnlyLabels || ctx.endpointsNeedOnlyExist) && !ctx.temporalViewport.Enabled() {
			properties = []string{}
		}
		var err error
		nextNode, err = e.newRelationshipEndpointReader(e.storage).readRetained(ctx.cancelCtx, nextNodeID, properties)
		if err != nil || nextNode == nil {
			// A missing or invisible endpoint is not a match. A failed
			// read must instead fail the statement, including aggregations.
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				recordExpressionFailure(ctx.cancelCtx, err)
			}
			return nil, false
		}
		ctx.nodeCache[nextNodeID] = nextNode
		if ctx.endpointMemo != nil {
			ctx.endpointMemo.keep(nextNodeID, nextNode)
		}
	}
	visible, err := nodeVisibleInTemporalViewport(nextNode, ctx.temporalViewport, ctx.temporalChecker)
	if err != nil {
		recordExpressionFailure(ctx.cancelCtx, err)
		return nil, false
	}
	if !visible {
		return nil, false
	}
	return nextNode, true
}

// findPaths appends matching paths in DFS order to the traversal-owned result
// accumulator. Retained paths copy their node/edge slices once at acceptance;
// recursive frames do not allocate and copy intermediate result collections.
func (e *StorageExecutor) findPaths(
	ctx *TraversalContext,
	currentNode *storage.Node,
	pathNodes []*storage.Node,
	pathEdges []*storage.Edge,
	depth int,
	endPattern *nodePatternInfo,
	results []PathResult,
) []PathResult {

	// Every frame and sibling expansion must observe cancellation. Sampling
	// recursive entries alone leaves callers expanding the remaining siblings
	// after a cancelled child returns.
	if ctx.traversalCancelled() {
		return results
	}

	// OPTIMIZATION: Early termination if limit reached
	if ctx.limit > 0 && ctx.resultCount >= ctx.limit {
		return results
	}

	if depth > ctx.deepest {
		ctx.deepest = depth
	}

	// Check if current path meets minimum length and endpoint requirements
	if depth >= ctx.minHops && (ctx.endNodeID == "" || storage.NodeID(currentNode.IdentityKey()) == ctx.endNodeID) {
		if e.matchesEndPattern(currentNode, endPattern) {
			// A path the expansion keeps counts against the statement's
			// memory limit; going over cancels the statement (#1343).
			if err := ctx.memoryAccount().grow(estimatePathResultBytes(len(pathNodes), len(pathEdges))); err != nil {
				return results
			}
			path := PathResult{
				Nodes:         append([]*storage.Node{}, pathNodes...),
				Relationships: append([]*storage.Edge{}, pathEdges...),
				Length:        depth,
			}
			if ctx.pathYield != nil {
				if !ctx.pathYield(path) {
					ctx.limit = ctx.resultCount + 1
				}
			} else {
				results = append(results, path)
			}
			ctx.resultCount++ // Track for early termination

			// Check again after adding result
			if ctx.limit > 0 && ctx.resultCount >= ctx.limit {
				return results
			}
		}
	}

	// Stop if we've reached max depth
	if depth >= ctx.maxHops {
		return results
	}

	var edges []*storage.Edge
	if ctx.pinnedRelationship != nil && depth == 0 {
		// A pinned relationship is the one step this path may take. Its
		// endpoints are the start nodes, so no adjacency is listed and no
		// source translation is needed to select it.
		edges = []*storage.Edge{ctx.pinnedRelationship}
	} else if ctx.pinnedByStart != nil && depth == 0 {
		edges = ctx.pinnedByStart[currentNode.Identity()]
	} else {
		// Translate the native source once at the storage boundary. Local IDs
		// alone cannot select adjacency in a composite with duplicate IDs.
		lookupID, validSource := currentNode.Identity().NodeLookupID(e.storage)
		if !validSource {
			return results
		}
		// Get edges based on direction
		switch ctx.direction {
		case "outgoing":
			edges = e.traversalEdges(ctx, lookupID, storage.AdjacentOutgoing)
		case "incoming":
			edges = e.traversalEdges(ctx, lookupID, storage.AdjacentIncoming)
		case "both":
			edges = e.traversalEdges(ctx, lookupID, storage.AdjacentBoth)
		}
	}

	// Traverse each edge
	for _, edge := range edges {
		if ctx.traversalCancelled() || ctx.limit > 0 && ctx.resultCount >= ctx.limit {
			return results
		}
		// A Cypher path may revisit a node, but it cannot reuse a relationship.
		// This also prevents an undirected expansion from walking the same edge
		// immediately back in the opposite direction.
		if ctx.usedEdges[edge.Identity()] && !ctx.repeatable {
			continue
		}
		if ctx.pinnedRelationship != nil && depth == 0 {
			current := currentNode.Identity()
			if ctx.direction == "outgoing" && edge.StartIdentity() != current {
				continue
			}
			if ctx.direction == "incoming" && edge.EndIdentity() != current {
				continue
			}
			if ctx.direction == "both" && edge.StartIdentity() != current && edge.EndIdentity() != current {
				continue
			}
		}
		// Check relationship type filter
		if len(ctx.relTypes) > 0 {
			if len(ctx.relTypes) == 1 {
				if edge.Type != ctx.relTypes[0] {
					continue
				}
			} else {
				if _, ok := ctx.relTypeSet[edge.Type]; !ok {
					continue
				}
			}
		}
		if len(ctx.edgeWhere) > 0 && !e.edgeMatchesProps(edge, ctx.edgeWhere) {
			continue
		}
		if len(ctx.relProperties) > 0 && !e.edgeMatchesProps(edge, ctx.relProperties) {
			continue
		}

		// Get next node
		nextIdentity := edge.StartIdentity()
		if ctx.direction == "outgoing" || (ctx.direction == "both" && edge.StartIdentity() == currentNode.Identity()) {
			nextIdentity = edge.EndIdentity()
		}
		// At the final permitted hop, an already-known endpoint can reject
		// the relationship before any node hydration. Earlier hops must keep
		// intermediates, including ones that are not the bound endpoint.
		if ctx.endNodeID != "" && depth+1 == ctx.maxHops && storage.NodeID(nextIdentity.Key()) != ctx.endNodeID {
			continue
		}
		nextNodeID, validSource := nextIdentity.NodeLookupID(e.storage)
		if !validSource {
			continue
		}

		nextNode, ok := e.loadTraversalEndpointNode(ctx, nextNodeID)
		if !ok {
			continue
		}

		ctx.usedEdges[edge.Identity()] = true

		// Reuse the DFS working path across siblings. Retained results above
		// already copy their node/relationship slices, so copying each working
		// prefix as well allocates twice for every successful branch.
		nextNodesLen, ok := util.SafeIntAdd(len(pathNodes), 1)
		if !ok {
			delete(ctx.usedEdges, edge.Identity())
			continue
		}
		nextEdgesLen, ok := util.SafeIntAdd(len(pathEdges), 1)
		if !ok {
			delete(ctx.usedEdges, edge.Identity())
			continue
		}
		pathNodes = append(pathNodes, nextNode)
		pathEdges = append(pathEdges, edge)
		results = e.findPaths(ctx, nextNode, pathNodes, pathEdges, depth+1, endPattern, results)
		pathNodes[nextNodesLen-1] = nil
		pathEdges[nextEdgesLen-1] = nil
		pathNodes = pathNodes[:nextNodesLen-1]
		pathEdges = pathEdges[:nextEdgesLen-1]

		// Only the active path owns marks. Keeping false entries retains every
		// visited sibling identity and grows this map with fanout rather than depth.
		delete(ctx.usedEdges, edge.Identity())
	}

	return results
}

// matchesEndPattern checks if a node matches the end pattern requirements
func (e *StorageExecutor) matchesEndPattern(node *storage.Node, pattern *nodePatternInfo) bool {
	if pattern == nil {
		return true
	}

	// Check labels
	if len(pattern.labels) > 0 {
		for _, reqLabel := range pattern.labels {
			found := false
			for _, nodeLabel := range node.Labels {
				if nodeLabel == reqLabel {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
	}

	// Check properties
	return e.nodeMatchesProps(node, pattern.properties)
}

// PathContext holds node/relationship mappings for expression evaluation
type PathContext struct {
	nodes        map[string]*storage.Node
	rels         map[string]*storage.Edge
	pathLength   int                    // Length of the path for length(path) function
	paths        map[string]*PathResult // Full paths by variable name for relationships(path), nodes(path)
	allPathEdges []*storage.Edge        // All edges in the path (for variable-length patterns)
	allPathNodes []*storage.Node        // All nodes in the path
}

// Binding insertion owns lazy allocation: an anonymous node, unnamed
// relationship or absent path needs no binding map. The same insertion rule
// applies when correlated WHERE evaluation adds outer entities.
func (path *PathContext) bindNode(name string, node *storage.Node) {
	if path.nodes == nil {
		path.nodes = make(map[string]*storage.Node)
	}
	path.nodes[name] = node
}

func (path *PathContext) bindRelationship(name string, edge *storage.Edge) {
	if path.rels == nil {
		path.rels = make(map[string]*storage.Edge)
	}
	path.rels[name] = edge
}

func (path *PathContext) bindPath(name string, value *PathResult) {
	if path.paths == nil {
		path.paths = make(map[string]*PathResult)
	}
	path.paths[name] = value
}

// pathContextValues returns the path's variables as row values: nodes and
// relationships as themselves, named paths as the pipeline's path maps.
func (e *StorageExecutor) pathContextValues(ctx context.Context, pathCtx PathContext) map[string]interface{} {
	values := make(map[string]interface{}, len(pathCtx.nodes)+len(pathCtx.rels)+len(pathCtx.paths))
	for name, node := range pathCtx.nodes {
		if node != nil {
			values[name] = node
		}
	}
	for name, relationship := range pathCtx.rels {
		if relationship != nil {
			values[name] = relationship
		}
	}
	for name, path := range pathCtx.paths {
		if path != nil {
			values[name] = e.pathContextRowValue(ctx, path)
		}
	}
	return values
}

// relationshipOnlyPath reports whether a path context entry is a
// variable-length relationship variable: the context keeps it as a
// PathResult holding only the relationships.
func relationshipOnlyPath(path *PathResult) bool {
	return len(path.Nodes) == 0
}

// relationshipListValue is a variable-length relationship variable's Cypher
// value: its relationships in path order.
func relationshipListValue(relationships []*storage.Edge) []interface{} {
	values := make([]interface{}, len(relationships))
	for index, relationship := range relationships {
		values[index] = relationship
	}
	return values
}

// pathContextEntryValue is a path context entry's value for the path-context
// expression evaluator: a variable-length relationship variable is its list
// of relationships, a named path the evaluator's path map.
func pathContextEntryValue(path *PathResult) interface{} {
	if relationshipOnlyPath(path) {
		return relationshipListValue(path.Relationships)
	}
	return map[string]interface{}{
		"_pathResult": path,
		"length":      path.Length,
		"nodes":       path.Nodes,
		"rels":        path.Relationships,
	}
}

// pathContextRowValue is a path context entry's value for the row
// evaluator: a variable-length relationship variable is its list of
// relationships, a named path the pipeline's path map (#882).
func (e *StorageExecutor) pathContextRowValue(ctx context.Context, path *PathResult) interface{} {
	if relationshipOnlyPath(path) {
		return relationshipListValue(path.Relationships)
	}
	return e.pathToMapContext(ctx, *path)
}

// buildPathContext creates a context for evaluating expressions over a path
func (e *StorageExecutor) buildPathContext(path PathResult, match *TraversalMatch) PathContext {
	ctx := PathContext{
		pathLength:   path.Length,        // Store path length for length(path) function
		allPathEdges: path.Relationships, // Store all edges for relationships(path)
		allPathNodes: path.Nodes,         // Store all nodes for nodes(path)
	}

	// Map the path variable if present (for path functions like relationships(path), nodes(path))
	if match.PathVariable != "" {
		pathCopy := path // Make a copy to store pointer
		ctx.bindPath(match.PathVariable, &pathCopy)
	}

	// Map start node
	if match.StartNode.variable != "" && len(path.Nodes) > 0 {
		ctx.bindNode(match.StartNode.variable, path.Nodes[0])
	}

	// Map end node
	if match.EndNode.variable != "" && len(path.Nodes) > 0 {
		ctx.bindNode(match.EndNode.variable, path.Nodes[len(path.Nodes)-1])
	}

	// For chained patterns, map intermediate nodes
	// Path nodes layout: [startNode, intermediate1, intermediate2, ..., endNode]
	// IntermediateNodes layout: [intermediate1, intermediate2, ...]
	if match.IsChained && len(match.IntermediateNodes) > 0 {
		nodeOffset := 0
		for i, intermediateInfo := range match.IntermediateNodes {
			if i < len(path.SegmentLengths) {
				nodeOffset += path.SegmentLengths[i]
			} else {
				nodeOffset++
			}
			if intermediateInfo.variable != "" {
				pathIdx := nodeOffset
				if pathIdx < len(path.Nodes) {
					ctx.bindNode(intermediateInfo.variable, path.Nodes[pathIdx])
				}
			}
		}

		// Also map relationships from each segment
		relationshipOffset := 0
		for i, seg := range match.Segments {
			segmentLength := 1
			if i < len(path.SegmentLengths) {
				segmentLength = path.SegmentLengths[i]
			}
			segmentEnd := relationshipOffset + segmentLength
			if segmentEnd > len(path.Relationships) {
				segmentEnd = len(path.Relationships)
			}
			if seg.Relationship.Variable != "" {
				if seg.Relationship.VariableLength {
					relationships := append([]*storage.Edge{}, path.Relationships[relationshipOffset:segmentEnd]...)
					ctx.bindPath(seg.Relationship.Variable, &PathResult{Relationships: relationships})
				} else if relationshipOffset < segmentEnd {
					ctx.bindRelationship(seg.Relationship.Variable, path.Relationships[relationshipOffset])
				}
			}
			relationshipOffset = segmentEnd
		}
	} else {
		// Map relationship (single segment)
		if match.Relationship.Variable != "" {
			if match.Relationship.VariableLength {
				relationships := append([]*storage.Edge{}, path.Relationships...)
				ctx.bindPath(match.Relationship.Variable, &PathResult{Relationships: relationships})
			} else if len(path.Relationships) > 0 {
				ctx.bindRelationship(match.Relationship.Variable, path.Relationships[0])
			}
		}
	}

	return ctx
}

// getRelType gets the type of a relationship - used for type(r) function
func (e *StorageExecutor) getRelType(ctx context.Context, relID storage.EdgeID) string {
	edge, err := e.storage.GetEdge(ctx, relID)
	if err != nil || edge == nil {
		return ""
	}
	return edge.Type
}

// filterPathsByWhere filters paths based on a WHERE clause condition.
// This evaluates conditions like "i.name = 'value'" against each path's
// context. extra merges the row's other bindings into the context, so a
// predicate can also reference seed-row variables beyond the path endpoints
// (#581: WHERE length(p) > limit.n). With a positive limit it stops once that many
// paths have passed: what no row needs is not evaluated.
func (e *StorageExecutor) filterPathsByWhere(ctx context.Context, paths []PathResult, matches *TraversalMatch, whereClause string, extra map[string]interface{}, limit int) []PathResult {
	if whereClause == "" {
		return paths
	}

	var filtered []PathResult
	where, asked := prepareRowPredicate(strings.TrimSpace(whereClause)), askCondition(ctx, whereClause)
	for _, path := range paths {
		context := e.buildPathContext(path, matches)
		for name, value := range extra {
			switch v := value.(type) {
			case *storage.Node:
				if v != nil {
					context.bindNode(name, v)
				}
			case *storage.Edge:
				if v != nil {
					context.bindRelationship(name, v)
				}
			}
		}
		values := e.pathContextValues(ctx, context)
		bindParameterRow(ctx, values)
		if asked.answered(where.holds(e, asked.ctx, values)) {
			if filtered = append(filtered, path); len(filtered) == limit {
				break
			}
		}
	}
	return filtered
}

// evaluateWhereOnPath evaluates a WHERE condition against a path context.
// Handles conditions like: i.name = 'value', e.score < 90, etc.
func (e *StorageExecutor) evaluateWhereOnPath(ctx context.Context, whereClause string, pathCtx PathContext) bool {
	values := e.pathContextValues(ctx, pathCtx)
	bindParameterRow(ctx, values)
	return e.evaluateRowPredicate(ctx, strings.TrimSpace(whereClause), values)
}
