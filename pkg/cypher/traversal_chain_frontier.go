package cypher

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/storage"
)

const chainFrontierPaths = 256

type chainFrontier struct {
	ctx       context.Context
	executor  *StorageExecutor
	match     *TraversalMatch
	store     storage.Engine
	read      TraversalContext
	adjoin    storage.AdjacentEdgeDirection
	typeEdges map[storage.EntityIdentity][]*storage.Edge
	packed    *storage.PackedEdgeWindow
	revision  uint64
	pathCount int
}

func (e *StorageExecutor) chainFrontierReader(ctx context.Context, match *TraversalMatch, paths int, collecting bool) *chainFrontier {
	// A memo was admitted only for current, native read-only queries with a
	// complete endpoint projection. Preserve selective predicates and stopping
	// behavior on their existing point-driven paths.
	r := match.Relationship
	if !collecting || memoryScopeFromContext(ctx) != nil || paths < 32 || match.endpointMemo == nil || r.VariableLength || r.MinHops != 1 || r.MaxHops != 1 ||
		len(match.StartNode.properties)+len(match.EndNode.properties)+len(r.Properties) != 0 {
		return nil
	}
	var direction storage.AdjacentEdgeDirection
	switch r.Direction {
	case "outgoing":
		direction = storage.AdjacentOutgoing
	case "incoming":
		direction = storage.AdjacentIncoming
	case "both":
		direction = storage.AdjacentBoth
	default:
		return nil
	}
	return &chainFrontier{ctx: ctx, executor: e, match: match, store: e.getStorage(ctx), adjoin: direction, pathCount: paths,
		read: TraversalContext{cancelCtx: ctx, relTypes: r.Types, maxHops: 1, edgePopulation: paths,
			relationshipsNeedOnlyHeaders: traversalRelationshipsNeedOnlyHeaders(ctx, match)}}
}

// load discards a packed source before publishing results if a concurrent
// change made its committed snapshot unsuitable. Only the speculative route
// is retried; the existing adjacency owner handles the same input window.
func (f *chainFrontier) load(paths []PathResult) (int, bool) {
	if f.packed != nil && !f.packedCurrent() {
		f.closePacked()
	}
	consumed, ok := f.loadWindow(paths)
	if f.packed != nil && ok && !f.packedCurrent() {
		f.closePacked()
		return f.loadWindow(paths)
	}
	return consumed, ok
}

func (f *chainFrontier) packedCurrent() bool {
	revision, valid, err := storage.ReadGraphMutationVersion(f.store)
	return err == nil && valid && revision == f.revision && f.packed.Available()
}

func (f *chainFrontier) closePacked() {
	if f.packed != nil {
		f.packed.Close()
		f.packed = nil
	}
}

// loadWindow shares adjacency and projected endpoints across one fixed
// segment's window. The walker still owns pattern and path admission.
func (f *chainFrontier) loadWindow(paths []PathResult) (int, bool) {
	f.match.pinnedByStart, f.match.endpointBatch = nil, nil
	paths = paths[:min(len(paths), chainFrontierPaths)]
	if len(paths) < 8 {
		return len(paths), true
	}
	const edgeBudget = 512 << 10
	if f.typeEdges != nil {
		current, valid, err := storage.ReadGraphMutationVersion(f.store)
		if err != nil || !valid || current != f.revision {
			f.typeEdges = nil
		}
	}
	var bytes int64
	edgesBySource := make(map[storage.EntityIdentity][]*storage.Edge, len(paths))
	images := make(map[storage.NodeID]*storage.Node, len(paths))
	ids := make([]storage.NodeID, 0, len(paths))
	memo := f.match.endpointMemo
	reuse := memo.refresh()
	usedMemo := false
	end := len(paths)
	var window map[storage.NodeID][]*storage.Edge
	// The scan retains one directional cursor for a large frontier. Small and
	// selective frontiers keep their existing per-source and cache paths.
	const minWindowPopulation = 4096
	if f.pathCount >= minWindowPopulation && f.typeEdges == nil && f.packed == nil && f.adjoin != storage.AdjacentBoth {
		sources := make([]storage.NodeID, 0, len(paths))
		seen := make(map[storage.NodeID]struct{}, len(paths))
		for _, path := range paths {
			if len(path.Nodes) == 0 {
				continue
			}
			source := path.Nodes[len(path.Nodes)-1]
			if source == nil || !f.executor.pipelineNodeMatchesPattern(f.ctx, source, f.match.StartNode) {
				continue
			}
			id, valid := source.Identity().NodeLookupID(f.store)
			if !valid {
				continue
			}
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			sources = append(sources, id)
		}
		request := statementAdjacentRead(f.ctx, storage.AdjacentEdgeRead{
			Direction: f.adjoin, Types: f.read.relTypes, EstimatedPopulation: f.read.edgePopulation,
			Headers: f.read.relationshipsNeedOnlyHeaders,
		})
		results, err := storage.ReadAdjacencyWindow(f.ctx, f.store, request, sources, edgeBudget)
		if err != nil {
			recordExpressionFailure(f.ctx, err)
			return 0, false
		}
		if results != nil {
			window = make(map[storage.NodeID][]*storage.Edge, len(results))
			for i, edges := range results {
				window[sources[i]] = edges
				recordAdjacentPopulation(f.ctx, request, edges)
			}
		}
	}
	for index, path := range paths {
		if f.ctx.Err() != nil {
			return 0, false
		}
		if len(path.Nodes) == 0 {
			continue
		}
		source := path.Nodes[len(path.Nodes)-1]
		if source == nil {
			continue
		}
		identity := source.Identity()
		if _, loaded := edgesBySource[identity]; loaded || !f.executor.pipelineNodeMatchesPattern(f.ctx, source, f.match.StartNode) {
			continue
		}
		id, valid := identity.NodeLookupID(f.store)
		if !valid {
			continue
		}
		edges := f.typeEdges[identity]
		if batch, ok := window[id]; ok {
			edges = batch
		} else if window != nil {
			// The byte limit stopped the shared scan before this source. The
			// next window starts here without repeating earlier expansions.
			end = index
			break
		} else if f.packed != nil {
			var err error
			edges, err = f.packed.Source(f.ctx, id)
			if err != nil {
				recordExpressionFailure(f.ctx, err)
				return 0, false
			}
		} else if f.typeEdges == nil {
			edges = f.executor.traversalEdges(&f.read, id, f.adjoin)
			if getExpressionFailure(f.ctx) != nil {
				return 0, false
			}
		}
		for _, edge := range edges {
			bytes += storage.EstimateEdgeReadCacheBytes(edge)
			if bytes > edgeBudget {
				break
			}
		}
		if bytes > edgeBudget {
			if index == 0 {
				edgesBySource[identity] = edges
				f.match.pinnedByStart = edgesBySource
				return 1, true
			}
			end = index
			break
		}
		for _, edge := range edges {
			next := edge.StartIdentity()
			if f.adjoin == storage.AdjacentOutgoing || (f.adjoin == storage.AdjacentBoth && next == identity) {
				next = edge.EndIdentity()
			}
			id, valid := next.NodeLookupID(f.store)
			if !valid {
				continue
			}
			if _, known := images[id]; !known {
				var image *storage.Node
				if reuse {
					image = memo.nodes[id]
				}
				images[id] = image
				if image == nil {
					ids = append(ids, id)
				} else {
					usedMemo = true
				}
			}
		}
		edgesBySource[identity] = edges
	}
	selection := storage.NodeSelection{IDs: ids, Properties: f.match.endpointProperties, EstimatedPopulation: f.pathCount}
	if len(ids) != 0 {
		if err := readTraversalNodeImages(f.ctx, f.store, selection, images); err != nil {
			recordExpressionFailure(f.ctx, err)
			return 0, false
		}
	}
	if reuse && memo.refresh() {
		for _, id := range ids {
			if image := images[id]; image != nil {
				memo.keep(id, image)
			}
		}
	} else if usedMemo {
		// A publish between the memo hits and the selection could mix two
		// revisions. Select the whole window from one authoritative read.
		ids = ids[:0]
		for id := range images {
			ids = append(ids, id)
			images[id] = nil
		}
		selection.IDs = ids
		if err := readTraversalNodeImages(f.ctx, f.store, selection, images); err != nil {
			recordExpressionFailure(f.ctx, err)
			return 0, false
		}
	}
	f.match.pinnedByStart, f.match.endpointBatch = edgesBySource, images
	return end, true
}

// preload trades random adjacency seeks for one ordered type stream only when
// a broad frontier can amortize the scan and the retained type can fit.
func (f *chainFrontier) preload(paths int) bool {
	const maxEdges, maxBytes = 65536, 16 << 20
	if paths < 4096 || len(f.read.relTypes) != 1 || f.adjoin == storage.AdjacentBoth {
		return true
	}
	if !f.read.relationshipsNeedOnlyHeaders {
		if f.match.IntermediateNode {
			return true
		}
		kind := f.read.relTypes[0]
		count, countErr := f.store.EdgeCountByType(f.ctx, kind)
		total, totalErr := f.store.EdgeCount(f.ctx)
		if countErr != nil || count <= 8192 || totalErr != nil || count < total/2 {
			return true
		}
		revision, valid, err := storage.ReadGraphMutationVersion(f.store)
		if err != nil || !valid {
			return true
		}
		packed, err := storage.OpenPackedEdgeWindow(f.ctx, f.store, storage.AdjacentEdgeRead{
			Direction: f.adjoin, Types: f.read.relTypes, ReadPolicy: storage.SnapshotEdgeMatch,
		}, 48<<20)
		if err != nil {
			recordExpressionFailure(f.ctx, err)
			return false
		}
		f.packed, f.revision = packed, revision
		return true
	}
	kind := f.read.relTypes[0]
	count, err := f.store.EdgeCountByType(f.ctx, kind)
	if err != nil || count <= 0 || count > int64(min(maxEdges, paths/2)) {
		return true
	}
	revision, valid, err := storage.ReadGraphMutationVersion(f.store)
	if err != nil || !valid {
		return true
	}
	bySource := make(map[storage.EntityIdentity][]*storage.Edge)
	var bytes int64
	complete := true
	err = storage.StreamEdgesByType(f.ctx, f.store, kind, func(edge *storage.Edge) error {
		bytes += storage.EstimateEdgeReadCacheBytes(edge) + 64
		if bytes > maxBytes {
			complete = false
			return storage.ErrIterationStopped
		}
		source := edge.StartIdentity()
		if f.adjoin == storage.AdjacentIncoming {
			source = edge.EndIdentity()
		}
		bySource[source] = append(bySource[source], edge)
		return nil
	})
	if err != nil && !errors.Is(err, storage.ErrIterationStopped) {
		recordExpressionFailure(f.ctx, err)
		return false
	}
	if err == nil && complete {
		f.typeEdges, f.revision = bySource, revision
	}
	return true
}

func initialChainPaths(nodes []*storage.Node) []PathResult {
	paths := make([]PathResult, len(nodes))
	for index := range nodes {
		paths[index].Nodes = nodes[index : index+1 : index+1]
	}
	return paths
}

func pathResultsReuseRelationship(left, right PathResult) bool {
	for _, leftRelationship := range left.Relationships {
		for _, rightRelationship := range right.Relationships {
			if leftRelationship != nil && rightRelationship != nil && leftRelationship.Identity() == rightRelationship.Identity() {
				return true
			}
		}
	}
	return false
}
