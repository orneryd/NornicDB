// Package cypher implements APOC graph algorithms for Neo4j compatibility.
package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers come from procedure_result_columns.go.

import (
	"container/heap"
	"context"
	"fmt"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"slices"
	"sort"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// Priority Queue for Dijkstra/A*
type pathItem struct {
	nodeID storage.NodeID
	cost   float64
	path   []storage.NodeID
	index  int
}

type priorityQueue []*pathItem

func (pq priorityQueue) Len() int           { return len(pq) }
func (pq priorityQueue) Less(i, j int) bool { return pq[i].cost < pq[j].cost }
func (pq priorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].index = i
	pq[j].index = j
}
func (pq *priorityQueue) Push(x interface{}) {
	item := x.(*pathItem)
	item.index = len(*pq)
	*pq = append(*pq, item)
}
func (pq *priorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	*pq = old[0 : n-1]
	return item
}

// readGraphAdjacency reads the relationships attached to one node in both
// directions: the outgoing relationships it starts and the incoming ones it
// ends. It is the one read owner of the undirected adjacency the path
// algorithms and the path expander follow: getNodeEdges concatenates the two
// halves and apocSteps selects among them, so one request is one read and no
// caller repeats the pair.
//
// A read that failed is the statement's failure, recorded on the statement's
// failure owner that the public route returns: these callers feed algorithms
// whose result cannot express a read error, so a swallowed failure would report
// a partial graph as the graph. The entries storage handed over before a
// failure stay what the remaining work sees.
func (e *StorageExecutor) readGraphAdjacency(ctx context.Context, nodeID storage.NodeID) (outgoing, incoming []*storage.Edge) {
	outgoing, err := e.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: nodeID})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil, nil
	}
	incoming, err = e.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: nodeID})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return outgoing, nil
	}
	return outgoing, incoming
}

// getNodeEdges returns all edges for a node.
func (e *StorageExecutor) getNodeEdges(ctx context.Context, nodeID storage.NodeID) []*storage.Edge {
	outgoing, incoming := e.readGraphAdjacency(ctx, nodeID)
	var result []*storage.Edge
	result = append(result, outgoing...)
	result = append(result, incoming...)
	return result
}

// callApocAlgoDijkstra implements Dijkstra's shortest path.
func (e *StorageExecutor) callApocAlgoDijkstra(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	e, args = e.graphReadArguments(ctx, args, 2)
	const procedure = "apoc.algo.dijkstra"
	startID, endID, steps, err := pathAlgorithmArguments(procedure, args)
	if err != nil {
		return nil, err
	}
	weightProp, err := optionalProcedureString(procedure, args, 3, "weightPropertyName", "")
	if err != nil {
		return nil, err
	}
	// Keep the legacy omitted fallback; an explicitly supplied fifth argument
	// selects the cost of relationships without the requested weight property.
	defaultWeight := 1.0
	if value := procedureArgument(args, 4); value != nil {
		var numeric bool
		defaultWeight, numeric = strictNumericValue(value)
		if !numeric {
			return nil, procedureArgumentTypeError(procedure, "defaultWeight", "FLOAT", value)
		}
	}
	path, weight := e.dijkstra(ctx, startID, endID, steps, weightProp, defaultWeight)
	if path == nil {
		return &ExecuteResult{Columns: columnNames(pathWeightColumns), Rows: [][]interface{}{}}, nil
	}
	return &ExecuteResult{Columns: columnNames(pathWeightColumns), Rows: [][]interface{}{{e.storage.(*graphIdentityStorage).outputPath(path), weight}}}, nil
}

func (e *StorageExecutor) dijkstra(ctx context.Context, startID, endID storage.NodeID, steps []apocRelationshipStep, weightProp string, defaultWeight float64) ([]storage.NodeID, float64) {
	dist := make(map[storage.NodeID]float64)
	dist[startID] = 0
	pq := &priorityQueue{}
	heap.Init(pq)
	heap.Push(pq, &pathItem{nodeID: startID, cost: 0, path: []storage.NodeID{startID}})
	visited := make(map[storage.NodeID]bool)

	for pq.Len() > 0 {
		current := heap.Pop(pq).(*pathItem)
		if visited[current.nodeID] {
			continue
		}
		visited[current.nodeID] = true
		if current.nodeID == endID {
			return current.path, current.cost
		}
		for _, edge := range e.apocSteps(ctx, current.nodeID, steps) {
			neighbor := otherEnd(edge, current.nodeID)
			if visited[neighbor] {
				continue
			}
			weight := defaultWeight
			if weightProp != "" {
				if w, ok := edge.Properties[weightProp]; ok {
					if wf, ok := toFloat64(w); ok {
						weight = wf
					}
				}
			}
			newDist := dist[current.nodeID] + weight
			if oldDist, exists := dist[neighbor]; !exists || newDist < oldDist {
				dist[neighbor] = newDist
				newPath := append([]storage.NodeID{}, current.path...)
				newPath = append(newPath, neighbor)
				heap.Push(pq, &pathItem{nodeID: neighbor, cost: newDist, path: newPath})
			}
		}
	}
	return nil, 0
}

// callApocAlgoAStar implements A* pathfinding.
func (e *StorageExecutor) callApocAlgoAStar(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	e, args = e.graphReadArguments(ctx, args, 2)
	const procedure = "apoc.algo.aStar"
	startID, endID, steps, err := pathAlgorithmArguments(procedure, args)
	if err != nil {
		return nil, err
	}
	weightProp, err := optionalProcedureString(procedure, args, 3, "weightPropertyName", "")
	if err != nil {
		return nil, err
	}
	latProp, err := optionalProcedureString(procedure, args, 4, "latPropertyName", "lat")
	if err != nil {
		return nil, err
	}
	lonProp, err := optionalProcedureString(procedure, args, 5, "lonPropertyName", "lon")
	if err != nil {
		return nil, err
	}
	path, weight := e.astar(ctx, startID, endID, steps, weightProp, latProp, lonProp)
	if path == nil {
		return &ExecuteResult{Columns: columnNames(pathWeightColumns), Rows: [][]interface{}{}}, nil
	}
	return &ExecuteResult{Columns: columnNames(pathWeightColumns), Rows: [][]interface{}{{e.storage.(*graphIdentityStorage).outputPath(path), weight}}}, nil
}

func (e *StorageExecutor) astar(ctx context.Context, startID, endID storage.NodeID, steps []apocRelationshipStep, weightProp, latProp, lonProp string) ([]storage.NodeID, float64) {
	endNode, err := e.getQueryNode(ctx, e.storage, endID)
	if err != nil {
		return nil, 0
	}
	endLat, endLon := 0.0, 0.0
	if lat, ok := endNode.Properties[latProp]; ok {
		if f, ok := toFloat64(lat); ok {
			endLat = f
		}
	}
	if lon, ok := endNode.Properties[lonProp]; ok {
		if f, ok := toFloat64(lon); ok {
			endLon = f
		}
	}
	heuristic := func(nodeID storage.NodeID) float64 {
		node, err := e.getQueryNode(ctx, e.storage, nodeID)
		if err != nil {
			return 0
		}
		lat, lon := 0.0, 0.0
		if l, ok := node.Properties[latProp]; ok {
			if f, ok := toFloat64(l); ok {
				lat = f
			}
		}
		if l, ok := node.Properties[lonProp]; ok {
			if f, ok := toFloat64(l); ok {
				lon = f
			}
		}
		return math.Sqrt((lat-endLat)*(lat-endLat) + (lon-endLon)*(lon-endLon))
	}
	gScore := make(map[storage.NodeID]float64)
	gScore[startID] = 0
	pq := &priorityQueue{}
	heap.Init(pq)
	heap.Push(pq, &pathItem{nodeID: startID, cost: heuristic(startID), path: []storage.NodeID{startID}})
	visited := make(map[storage.NodeID]bool)

	for pq.Len() > 0 {
		current := heap.Pop(pq).(*pathItem)
		if current.nodeID == endID {
			return current.path, gScore[endID]
		}
		if visited[current.nodeID] {
			continue
		}
		visited[current.nodeID] = true
		for _, edge := range e.apocSteps(ctx, current.nodeID, steps) {
			neighbor := otherEnd(edge, current.nodeID)
			if visited[neighbor] {
				continue
			}
			weight := 1.0
			if weightProp != "" {
				if w, ok := edge.Properties[weightProp]; ok {
					if wf, ok := toFloat64(w); ok {
						weight = wf
					}
				}
			}
			tentativeG := gScore[current.nodeID] + weight
			if oldG, exists := gScore[neighbor]; !exists || tentativeG < oldG {
				gScore[neighbor] = tentativeG
				newPath := append([]storage.NodeID{}, current.path...)
				newPath = append(newPath, neighbor)
				heap.Push(pq, &pathItem{nodeID: neighbor, cost: tentativeG + heuristic(neighbor), path: newPath})
			}
		}
	}
	return nil, 0
}

// callApocAlgoAllSimplePaths finds all simple paths of at most maxNodes
// relationships, as in APOC (#1185): below 1, none.
func (e *StorageExecutor) callApocAlgoAllSimplePaths(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	e, args = e.graphReadArguments(ctx, args, 2)
	const procedure = "apoc.algo.allSimplePaths"
	startID, endID, steps, err := pathAlgorithmArguments(procedure, args)
	if err != nil {
		return nil, err
	}
	maxNodes, err := requiredProcedureInteger(procedure, args, 3, "maxNodes")
	if err != nil {
		return nil, err
	}
	var paths [][]storage.NodeID
	if maxNodes > 0 {
		paths = e.findAllSimplePaths(ctx, startID, endID, steps, int(maxNodes))
	}
	rows := make([][]interface{}, len(paths))
	for i, path := range paths {
		rows[i] = []interface{}{e.storage.(*graphIdentityStorage).outputPath(path)}
	}
	return &ExecuteResult{Columns: columnNames(pathColumns), Rows: rows}, nil
}

func (e *StorageExecutor) findAllSimplePaths(ctx context.Context, startID, endID storage.NodeID, steps []apocRelationshipStep, maxDepth int) [][]storage.NodeID {
	var result [][]storage.NodeID
	visited := make(map[storage.NodeID]bool)
	var dfs func(current storage.NodeID, path []storage.NodeID, depth int)
	dfs = func(current storage.NodeID, path []storage.NodeID, depth int) {
		if depth > maxDepth {
			return
		}
		if current == endID {
			pathCopy := make([]storage.NodeID, len(path))
			copy(pathCopy, path)
			result = append(result, pathCopy)
			return
		}
		visited[current] = true
		defer func() { visited[current] = false }()
		for _, edge := range e.apocSteps(ctx, current, steps) {
			neighbor := otherEnd(edge, current)
			if visited[neighbor] {
				continue
			}
			dfs(neighbor, append(path, neighbor), depth+1)
		}
	}
	dfs(startID, []storage.NodeID{startID}, 0)
	return result
}

// callApocAlgoPageRank computes PageRank.
func (e *StorageExecutor) callApocAlgoPageRank(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	const procedure = "apoc.algo.pageRank"
	graph, nodes, config, err := e.readAlgorithmGraph(ctx, procedure, args)
	if err != nil {
		return nil, err
	}
	// The config map: iterations (default 20) and dampingFactor (0.85).
	iterations, damping := 20, 0.85
	if n, ok := fastRPConfigInt(config["iterations"]); ok && n > 0 {
		iterations = n
	}
	if d, ok := toFloat64(config["dampingFactor"]); ok && d > 0 && d < 1 {
		damping = d
	}
	scores, err := graph.computePageRank(ctx, nodes, damping, iterations)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := graphAlgorithmRows(nodes, scores)
	return &ExecuteResult{Columns: columnNames(nodeScoreColumns), Rows: rows}, nil
}

// algorithmWork observes a whole-graph algorithm's caller after every
// pipelineMaterializedCancelCheck units of its own loop work: a node visited, an
// adjacency entry read, a predecessor or a scored entry charged. Each sweep that
// can run over the population, or over one node's incidence, charges its
// iterations here, so the work between two observations is bounded by that
// stride however long the sweep is. The count is a local integer: no allocation
// per record and no goroutine.
type algorithmWork struct {
	ctx  context.Context
	left int
}

// algorithmWorkFor starts the work count of one algorithm pass.
func algorithmWorkFor(ctx context.Context) algorithmWork {
	return algorithmWork{ctx: ctx, left: pipelineMaterializedCancelCheck}
}

// charge counts one unit of algorithm work and returns the caller's error once
// the stride is spent.
func (w *algorithmWork) charge() error { return w.chargeUnits(1) }

// chargeUnits counts units of work that one step does without a look in
// between, such as the comparison of two adjacency lists.
func (w *algorithmWork) chargeUnits(units int) error {
	w.left -= units
	if w.left > 0 {
		return nil
	}
	w.left = pipelineMaterializedCancelCheck
	return w.ctx.Err()
}

// sortAlgorithmWork sorts items stably and counts each comparison as work, so a
// caller that cancels doesn't wait for the sort of a very long adjacency list.
// After an error the items are in no particular order.
func sortAlgorithmWork[T any](work *algorithmWork, items []T, compare func(a, b T) int) error {
	var stopped error
	slices.SortStableFunc(items, func(a, b T) int {
		if stopped == nil {
			stopped = work.charge()
		}
		if stopped != nil {
			return 0
		}
		return compare(a, b)
	})
	return stopped
}

// computePageRank ranks the given nodes over the relationships between
// them: a relationship to a node outside the set carries no score, and no
// outside node is ranked (#1164). The caller's context is observed in the
// adjacency scan, in every iteration and every pipelineMaterializedCancelCheck
// units of a sweep (a score initialized, an adjacency entry, a reset score, a
// dangling share or a target), so a canceled read retires the remaining rank
// instead of finishing the pass. A failed adjacency read is returned as the
// call's error, not ranked as an empty incidence.
func (e *StorageExecutor) computePageRank(ctx context.Context, nodes []*storage.Node, damping float64, iterations int) (map[storage.NodeID]float64, error) {
	if len(nodes) == 0 {
		return map[storage.NodeID]float64{}, nil
	}
	n := float64(len(nodes))
	work := algorithmWorkFor(ctx)
	scores := make(map[storage.NodeID]float64, len(nodes))
	newScores := make(map[storage.NodeID]float64, len(nodes))
	for _, node := range nodes {
		if err := work.charge(); err != nil {
			return nil, err
		}
		scores[node.ID] = 1.0 / n
	}
	targets := make(map[storage.NodeID][]storage.NodeID, len(nodes))
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		edges, err := e.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: node.ID})
		if err != nil {
			return nil, err
		}
		for _, edge := range edges {
			if err := work.charge(); err != nil {
				return nil, err
			}
			if _, inSet := scores[edge.EndNode]; inSet {
				targets[node.ID] = append(targets[node.ID], edge.EndNode)
			}
		}
	}
	for i := 0; i < iterations; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for _, node := range nodes {
			if err := work.charge(); err != nil {
				return nil, err
			}
			newScores[node.ID] = (1.0 - damping) / n
		}
		for _, node := range nodes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if len(targets[node.ID]) == 0 {
				share := damping * scores[node.ID] / n
				for _, other := range nodes {
					if err := work.charge(); err != nil {
						return nil, err
					}
					newScores[other.ID] += share
				}
				continue
			}
			share := damping * scores[node.ID] / float64(len(targets[node.ID]))
			for _, target := range targets[node.ID] {
				if err := work.charge(); err != nil {
					return nil, err
				}
				newScores[target] += share
			}
		}
		scores, newScores = newScores, scores
	}
	return scores, nil
}

// callApocAlgoBetweenness computes betweenness centrality.
func (e *StorageExecutor) callApocAlgoBetweenness(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	graph, nodes, _, err := e.readAlgorithmGraph(ctx, "apoc.algo.betweenness", args)
	if err != nil {
		return nil, err
	}
	scores, err := graph.computeBetweenness(ctx, nodes)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := graphAlgorithmRows(nodes, scores)
	return &ExecuteResult{Columns: columnNames(nodeScoreColumns), Rows: rows}, nil
}

// computeBetweenness ranks the given nodes by the shortest paths between them
// that pass through each node. The caller's context is observed per source, per
// adjacency read and every pipelineMaterializedCancelCheck units of a sweep (an
// incident entry, a source's initialized maps, a delta, a stacked node, a
// predecessor or a normalized score), so a canceled read retires the remaining
// rankings instead of finishing the pass. A failed adjacency read is returned
// as the call's error, not ranked as an empty incidence.
func (e *StorageExecutor) computeBetweenness(ctx context.Context, nodes []*storage.Node) (map[storage.NodeID]float64, error) {
	work := algorithmWorkFor(ctx)
	scores := make(map[storage.NodeID]float64)
	for _, node := range nodes {
		if err := work.charge(); err != nil {
			return nil, err
		}
		scores[node.ID] = 0
	}
	for _, s := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		stack := []storage.NodeID{}
		pred := make(map[storage.NodeID][]storage.NodeID)
		sigma := make(map[storage.NodeID]float64)
		dist := make(map[storage.NodeID]int)
		for _, node := range nodes {
			if err := work.charge(); err != nil {
				return nil, err
			}
			pred[node.ID] = []storage.NodeID{}
			sigma[node.ID] = 0
			dist[node.ID] = -1
		}
		sigma[s.ID] = 1
		dist[s.ID] = 0
		queue := []storage.NodeID{s.ID}
		for len(queue) > 0 {
			v := queue[0]
			queue = queue[1:]
			stack = append(stack, v)
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			edges, err := e.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: v})
			if err != nil {
				return nil, err
			}
			for _, edge := range edges {
				if err := work.charge(); err != nil {
					return nil, err
				}
				w := edge.EndNode
				if dist[w] < 0 {
					queue = append(queue, w)
					dist[w] = dist[v] + 1
				}
				if dist[w] == dist[v]+1 {
					sigma[w] += sigma[v]
					pred[w] = append(pred[w], v)
				}
			}
		}
		delta := make(map[storage.NodeID]float64)
		for _, node := range nodes {
			if err := work.charge(); err != nil {
				return nil, err
			}
			delta[node.ID] = 0
		}
		for len(stack) > 0 {
			if err := work.charge(); err != nil {
				return nil, err
			}
			w := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for _, v := range pred[w] {
				if err := work.charge(); err != nil {
					return nil, err
				}
				delta[v] += (sigma[v] / sigma[w]) * (1 + delta[w])
			}
			if w != s.ID {
				scores[w] += delta[w]
			}
		}
	}
	n := float64(len(nodes))
	if n > 2 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		norm := 2.0 / ((n - 1) * (n - 2))
		for id := range scores {
			if err := work.charge(); err != nil {
				return nil, err
			}
			scores[id] *= norm
		}
	}
	return scores, nil
}

// callApocAlgoCloseness computes closeness centrality.
func (e *StorageExecutor) callApocAlgoCloseness(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	graph, nodes, _, err := e.readAlgorithmGraph(ctx, "apoc.algo.closeness", args)
	if err != nil {
		return nil, err
	}
	scores, err := graph.computeCloseness(ctx, nodes)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rows := graphAlgorithmRows(nodes, scores)
	return &ExecuteResult{Columns: columnNames(nodeScoreColumns), Rows: rows}, nil
}

// computeCloseness ranks the given nodes by how close they are to the nodes
// they reach. The caller's context is observed per source, per adjacency read
// and every pipelineMaterializedCancelCheck units of a sweep (a distance
// initialized or an incident entry), so a canceled read retires the remaining
// rankings instead of finishing the pass.
func (e *StorageExecutor) computeCloseness(ctx context.Context, nodes []*storage.Node) (map[storage.NodeID]float64, error) {
	work := algorithmWorkFor(ctx)
	scores := make(map[storage.NodeID]float64)
	n := len(nodes)
	for _, source := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dist := make(map[storage.NodeID]int)
		for _, node := range nodes {
			if err := work.charge(); err != nil {
				return nil, err
			}
			dist[node.ID] = -1
		}
		dist[source.ID] = 0
		queue := []storage.NodeID{source.ID}
		totalDist := 0
		reachable := 0
		for len(queue) > 0 {
			current := queue[0]
			queue = queue[1:]
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			edges := e.getNodeEdges(ctx, current)
			for _, edge := range edges {
				if err := work.charge(); err != nil {
					return nil, err
				}
				neighbor := edge.EndNode
				if edge.StartNode != current {
					neighbor = edge.StartNode
				}
				if dist[neighbor] < 0 {
					dist[neighbor] = dist[current] + 1
					totalDist += dist[neighbor]
					reachable++
					queue = append(queue, neighbor)
				}
			}
		}
		if reachable > 0 && totalDist > 0 {
			scores[source.ID] = float64(reachable*reachable) / (float64(totalDist) * float64(n-1))
		} else {
			scores[source.ID] = 0
		}
	}
	return scores, nil
}

// callApocNeighborsTohop gets neighbors up to N hops.
func (e *StorageExecutor) callApocNeighborsTohop(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	e, args = e.graphReadArguments(ctx, args, 1)
	startID, relType, maxHops, err := parseNeighborArguments(args)
	if err != nil {
		return nil, err
	}
	neighbors, err := e.getNeighborsByhop(ctx, startID, relType, maxHops)
	if err != nil {
		return nil, err
	}
	rows := make([][]interface{}, 0)
	for _, group := range neighbors {
		for _, nodeID := range group {
			if nodeID == startID {
				continue
			}
			node, err := e.getQueryNode(ctx, e.storage, nodeID)
			if err != nil {
				return nil, err
			}
			rows = append(rows, []interface{}{graphIdentityNodeValue(node)})
		}
	}
	return &ExecuteResult{Columns: columnNames(nodeColumns), Rows: rows}, nil
}

func (e *StorageExecutor) getNeighborsByhop(ctx context.Context, startID storage.NodeID, relType string, maxHops int) ([][]storage.NodeID, error) {
	if relType == "" || maxHops < 1 {
		return nil, nil
	}
	filters := parseApocRelationshipFilter(relType)
	store := e.getStorage(ctx)
	if view, ok := e.storage.(*graphIdentityStorage); ok {
		store = view
	}
	visited := make(map[storage.NodeID]bool)
	visited[startID] = true
	current := []storage.NodeID{startID}
	var result [][]storage.NodeID
	for hop := 0; hop < maxHops && len(current) > 0; hop++ {
		var next []storage.NodeID
		includeStart := false
		for _, nodeID := range current {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			outgoing, err := store.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: nodeID})
			if err != nil {
				return nil, err
			}
			incoming, err := store.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: nodeID})
			if err != nil {
				return nil, err
			}
			edges := make([]*storage.Edge, 0, len(outgoing)+len(incoming))
			edges = append(edges, outgoing...)
			edges = append(edges, incoming...)
			for _, edge := range edges {
				allowed := false
				for _, filter := range filters {
					if filter.follows(edge, nodeID) {
						allowed = true
						break
					}
				}
				if !allowed {
					continue
				}
				neighbor := edge.EndNode
				if edge.StartNode != nodeID {
					neighbor = edge.StartNode
				}
				if neighbor == startID && hop == 0 {
					includeStart = true
				}
				if !visited[neighbor] {
					visited[neighbor] = true
					next = append(next, neighbor)
				}
			}
		}
		group := next
		if includeStart {
			group = append(group, startID)
		}
		result = append(result, group)
		current = next
	}
	return result, nil
}

// callApocNeighborsByhop gets neighbors grouped by hop.
func (e *StorageExecutor) callApocNeighborsByhop(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	e, args = e.graphReadArguments(ctx, args, 1)
	startID, relType, maxHops, err := parseNeighborArguments(args)
	if err != nil {
		return nil, err
	}
	neighborsByHop, err := e.getNeighborsByhop(ctx, startID, relType, maxHops)
	if err != nil {
		return nil, err
	}
	rows := make([][]interface{}, 0)
	if relType == "" {
		return &ExecuteResult{Columns: columnNames(apocNeighborsByhopColumns), Rows: rows}, nil
	}
	for depth := 0; depth < maxHops; depth++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var nodeIDs []storage.NodeID
		if depth < len(neighborsByHop) {
			nodeIDs = neighborsByHop[depth]
		}
		nodesList := make([]interface{}, 0, len(nodeIDs))
		for _, nodeID := range nodeIDs {
			node, err := e.getQueryNode(ctx, e.storage, nodeID)
			if err != nil {
				return nil, err
			}
			nodesList = append(nodesList, graphIdentityNodeValue(node))
		}
		rows = append(rows, []interface{}{nodesList})
	}
	return &ExecuteResult{Columns: columnNames(apocNeighborsByhopColumns), Rows: rows}, nil
}

func parseNeighborArguments(args []interface{}) (storage.NodeID, string, int, error) {
	if len(args) < 1 || len(args) > 3 {
		return "", "", 0, fmt.Errorf("neighbor procedures require between one and three arguments")
	}
	start, ok := args[0].(*storage.Node)
	if !ok || start == nil {
		return "", "", 0, fmt.Errorf("neighbor procedures require a node")
	}
	filter := ""
	if len(args) > 1 && args[1] != nil {
		filter, ok = args[1].(string)
		if !ok {
			return "", "", 0, fmt.Errorf("neighbor procedures require a relationship filter string")
		}
	}
	maxHops := 1
	if len(args) > 2 {
		if !isIntegerProcedureValue(args[2]) {
			return "", "", 0, fmt.Errorf("neighbor procedures require an integer distance")
		}
		maxHops = int(toInt64(args[2]))
	}
	return start.ID, filter, maxHops, nil
}

// pathAlgorithmArguments reads the arguments every path algorithm starts
// with: (startNode, endNode[, relTypesAndDirections]). A node may also be
// given by its id, NornicDB's kept form. relTypesAndDirections is APOC's
// "TYPE>|<TYPE|TYPE" (#1185), read as apoc.path's relationshipFilter: a type
// without a direction, and an empty filter, follow both directions.
func pathAlgorithmArguments(procedure string, args []interface{}) (start, end storage.NodeID, steps []apocRelationshipStep, err error) {
	if start, err = requiredProcedureNodeID(procedure, args, 0, "startNode"); err != nil {
		return "", "", nil, err
	}
	if end, err = requiredProcedureNodeID(procedure, args, 1, "endNode"); err != nil {
		return "", "", nil, err
	}
	filter, err := optionalProcedureString(procedure, args, 2, "relTypesAndDirections", "")
	if err != nil {
		return "", "", nil, err
	}
	return start, end, parseApocRelationshipFilter(filter), nil
}

// algorithmRows are a whole-graph algorithm's rows, {node, value}, one per
// given node that has a value, in the given nodes' order (a node listed twice
// once), so the same call on the same graph gives the same rows (#1183).
func algorithmRows[T any](nodes []*storage.Node, values map[storage.NodeID]T) [][]interface{} {
	rows := make([][]interface{}, 0, len(values))
	seen := make(map[storage.NodeID]struct{}, len(values))
	for _, node := range nodes {
		value, ok := values[node.ID]
		if _, listed := seen[node.ID]; !ok || listed {
			continue
		}
		seen[node.ID] = struct{}{}
		rows = append(rows, []interface{}{node, value})
	}
	return rows
}

// renumberInNodeOrder numbers communities 0, 1, … by their first node in the
// given nodes' order, so community IDs don't depend on map order (#1183). The
// numbering is charged against the caller's context at the same stride as the
// algorithm that asks for it.
func renumberInNodeOrder(ctx context.Context, nodes []*storage.Node, communities map[storage.NodeID]int) (map[storage.NodeID]int, error) {
	work := algorithmWorkFor(ctx)
	numbers := make(map[int]int)
	result := make(map[storage.NodeID]int, len(communities))
	for _, node := range nodes {
		if err := work.charge(); err != nil {
			return nil, err
		}
		community, ok := communities[node.ID]
		if !ok {
			continue
		}
		number, numbered := numbers[community]
		if !numbered {
			number = len(numbers)
			numbers[community] = number
		}
		result[node.ID] = number
	}
	return result, nil
}

// algorithmNodes reads the nodes a whole-graph algorithm runs over from its
// first argument: a LIST<NODE> (APOC's form: MATCH (n:L) WITH collect(n) AS
// nodes CALL apoc.algo.pageRank(nodes)), a label (a STRING, or a list of
// one), or none, null, an empty string or an empty list for every node.
//
// The reads themselves are reported by the identity graph reader they go
// through, which owns the population each one returned; this owner only orders
// the nodes the algorithm runs over. A LIST<NODE> is the caller's own values:
// the clause that produced them read them, so no second read happens for them.
func (e *StorageExecutor) algorithmNodes(ctx context.Context, procedure string, args []interface{}) ([]*storage.Node, error) {
	value := procedureArgument(args, 0)
	typeError := func() error {
		return procedureArgumentTypeError(procedure, "nodes", "LIST<NODE> or STRING", procedureArgument(args, 0))
	}
	if items, isList := cypherListValue(value); isList {
		if len(items) == 0 {
			return allNodesInIDOrder(ctx, e.storage)
		}
		if _, isNode := items[0].(*storage.Node); isNode {
			nodes := make([]*storage.Node, 0, len(items))
			for _, item := range items {
				node, isNode := item.(*storage.Node)
				if !isNode || node == nil {
					return nil, typeError()
				}
				nodes = append(nodes, node)
			}
			return nodes, nil
		}
		if len(items) != 1 {
			return nil, typeError()
		}
		value = items[0]
	}
	switch label := value.(type) {
	case nil:
		return allNodesInIDOrder(ctx, e.storage)
	case string:
		if label == "" {
			return allNodesInIDOrder(ctx, e.storage)
		}
		nodes, err := e.storage.GetNodesByLabel(ctx, label)
		if err != nil {
			return nil, err
		}
		return nodesInIDOrder(nodes), nil
	default:
		return nil, typeError()
	}
}

// allNodesInIDOrder reads every node an algorithm runs over and sorts it by
// ID, so the same graph gives the same order on every engine (#1183); a node
// list the caller passes keeps its order. It sorts a copy: storage may share
// the slice it returns. The scan's population is reported by the identity graph
// reader that performs it, where the read hands the nodes over.
func allNodesInIDOrder(ctx context.Context, engine storage.Engine) ([]*storage.Node, error) {
	nodes, err := engine.AllNodes(ctx)
	if err != nil {
		return nil, err
	}
	return nodesInIDOrder(nodes), nil
}

func nodesInIDOrder(nodes []*storage.Node) []*storage.Node {
	sorted := append([]*storage.Node(nil), nodes...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	return sorted
}
