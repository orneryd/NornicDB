package cypher

import (
	"cmp"
	"context"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// nodeSimilarityConfig is gds.nodeSimilarity's configuration (#1195).
type nodeSimilarityConfig struct {
	similarityRanking          // topK is per node
	selection                  gdsSelection
	minDegree, maxDegree       int
	topN                       int  // overall; 0: none
	bottomK, bottomN           bool // the least similar per node, or overall
	componentProperty          string
	connectedOnly              bool // useComponents: true
	sourceFilter, targetFilter *gdsNodeFilter
}

// gdsNodeFilter is a filtered algorithm's node filter: a label, or nodes. nil
// admits every node.
type gdsNodeFilter struct {
	label string
	nodes map[string]bool
}

func (f *gdsNodeFilter) admits(proj *GraphProjection, id string) bool {
	if f == nil {
		return true
	}
	if f.label != "" {
		return proj.nodeHasLabel(id, f.label)
	}
	return f.nodes[id]
}

// order compares two similarities: the larger one first, or with bottom the
// smaller one. Equal ones have no order of their own (boundedQueue).
func (nodeSimilarityConfig) order(bottom bool, a, b float64) int {
	if bottom {
		return cmp.Compare(a, b)
	}
	return cmp.Compare(b, a)
}

// callGdsNodeSimilarityStream implements gds.nodeSimilarity.stream and, with
// filtered, gds.nodeSimilarity.filtered.stream, as GDS 2.13 does (#1195): the
// pairs of nodes that share a neighbour in the projection, by JACCARD
// (weighted: Σmin / Σmax), OVERLAP or COSINE similarity, the topK (or bottomK)
// per node and the topN (or bottomN) overall. Rows are in node order, then most
// similar first; of equal scores, GDS's queue decides which are kept and their
// order (boundedQueue). With useComponents GDS's own order of equal scores
// depends on its threads; here it is the same as without. The shared column, a NornicDB extension, lists the neighbours
// that a pair shares with their weight in the score.
func (e *StorageExecutor) callGdsNodeSimilarityStream(ctx context.Context, args []interface{}, filtered bool) (*ExecuteResult, error) {
	procedure := "gds.nodeSimilarity.stream"
	if filtered {
		procedure = "gds.nodeSimilarity.filtered.stream"
	}
	graphName, options, err := gdsAlgorithmArguments(procedure, args)
	if err != nil {
		return nil, err
	}
	projection, err := lookupGraphProjection(ctx, e.databaseName(), graphName)
	if err != nil {
		return nil, err
	}
	config, err := readNodeSimilarityConfig(ctx, projection, options, filtered, func(id string) bool { return e.storedNodeReadable(ctx, id) })
	if err != nil {
		return nil, err
	}
	rows, err := nodeSimilarityRows(ctx, projection, config)
	if err != nil {
		return nil, err
	}
	return &ExecuteResult{Columns: columnNames(gdsNodeSimilarityStreamColumns), Rows: rows}, nil
}

// readNodeSimilarityConfig reads the configuration; exists tells whether the
// caller can read a stored node of that id.
func readNodeSimilarityConfig(ctx context.Context, proj *GraphProjection, options map[string]interface{}, filtered bool, exists func(id string) bool) (nodeSimilarityConfig, error) {
	config := nodeSimilarityConfig{similarityRanking: similarityRanking{metric: "JACCARD"}}
	keys := []string{"similarityCutoff", "degreeCutoff", "upperDegreeCutoff", "topK", "bottomK", "topN", "bottomN", "similarityMetric", "useComponents"}
	if filtered {
		keys = append(keys, "sourceNodeFilter", "targetNodeFilter")
	}
	c, err := newGDSAlgorithmConfig(options, keys...)
	if err != nil {
		return config, err
	}
	if err := config.readCutoff(c, 1); err != nil {
		return config, err
	}
	minDegree, err := c.integer("degreeCutoff", "Integer", 1, 1<<31-1, 1, false)
	if err != nil {
		return config, err
	}
	maxDegree, err := c.integer("upperDegreeCutoff", "Integer", 1, 1<<31-1, 1<<31-1, false)
	if err != nil {
		return config, err
	}
	if maxDegree < minDegree {
		return config, localizedError(localization.CypherGraphProceduresUpperDegreeBelowDegree(), nil)
	}
	config.minDegree, config.maxDegree = int(minDegree), int(maxDegree)
	if config.topK, config.bottomK, err = c.topOrBottom("K", 1, 10); err != nil {
		return config, err
	}
	if config.topN, config.bottomN, err = c.topOrBottom("N", 0, 0); err != nil {
		return config, err
	}
	if err := config.readMetric(c, localization.CypherGraphProceduresInvalidSimilarityMetric, "JACCARD", "OVERLAP", "COSINE"); err != nil {
		return config, err
	}
	if config.selection, _, err = c.selection(); err != nil {
		return config, err
	}
	switch value := c.value("useComponents").(type) {
	case nil:
	case bool:
		config.connectedOnly = value
	case string:
		if strings.TrimSpace(value) == "" {
			return config, localizedError(localization.CypherGraphProceduresInvalidComponentProperty(), nil)
		}
		selected, available := proj.nodePropertyAvailability(config.selection.nodeLabels)
		if !containsString(selected, value) {
			return config, localizedError(localization.CypherGraphProceduresComponentPropertyNotFound(value, "["+strings.Join(available, ", ")+"]"), nil)
		}
		config.componentProperty = value
	default:
		return config, localizedError(localization.CypherGraphProceduresInvalidComponentSpec(gdsArgumentClass(value), gdsArgumentText(ctx, value)), nil)
	}
	if config.sourceFilter, err = readGDSNodeFilter(proj, c.value("sourceNodeFilter"), config.selection.nodeLabels, exists); err != nil {
		return config, err
	}
	config.targetFilter, err = readGDSNodeFilter(proj, c.value("targetNodeFilter"), config.selection.nodeLabels, exists)
	return config, err
}

// readMetric reads similarityMetric, one of metrics in any case; refusal words
// the error for another.
func (r *similarityRanking) readMetric(c *gdsConfig, refusal func(metric string) localization.Message, metrics ...string) error {
	metric, given, err := c.text("similarityMetric")
	if err != nil || !given {
		return err
	}
	if r.metric = strings.ToUpper(metric); !containsString(metrics, r.metric) {
		return localizedError(refusal(metric), nil)
	}
	return nil
}

// readCutoff reads similarityCutoff, at most highest. The default keeps only
// pairs that share a neighbour; an explicit 0 also those that share nothing.
func (r *similarityRanking) readCutoff(c *gdsConfig, highest float64) error {
	var err error
	if r.cutoff, err = c.number("similarityCutoff", "Double", 1e-42); err != nil {
		return err
	}
	if r.cutoff < 0 || r.cutoff > highest || math.IsNaN(r.cutoff) {
		limit := "1.00"
		if math.IsInf(highest, 1) {
			limit = "Infinity"
		}
		return localizedError(localization.CypherGraphProceduresConfigValueOutOfRange("similarityCutoff", gdsDoubleText(r.cutoff), "[0.00, "+limit+"]"), nil)
	}
	r.includeZero = r.cutoff == 0
	return nil
}

// topOrBottom reads topK and bottomK, or topN and bottomN. They clash only
// when both differ from their default, as in GDS; the bottom one applies when
// it does.
func (c *gdsConfig) topOrBottom(suffix string, least, fallback int64) (limit int, bottom bool, err error) {
	top, err := c.integer("top"+suffix, "Integer", least, 1<<31-1, fallback, false)
	if err != nil {
		return 0, false, err
	}
	low, err := c.integer("bottom"+suffix, "Integer", least, 1<<31-1, fallback, false)
	if err != nil {
		return 0, false, err
	}
	if low == fallback {
		return int(top), false, nil
	}
	if top != fallback {
		return 0, false, localizedError(localization.CypherGraphProceduresInvalidParameterCombination("top"+suffix, "bottom"+suffix), nil)
	}
	return int(low), true, nil
}

// readGDSNodeFilter reads a node filter: a label, a node, an id, or a list of
// nodes and ids; null or an empty list admits every node, as in GDS. A STRING
// first names a projected label and else a node: NornicDB's stored ids are
// strings. An id that no projected node has admits none.
func readGDSNodeFilter(proj *GraphProjection, value interface{}, selectedLabels []string, exists func(id string) bool) (*gdsNodeFilter, error) {
	items, isList := cypherListValue(value)
	if value == nil || isList && len(items) == 0 {
		return nil, nil
	}
	if !isList {
		items = []interface{}{value}
	}
	label, isText := value.(string)
	if isText && containsString(proj.Labels, label) {
		if len(selectedLabels) > 0 && !containsString(selectedLabels, label) {
			return nil, localizedError(localization.CypherGraphProceduresLabelNotInGraph(label), nil)
		}
		return &gdsNodeFilter{label: label}, nil
	}
	filter := &gdsNodeFilter{nodes: make(map[string]bool, len(items))}
	var invalid []string
	for _, item := range items {
		if id, ok := gdsNodeFilterID(proj, item, exists); ok {
			filter.nodes[id] = true
			continue
		}
		invalid = append(invalid, gdsArgumentClass(item))
	}
	switch {
	case invalid == nil:
		return filter, nil
	case isList:
		return nil, localizedError(localization.CypherGraphProceduresInvalidListTypes("["+strings.Join(invalid, ", ")+"]"), nil)
	case isText:
		return nil, localizedError(localization.CypherGraphProceduresLabelNotInGraph(label), nil)
	}
	return nil, localizedError(localization.CypherGraphProceduresInvalidScalarType(invalid[0]), nil)
}

// gdsNodeFilterID is the projection's id of a node filter entry: a node, an
// INTEGER, or a STRING that is a number, a projected node's id or an existing
// node's.
func gdsNodeFilterID(proj *GraphProjection, item interface{}, exists func(id string) bool) (string, bool) {
	id, ok := proj.nodeReference(item)
	text, isText := item.(string)
	if !ok || !isText {
		return id, ok
	}
	if _, projected := proj.nodeIndex[id]; projected {
		return id, true
	}
	if _, err := strconv.ParseInt(text, 10, 64); err == nil {
		return id, true
	}
	return id, exists(id)
}

// nodeSimilarityNeighbors reads each node's neighbours as GDS does: type by
// type, without itself, and dropping a target only when it repeats the one
// before, also across two types. A target that comes again later stays.
func nodeSimilarityNeighbors(ctx context.Context, graph *gdsSubgraph) (*similarityGraph, error) {
	similar, err := newSimilarityGraph(ctx, len(graph.nodes), len(graph.nodes))
	if err != nil {
		return nil, err
	}
	for source, outgoing := range graph.outgoing {
		last := -1
		neighbors := make([]gdsEdge, 0, len(outgoing))
		for _, edge := range outgoing {
			if err := similar.work.charge(); err != nil {
				return nil, err
			}
			if edge.target != source && edge.target != last {
				neighbors = append(neighbors, edge)
			}
			last = edge.target
		}
		if err := similar.setNeighbors(source, neighbors); err != nil {
			return nil, err
		}
	}
	return similar, nil
}

func nodeSimilarityRows(ctx context.Context, proj *GraphProjection, config nodeSimilarityConfig) ([][]interface{}, error) {
	graph, err := selectGDSSubgraph(ctx, proj, config.selection)
	if err != nil {
		return nil, err
	}
	component, err := nodeSimilarityComponents(ctx, proj, graph, config)
	if err != nil {
		return nil, err
	}
	similar, err := nodeSimilarityNeighbors(ctx, graph)
	if err != nil {
		return nil, err
	}
	defer similar.memory.close()
	eligible := func(node int, filter *gdsNodeFilter) bool {
		degree := len(similar.neighbors[node])
		return degree >= config.minDegree && degree <= config.maxDegree && filter.admits(proj, graph.nodes[node])
	}
	type pair struct {
		source int
		similarityScore
	}
	const pairBytes = 24
	nearest := boundedQueue[similarityScore]{limit: config.topK, itemBytes: similarityScoreBytes, order: func(a, b similarityScore) int {
		return config.order(config.bottomK, a.similarity, b.similarity)
	}}
	overall := boundedQueue[pair]{limit: config.topN, itemBytes: pairBytes, order: func(a, b pair) int {
		return config.order(config.bottomN, a.similarity, b.similarity)
	}}
	var pairs []pair
	for source, vector := range similar.neighbors {
		if err := similar.work.charge(); err != nil {
			return nil, err
		}
		if !eligible(source, config.sourceFilter) {
			continue
		}
		if err := similar.score(vector, config.similarityRanking, func(target int) bool {
			return target != source && eligible(target, config.targetFilter) && (component == nil || component[source] == component[target])
		}); err != nil {
			return nil, err
		}
		// GDS offers a node's candidates in node order, which decides ties.
		if err := sortAlgorithmWork(&similar.work, similar.scored, func(a, b similarityScore) int { return cmp.Compare(a.target, b.target) }); err != nil {
			return nil, err
		}
		nearest.clear()
		for _, candidate := range similar.scored {
			if err := nearest.offer(&similar.work, &similar.memory, candidate); err != nil {
				return nil, err
			}
		}
		for score := range nearest.all {
			if config.topN > 0 {
				if err := overall.offer(&similar.work, &similar.memory, pair{source, score}); err != nil {
					return nil, err
				}
				continue
			}
			if err := similar.memory.grow(pairBytes); err != nil {
				return nil, err
			}
			pairs = append(pairs, pair{source, score})
		}
	}
	if config.topN > 0 {
		pairs = slices.Collect(overall.all)
	}
	id := func(node int) interface{} { return proj.nodeIDValue(graph.nodes[node]) }
	rows := make([][]interface{}, len(pairs))
	for i, pair := range pairs {
		shared, err := similar.explain(similar.neighbors[pair.source], pair.target, config.metric, cmp.Compare[int], id)
		if err != nil {
			return nil, err
		}
		rows[i] = []interface{}{id(pair.source), id(pair.target), pair.similarity, shared}
		// explain counted what shared holds.
		if err := similar.memory.grow(estimateResultRowBytes(rows[i][:3], nil) + valueSlotBytes); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

// nodeSimilarityComponents is each node's component for useComponents, which
// compares nodes of one component only: the value of the projected property
// (nodes without one share GDS's missing value), or the connected component,
// relationships read both ways. nil without useComponents.
func nodeSimilarityComponents(ctx context.Context, proj *GraphProjection, graph *gdsSubgraph, config nodeSimilarityConfig) ([]int64, error) {
	if config.componentProperty == "" && !config.connectedOnly {
		return nil, nil
	}
	work, memory := algorithmWorkFor(ctx), memoryAccount{scope: memoryScopeFromContext(ctx)}
	defer memory.close()
	if err := memory.grow(int64(len(graph.nodes)) * 16); err != nil {
		return nil, err
	}
	component := make([]int64, len(graph.nodes))
	if config.componentProperty != "" {
		for i, id := range graph.nodes {
			if err := work.charge(); err != nil {
				return nil, err
			}
			value, err := proj.nodePropertyValue(id, config.componentProperty, "Integer")
			if err != nil {
				return nil, err
			}
			component[i] = value.(int64)
		}
		return component, nil
	}
	parent := make([]int, len(graph.nodes))
	for i := range parent {
		parent[i] = i
	}
	find := func(i int) int {
		for parent[i] != i {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}
		return i
	}
	for source, edges := range graph.outgoing {
		for _, edge := range edges {
			if err := work.charge(); err != nil {
				return nil, err
			}
			parent[find(source)] = find(edge.target)
		}
	}
	for i := range component {
		component[i] = int64(find(i))
	}
	return component, nil
}
