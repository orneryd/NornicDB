package cypher

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// gds.nodeSimilarity.rows.stream scores node similarity for one source over
// incidence rows that the statement supplies, {source, thing, weight?}, instead
// of a catalog projection. The rows come from the statement's own reads, so the
// scores follow the graph as the statement sees it (its snapshot, its own
// writes, and a restricted login's view) with nothing to project, maintain or
// drop. Nothing is read from storage: node1, node2 and shared.nodeId are the
// ids that the rows carry, and a tieBreakProperty is read from the node values
// that they carry. A NornicDB extension; GDS has no row-input similarity.

// similarityRowsConfig is gds.nodeSimilarity.rows.stream's configuration.
type similarityRowsConfig struct {
	similarityRanking
	sources    []similaritySource // one node, or the nodes of a list, scored as one
	group      bool               // sourceNode was a list: node1 is its ids
	maxHolders int                // things held by more sources are ignored; 0: no limit
	tieBreak   string             // property that orders equal scores and weights before the id; "": the id
}

// similaritySource is a sourceNode. An id string may also name a remote node by
// its elementId; a node keeps its own identity.
type similaritySource struct {
	id   string
	text string // an id string as given, "" for a node
}

// callGdsNodeSimilarityRowsStream implements
// gds.nodeSimilarity.rows.stream(rows, configuration) in database.
func callGdsNodeSimilarityRowsStream(ctx context.Context, database string, args []interface{}) (*ExecuteResult, error) {
	const procedure = "gds.nodeSimilarity.rows.stream"
	value := procedureArgument(args, 0)
	if value == nil {
		return nil, procedureArgumentNullError(procedure, "rows")
	}
	items, isList := cypherListValue(value)
	if !isList {
		return nil, procedureArgumentTypeError(procedure, "rows", "LIST<MAP>", value)
	}
	options, err := optionalProcedureMap(procedure, args, 1, "configuration")
	if err != nil {
		return nil, err
	}
	config, err := readSimilarityRowsConfig(database, options)
	if err != nil {
		return nil, err
	}
	incidence, err := readSimilarityIncidence(ctx, database, items)
	if err != nil {
		return nil, err
	}
	rows, err := similarityRowsScores(ctx, incidence, config)
	if err != nil {
		return nil, err
	}
	return &ExecuteResult{Columns: columnNames(gdsNodeSimilarityRowsStreamColumns), Rows: rows}, nil
}

func readSimilarityRowsConfig(database string, options map[string]interface{}) (similarityRowsConfig, error) {
	config := similarityRowsConfig{similarityRanking: similarityRanking{metric: "JACCARD"}}
	c, err := newGDSConfig(options, "sourceNode", "similarityMetric", "similarityCutoff", "topK", "maxHolders", "tieBreakProperty")
	if err != nil {
		return config, err
	}
	var items []interface{}
	if value := c.value("sourceNode"); value != nil {
		if items, config.group = cypherListValue(value); !config.group {
			items = []interface{}{value}
		}
	}
	if len(items) == 0 {
		return config, localizedError(localization.CypherGraphProceduresSourceNodeRequired(), nil)
	}
	for _, item := range items {
		id, ok := similarityNodeID(database, item)
		if !ok {
			return config, c.typeError("sourceNode", "Node")
		}
		text, _ := item.(string)
		config.sources = append(config.sources, similaritySource{id, text})
	}
	if err := config.readMetric(c, localization.CypherGraphProceduresInvalidRowSimilarityMetric, "JACCARD", "OVERLAP", "COSINE", "RESOURCE_ALLOCATION"); err != nil {
		return config, err
	}
	highest := 1.0
	if config.metric == "RESOURCE_ALLOCATION" {
		highest = math.Inf(1) // a sum of weights
	}
	if err := config.readCutoff(c, highest); err != nil {
		return config, err
	}
	topK, err := c.integer("topK", "Integer", 1, 1<<31-1, 10, false)
	if err != nil {
		return config, err
	}
	maxHolders, err := c.integer("maxHolders", "Integer", 0, 1<<31-1, 0, false)
	if err != nil {
		return config, err
	}
	config.topK, config.maxHolders = int(topK), int(maxHolders)
	config.tieBreak, _, err = c.text("tieBreakProperty")
	return config, err
}

// similarityIncidence is the rows' bipartite graph: each source's things.
type similarityIncidence struct {
	sources []string                                // sorted ids
	things  map[string]map[string]*similarityWeight // source → thing → weight given
	nodes   map[string]interface{}                  // id → the first node value a row gave for it
}

// similarityWeight is what repeated rows gave one (source, thing): the largest
// explicit weight, and whether a row left the weight to its default.
type similarityWeight struct {
	explicit    float64
	hasExplicit bool
	hasDefault  bool
}

// resolve is the pair's weight given the thing's default weight: the largest
// weight its rows gave.
func (w *similarityWeight) resolve(fallback float64) float64 {
	switch {
	case !w.hasExplicit:
		return fallback
	case w.hasDefault:
		return math.Max(w.explicit, fallback)
	}
	return w.explicit
}

// similarityIncidenceBytes is the estimated size of one (source, thing): its
// map entry and weight, and its place in the two vectors of the graph.
const similarityIncidenceBytes = stringHeaderBytes + mapEntryBytes + 24 + gdsEdgeBytes + 8

// readSimilarityIncidence reads the rows: maps with source (a node or id,
// required), thing (a node or id; null for a source with no thing) and weight
// (a number of at least 0; no weight key for the metric's default). A weight
// that is null, NaN or infinite (1.0 / 0 for a thing nobody holds) drops its
// row's thing; its source stays a source. Repeated (source, thing) rows are
// one, with the largest weight given.
func readSimilarityIncidence(ctx context.Context, database string, items []interface{}) (*similarityIncidence, error) {
	incidence := &similarityIncidence{things: make(map[string]map[string]*similarityWeight), nodes: make(map[string]interface{})}
	work, memory := algorithmWorkFor(ctx), memoryAccount{scope: memoryScopeFromContext(ctx)}
	defer memory.close()
	for index, item := range items {
		if err := work.charge(); err != nil {
			return nil, err
		}
		position := strconv.Itoa(index)
		row, isMap := item.(map[string]interface{})
		if !isMap || cypherValueKindOf(item) != valueKindMap {
			return nil, localizedError(localization.CypherGraphProceduresSimilarityRowNotMap(position, gdsJavaType(item)), nil)
		}
		for key := range row {
			if key != "source" && key != "thing" && key != "weight" {
				return nil, localizedError(localization.CypherGraphProceduresSimilarityRowKey(position, key), nil)
			}
		}
		node := func(key string) (string, error) {
			id, ok := similarityNodeID(database, row[key])
			if !ok {
				return "", localizedError(localization.CypherGraphProceduresSimilarityRowNode(position, key, gdsJavaType(row[key])), nil)
			}
			if _, isID := row[key].(string); !isID && !isIntegerProcedureValue(row[key]) {
				if _, seen := incidence.nodes[id]; !seen {
					if err := memory.grow(stringHeaderBytes + valueSlotBytes + mapEntryBytes); err != nil {
						return "", err
					}
					incidence.nodes[id] = row[key]
				}
			}
			return id, nil
		}
		source, err := node("source")
		if err != nil {
			return nil, err
		}
		things, seen := incidence.things[source]
		if !seen {
			if err := memory.grow(2*stringHeaderBytes + 2*mapEntryBytes); err != nil {
				return nil, err
			}
			things = make(map[string]*similarityWeight)
			incidence.things[source] = things
			incidence.sources = append(incidence.sources, source)
		}
		value, hasWeight := row["weight"]
		if row["thing"] == nil && value == nil {
			continue // a source with no thing, as OPTIONAL MATCH gives it
		}
		thing, err := node("thing")
		if err != nil {
			return nil, err
		}
		number, isNumber := valueconvert.NumericFloat64(value)
		switch {
		case !hasWeight:
		case value == nil || isNumber && (math.IsNaN(number) || math.IsInf(number, 0)):
			continue
		case !isNumber || number < 0:
			text := gdsJavaType(value)
			if isNumber {
				text = gdsDoubleText(number)
			}
			return nil, localizedError(localization.CypherGraphProceduresSimilarityRowWeight(position, text), nil)
		}
		weight := things[thing]
		if weight == nil {
			if err := memory.grow(similarityIncidenceBytes); err != nil {
				return nil, err
			}
			weight = &similarityWeight{}
			things[thing] = weight
		}
		if !hasWeight {
			weight.hasDefault = true
		} else if !weight.hasExplicit || number > weight.explicit {
			weight.explicit, weight.hasExplicit = number, true
		}
	}
	return incidence, sortAlgorithmWork(&work, incidence.sources, strings.Compare)
}

// position is id's place in sources, -1 when no row has it as its source.
func (incidence *similarityIncidence) position(id string) int {
	index := sort.SearchStrings(incidence.sources, id)
	if index == len(incidence.sources) || incidence.sources[index] != id {
		return -1
	}
	return index
}

// compare orders two ids that score or weigh the same: by the property tieBreak
// of the nodes that rows gave for them (null for an id given only as an id),
// then as shown.
func (incidence *similarityIncidence) compare(tieBreak, a, b string) int {
	if tieBreak != "" {
		key := func(id string) (key interface{}) {
			if node, given := incidence.nodes[id]; given {
				key, _ = rowPropertyValue(node, tieBreak)
			}
			return key
		}
		if order := compareValuesForSort(key(a), key(b)); order != 0 {
			return order
		}
	}
	return compareSimilarityShown(a, b)
}

// graph is the similarity graph of the sources over the things that at most
// maxHolders of them hold, and those things. A thing's default weight is
// 1/holders for RESOURCE_ALLOCATION and 1 for the GDS metrics.
func (incidence *similarityIncidence) graph(ctx context.Context, config similarityRowsConfig) (*similarityGraph, []string, error) {
	work, memory := algorithmWorkFor(ctx), memoryAccount{scope: memoryScopeFromContext(ctx)}
	defer memory.close()
	holders := make(map[string]int)
	for _, things := range incidence.things {
		for thing := range things {
			if err := work.charge(); err != nil {
				return nil, nil, err
			}
			holders[thing]++
		}
	}
	// A thing is in holders, in kept and in index.
	if err := memory.grow(int64(len(holders)) * (3*stringHeaderBytes + 2*mapEntryBytes + 16)); err != nil {
		return nil, nil, err
	}
	kept := make([]string, 0, len(holders))
	for thing, count := range holders {
		if config.maxHolders == 0 || count <= config.maxHolders {
			kept = append(kept, thing)
		}
	}
	if err := sortAlgorithmWork(&work, kept, strings.Compare); err != nil {
		return nil, nil, err
	}
	index := gdsPositions(kept)
	graph, err := newSimilarityGraph(ctx, len(incidence.sources), len(kept))
	if err != nil {
		return nil, nil, err
	}
	for source, id := range incidence.sources {
		vector := make([]gdsEdge, 0, len(incidence.things[id]))
		for thing, given := range incidence.things[id] {
			if err := work.charge(); err != nil {
				return nil, nil, err
			}
			target, ok := index[thing]
			if !ok {
				continue
			}
			fallback := 1.0
			if config.metric == "RESOURCE_ALLOCATION" {
				fallback = 1 / float64(holders[thing])
			}
			vector = append(vector, gdsEdge{target: target, weight: given.resolve(fallback)})
		}
		if err := graph.setNeighbors(source, vector); err != nil {
			return nil, nil, err
		}
	}
	return graph, kept, nil
}

// union is the neighbour vector of several nodes as one: a thing that two of
// them have is in it once, with the larger weight.
func (g *similarityGraph) union(members []int) ([]gdsEdge, error) {
	if len(members) == 1 {
		return g.neighbors[members[0]], nil
	}
	total := 0
	for _, member := range members {
		total += len(g.neighbors[member])
	}
	if err := g.memory.grow(int64(total) * gdsEdgeBytes); err != nil {
		return nil, err
	}
	all := make([]gdsEdge, 0, total)
	for _, member := range members {
		all = append(all, g.neighbors[member]...)
	}
	if err := sortAlgorithmWork(&g.work, all, func(a, b gdsEdge) int {
		return cmp.Or(cmp.Compare(a.target, b.target), cmp.Compare(b.weight, a.weight))
	}); err != nil {
		return nil, err
	}
	return slices.CompactFunc(all, func(a, b gdsEdge) bool { return a.target == b.target }), nil
}

// similarityRowsScores is the source's topK most similar other sources, most
// similar first; no rows when no source node is in the rows.
func similarityRowsScores(ctx context.Context, incidence *similarityIncidence, config similarityRowsConfig) ([][]interface{}, error) {
	own := make(map[int]bool, len(config.sources))
	var members []int
	for i, source := range config.sources {
		index := incidence.position(source.id)
		if index < 0 && source.text != "" {
			if index = incidence.position(similarityRemoteKey + source.text); index >= 0 {
				config.sources[i].id = similarityRemoteKey + source.text
			}
		}
		if index >= 0 && !own[index] {
			own[index] = true
			members = append(members, index)
		}
	}
	rows := [][]interface{}{}
	if len(members) == 0 {
		return rows, nil
	}
	graph, things, err := incidence.graph(ctx, config)
	if err != nil {
		return nil, err
	}
	defer graph.memory.close()
	vector, err := graph.union(members)
	if err != nil {
		return nil, err
	}
	if err := graph.score(vector, config.similarityRanking, func(target int) bool { return !own[target] }); err != nil {
		return nil, err
	}
	if err := sortAlgorithmWork(&graph.work, graph.scored, func(a, b similarityScore) int {
		if order := cmp.Compare(b.similarity, a.similarity); order != 0 {
			return order
		}
		return incidence.compare(config.tieBreak, incidence.sources[a.target], incidence.sources[b.target])
	}); err != nil {
		return nil, err
	}
	var node1 interface{} = similarityDisplayID(config.sources[0].id)
	if config.group {
		ids := make([]string, len(config.sources))
		for i, source := range config.sources {
			ids[i] = source.id
		}
		slices.SortFunc(ids, compareSimilarityShown)
		list := make([]interface{}, len(ids))
		for i, id := range ids {
			list[i] = similarityDisplayID(id)
		}
		node1 = list
	}
	order := func(a, b int) int { return incidence.compare(config.tieBreak, things[a], things[b]) }
	shown := func(thing int) interface{} { return similarityDisplayID(things[thing]) }
	for _, score := range graph.scored[:min(len(graph.scored), config.topK)] {
		shared, err := graph.explain(vector, score.target, config.metric, order, shown)
		if err != nil {
			return nil, err
		}
		row := []interface{}{node1, similarityDisplayID(incidence.sources[score.target]), score.similarity, shared}
		// explain counted what shared holds.
		if err := graph.memory.grow(estimateResultRowBytes(row[:3], nil) + valueSlotBytes); err != nil {
			return nil, err
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// similarityRemoteKey prefixes a remote node's elementId in the reader's keys,
// so that it never equals a local id or an id as given. Output shows the
// elementId.
const similarityRemoteKey = "\x00remote\x00"

// similarityNodeID is the identity of a node that a row or the configuration
// gives: a stored node's id in database, an id or elementId as text, or, for a
// node of a remote constituent (a composite database's USE), its elementId,
// which names the constituent's database, in a key space of its own. Nothing
// here reads storage; a relationship is no node.
func similarityNodeID(database string, value interface{}) (string, bool) {
	if remote, isRemote := value.(storage.RemoteEntityValue); isRemote {
		id, ok := remote["elementId"].(string)
		return similarityRemoteKey + id, ok && id != "" && cypherValueKindOf(remote) == valueKindNode
	}
	identity, ok := graphEntityReference(value)
	if text, isText := value.(string); isText {
		identity, _, ok = graphElementIdentity(text, "4")
	}
	return identity.InDatabase(database), ok
}

// similarityDisplayID is a key as the output shows it.
func similarityDisplayID(key string) string {
	return strings.TrimPrefix(key, similarityRemoteKey)
}

// compareSimilarityShown orders two keys by the ids that the output shows, then
// by key: a local and a remote node can show the same id.
func compareSimilarityShown(a, b string) int {
	if order := strings.Compare(similarityDisplayID(a), similarityDisplayID(b)); order != 0 {
		return order
	}
	return strings.Compare(a, b)
}
