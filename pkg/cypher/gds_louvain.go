package cypher

import (
	"context"
	"math"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/louvain"
)

// callGdsLouvainStream implements gds.louvain.stream(graphName, config) as
// GDS 2.13 does (#1198): Louvain over the projection's nodes and relationships
// as projected, with GDS's maxLevels (10), maxIterations (10) and tolerance
// (0.0001), seedProperty for the initial communities, minCommunitySize, and
// includeIntermediateCommunities for each level's community. Rows are in the
// projection's node order. As in GDS, a community is named by the node it grew
// from (louvainCommunityNames); consecutiveIds numbers them 0, 1, … by first
// node.
func (e *StorageExecutor) callGdsLouvainStream(ctx context.Context, args []interface{}) (*ExecuteResult, error) {
	graphName, options, err := gdsAlgorithmArguments("gds.louvain.stream", args)
	if err != nil {
		return nil, err
	}
	projection, err := lookupGraphProjection(ctx, e.databaseName(), graphName)
	if err != nil {
		return nil, err
	}
	config, err := readLouvainConfig(projection, options)
	if err != nil {
		return nil, err
	}
	graph, err := selectGDSSubgraph(ctx, projection, config.selection)
	if err != nil {
		return nil, err
	}
	solver, err := louvainSolver(ctx, graph)
	if err != nil {
		return nil, err
	}
	run := config.run
	name := func(node int) int64 { return int64(node) }
	if config.seedProperty != "" {
		if name, run.Seed, err = louvainCommunityNames(ctx, projection, graph.nodes, config.seedProperty); err != nil {
			return nil, err
		}
	}
	result, err := louvain.Run(ctx, solver, run)
	if err != nil {
		return nil, err
	}

	last := len(result.Levels) - 1
	final := louvain.Final(result)
	communityID := func(level, community int) int64 {
		if config.consecutive {
			return int64(community)
		}
		return name(result.Representatives[level][community])
	}
	sizes := make([]int64, len(result.Representatives[last]))
	for _, community := range final {
		sizes[community]++
	}
	work, memory := algorithmWorkFor(ctx), memoryAccount{scope: memoryScopeFromContext(ctx)}
	defer memory.close()
	rows := make([][]interface{}, 0, len(graph.nodes))
	visible := make([]int, 0, len(graph.nodes)) // each row's community
	for i, id := range graph.nodes {
		if err := work.charge(); err != nil {
			return nil, err
		}
		if sizes[final[i]] < config.minSize {
			continue
		}
		var levels interface{}
		if config.intermediate {
			list := make([]interface{}, len(result.Levels))
			for level, membership := range result.Levels {
				list[level] = communityID(level, membership[i])
			}
			levels = list
		}
		row := []interface{}{projection.nodeIDValue(id), communityID(last, final[i]), levels}
		if err := memory.grow(estimateResultRowBytes(row, nil)); err != nil {
			return nil, err
		}
		rows, visible = append(rows, row), append(visible, final[i])
	}
	if config.consecutive && config.minSize > 1 {
		// Only the communities that have rows are numbered.
		louvain.Renumber(visible)
		for i, community := range visible {
			rows[i][1] = int64(community)
		}
	}
	return &ExecuteResult{Columns: columnNames(gdsLouvainStreamColumns), Rows: rows}, nil
}

// louvainConfig is gds.louvain's configuration.
type louvainConfig struct {
	selection    gdsSelection
	run          louvain.Options
	seedProperty string // "": every node starts alone
	intermediate bool
	consecutive  bool
	minSize      int64
}

func readLouvainConfig(projection *GraphProjection, options map[string]interface{}) (louvainConfig, error) {
	var config louvainConfig
	c, err := newGDSAlgorithmConfig(options, "maxLevels", "maxIterations", "tolerance", "includeIntermediateCommunities", "consecutiveIds", "seedProperty", "minCommunitySize")
	if err != nil {
		return config, err
	}
	maxLevels, err := c.integer("maxLevels", "Integer", 1, 1<<31-1, 10, false)
	if err != nil {
		return config, err
	}
	maxIterations, err := c.integer("maxIterations", "Integer", 1, 1<<31-1, 10, false)
	if err != nil {
		return config, err
	}
	config.run.MaxLevels, config.run.MaxIterations = int(maxLevels), int(maxIterations)
	if config.run.Tolerance, err = c.number("tolerance", "Double", 0.0001); err != nil {
		return config, err
	}
	if tolerance := config.run.Tolerance; tolerance < 0 || math.IsNaN(tolerance) || math.IsInf(tolerance, 1) {
		// GDS prints Double.MAX_VALUE with all its digits.
		digits := strconv.FormatFloat(math.MaxFloat64, 'e', -1, 64)
		digits = strings.Replace(digits[:strings.IndexByte(digits, 'e')], ".", "", 1)
		return config, localizedError(localization.CypherGraphProceduresConfigValueOutOfRange("tolerance", gdsDoubleText(tolerance), "[0.00, "+digits+strings.Repeat("0", 309-len(digits))+".00]"), nil)
	}
	if config.intermediate, _, err = c.boolean("includeIntermediateCommunities"); err != nil {
		return config, err
	}
	if config.consecutive, _, err = c.boolean("consecutiveIds"); err != nil {
		return config, err
	}
	if config.seedProperty, _, err = c.text("seedProperty"); err != nil {
		return config, err
	}
	if config.consecutive && config.intermediate {
		return config, localizedError(localization.CypherGraphProceduresLouvainIntermediateConsecutive(), nil)
	}
	if config.consecutive && config.seedProperty != "" {
		return config, localizedError(localization.CypherGraphProceduresLouvainSeedingConsecutive(), nil)
	}
	if config.minSize, err = c.integer("minCommunitySize", "Integer", 1, math.MaxInt64, 1, false); err != nil {
		return config, err
	}
	if config.selection, _, err = c.selection(); err != nil {
		return config, err
	}
	if property := config.seedProperty; property != "" {
		selected, available := projection.nodePropertyAvailability(config.selection.nodeLabels)
		if !containsString(selected, property) {
			return config, localizedError(localization.CypherGraphProceduresSeedPropertyNotFound(property, "["+strings.Join(available, ", ")+"]"), nil)
		}
		// Reading no node's value checks the type, also for an empty graph.
		if _, err := projection.nodePropertyValue("", property, "Integer"); err != nil {
			return config, localizedError(localization.CypherGraphProceduresSeedPropertyNotLong(property), nil)
		}
	}
	return config, nil
}

// louvainSolver hands graph to the Louvain engine as GDS reads it: outgoing (an
// UNDIRECTED projection holds each relationship both ways), a missing weight as
// NaN.
func louvainSolver(ctx context.Context, graph *gdsSubgraph) (*louvain.Graph, error) {
	counts, arcs := make([]int, len(graph.outgoing)), 0
	for source, edges := range graph.outgoing {
		counts[source] = len(edges)
		arcs += len(edges)
	}
	// The engine holds two words for an arc and thirteen for a node.
	if err := memoryScopeFromContext(ctx).grow(int64(16*arcs + 104*len(counts))); err != nil {
		return nil, err
	}
	solver := louvain.NewGraph(len(counts), counts)
	work := algorithmWorkFor(ctx)
	for source, edges := range graph.outgoing {
		for _, edge := range edges {
			if err := work.charge(); err != nil {
				return nil, err
			}
			solver.Arc(source, edge.target, edge.weight)
		}
	}
	return solver, nil
}

// louvainCommunityNames reads the seeds: the name of the community that grew
// from a node, and each node's initial community, one for equal names. A
// node's name is its seed, or without one the largest seed + its numeric
// original id (a string id counts as 1 + its place in the projection). It can
// be another node's seed, as in GDS.
func louvainCommunityNames(ctx context.Context, projection *GraphProjection, nodes []string, property string) (func(int) int64, []int, error) {
	const missing = math.MinInt64 // GDS's missing Integer property
	names := make([]int64, len(nodes))
	largest := int64(0)
	work := algorithmWorkFor(ctx)
	for i, id := range nodes {
		if err := work.charge(); err != nil {
			return nil, nil, err
		}
		value, err := projection.nodePropertyValue(id, property, "Integer")
		if err != nil {
			return nil, nil, err
		}
		names[i] = value.(int64)
		if names[i] < 0 && names[i] != missing {
			return nil, nil, localizedError(localization.CypherGraphProceduresSeedNegative(), nil)
		}
		largest = max(largest, names[i])
	}
	initial := make([]int, len(nodes))
	first := make(map[int64]int)
	for i, id := range nodes {
		if names[i] == missing {
			original, err := strconv.ParseInt(id, 10, 64)
			if err != nil {
				original = 1 + int64(projection.nodeIndex[id])
			}
			names[i] = largest + original
		}
		if _, seen := first[names[i]]; !seen {
			first[names[i]] = i
		}
		initial[i] = first[names[i]]
	}
	return func(node int) int64 { return names[node] }, initial, nil
}
