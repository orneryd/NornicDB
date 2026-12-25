package cypher

import (
	"cmp"
	"context"
	"math"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// gdsSelection is what a GDS algorithm's configuration takes of a projection.
type gdsSelection struct {
	nodeLabels        []string // empty: every projected label
	relationshipTypes []string // nil: every projected type; empty: none, as in GDS
	weightProperty    string
	weighted          bool // weightProperty was given, also as ''
	// typeOrder reads each node's relationships type by type, as GDS keeps one
	// graph per type, instead of in the projection's order, which FastRP keeps.
	typeOrder bool
}

// gdsAlgorithmKeys are the configuration keys that every GDS algorithm takes,
// read by gdsConfig.selection.
var gdsAlgorithmKeys = []string{"nodeLabels", "relationshipTypes", "relationshipWeightProperty", "concurrency", "jobId", "logProgress", "sudo"}

// newGDSAlgorithmConfig reads an algorithm's configuration, which takes keys
// beside gdsAlgorithmKeys.
func newGDSAlgorithmConfig(options map[string]interface{}, keys ...string) (*gdsConfig, error) {
	return newGDSConfig(options, append(keys, gdsAlgorithmKeys...)...)
}

// selection reads the settings that every algorithm takes: what it reads of its
// projection, and those that change nothing here (concurrency, jobId,
// logProgress and sudo), whose wrong values are refused. reported is all of them
// as GDS reports a configuration.
func (c *gdsConfig) selection() (selection gdsSelection, reported map[string]interface{}, err error) {
	selection.typeOrder = true
	if selection.weightProperty, selection.weighted, err = c.text("relationshipWeightProperty"); err != nil {
		return selection, nil, err
	}
	if selection.nodeLabels, err = c.names("nodeLabels"); err != nil {
		return selection, nil, err
	}
	if selection.relationshipTypes, err = c.names("relationshipTypes"); err != nil {
		return selection, nil, err
	}
	concurrency, err := c.integer("concurrency", "Integer", 1, 1<<31-1, 4, false)
	if err != nil {
		return selection, nil, err
	}
	jobID, err := c.jobID()
	if err != nil {
		return selection, nil, err
	}
	logProgress, given, err := c.boolean("logProgress")
	if err != nil {
		return selection, nil, err
	}
	sudo, _, err := c.boolean("sudo")
	if err != nil {
		return selection, nil, err
	}
	reported = map[string]interface{}{
		"nodeLabels": namesOrAll(selection.nodeLabels), "relationshipTypes": namesOrAll(selection.relationshipTypes),
		"concurrency": concurrency, "jobId": jobID, "logProgress": logProgress || !given, "sudo": sudo,
	}
	if selection.weighted {
		reported["relationshipWeightProperty"] = selection.weightProperty
	}
	return selection, reported, nil
}

// gdsAlgorithmArguments reads what every algorithm is called with: the name of a
// projected graph and a configuration.
func gdsAlgorithmArguments(procedure string, args []interface{}) (graphName string, options map[string]interface{}, err error) {
	if graphName, err = requiredProcedureString(procedure, args, 0, "graphName"); err != nil {
		return "", nil, err
	}
	options, err = optionalProcedureMap(procedure, args, 1, "configuration")
	return graphName, options, err
}

// gdsSubgraph is the part of a projection a GDS algorithm reads: the selected
// nodes and, between them, each node's relationships as projected, with their
// weights.
type gdsSubgraph struct {
	nodes    []string
	index    map[string]int
	outgoing [][]gdsEdge
}

type gdsEdge struct {
	target int
	weight float64
	rank   int // the relationship type's place in the projection's type order
}

const gdsEdgeBytes = 24

// selectGDSSubgraph selects nodes and relationships from proj, with GDS's
// errors for labels, types and weight keys the graph doesn't hold. Missing
// weights stay NaN; algorithms decide whether and when to refuse them.
func selectGDSSubgraph(ctx context.Context, proj *GraphProjection, selection gdsSelection) (*gdsSubgraph, error) {
	if missing := missingNames(selection.nodeLabels, proj.Labels); len(missing) > 0 {
		return nil, localizedError(localization.CypherGraphProceduresNodeLabelsNotInGraph(gdsNameList(missing), gdsNameList(proj.Labels)), nil)
	}
	types := selection.relationshipTypes
	if types == nil {
		types = proj.Types
	} else if missing := missingNames(types, proj.Types); len(missing) > 0 {
		return nil, localizedError(localization.CypherGraphProceduresRelationshipTypesNotInGraph(gdsNameList(missing), gdsNameList(proj.Types)), nil)
	}
	// No type at all lacks no property.
	if selection.weighted && len(types) > 0 {
		available := commonKeys(proj.RelationshipPropertyKeys, types)
		if !containsString(available, selection.weightProperty) {
			return nil, localizedError(localization.CypherGraphProceduresWeightPropertyNotFound(selection.weightProperty, gdsNameList(types), gdsNameList(available)), nil)
		}
	}
	work, memory := algorithmWorkFor(ctx), memoryAccount{scope: memoryScopeFromContext(ctx)}
	defer memory.close()
	graph := &gdsSubgraph{nodes: proj.NodeIDs, index: proj.nodeIndex}
	if len(selection.nodeLabels) > 0 {
		graph.nodes, graph.index = nil, make(map[string]int)
		for _, id := range proj.NodeIDs {
			if err := work.charge(); err != nil {
				return nil, err
			}
			if !anyString(proj.NodeLabels[id], selection.nodeLabels) {
				continue
			}
			if err := memory.grow(2*stringHeaderBytes + mapEntryBytes + 8); err != nil {
				return nil, err
			}
			graph.index[id] = len(graph.nodes)
			graph.nodes = append(graph.nodes, id)
		}
	}
	if err := memory.grow(int64(len(graph.nodes)) * sliceHeaderBytes); err != nil {
		return nil, err
	}
	graph.outgoing = make([][]gdsEdge, len(graph.nodes))
	ranks := gdsPositions(proj.relationshipTypeOrder)
	for i := range proj.Relationships {
		if err := work.charge(); err != nil {
			return nil, err
		}
		relationship := &proj.Relationships[i]
		if !containsString(types, relationship.Type) {
			continue
		}
		source, hasSource := graph.index[relationship.Source]
		target, hasTarget := graph.index[relationship.Target]
		if !hasSource || !hasTarget {
			continue
		}
		edge := gdsEdge{target: target, weight: 1, rank: ranks[relationship.Type]}
		if selection.weighted {
			weight, present := relationship.Properties[selection.weightProperty]
			if !present {
				weight = math.NaN()
			}
			edge.weight = weight
		}
		if err := memory.grow(gdsEdgeBytes); err != nil {
			return nil, err
		}
		graph.outgoing[source] = append(graph.outgoing[source], edge)
	}
	if !selection.typeOrder {
		return graph, nil
	}
	for _, edges := range graph.outgoing {
		// Parallel relationships of a type keep their order: an algorithm adds
		// weights in it.
		if err := sortAlgorithmWork(&work, edges, func(a, b gdsEdge) int {
			return cmp.Or(cmp.Compare(a.rank, b.rank), cmp.Compare(a.target, b.target))
		}); err != nil {
			return nil, err
		}
	}
	return graph, nil
}

// gdsPositions maps each of names to its place among them.
func gdsPositions(names []string) map[string]int {
	positions := make(map[string]int, len(names))
	for i, name := range names {
		positions[name] = i
	}
	return positions
}
