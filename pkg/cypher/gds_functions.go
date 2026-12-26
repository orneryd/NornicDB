package cypher

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/linkpredict"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// GDS's functions (#1161): the topological link-prediction functions
// (gds.alpha.linkprediction.*), the gds.util helpers and gds.version(), with
// GDS 2.13's names, arguments and values. NornicDB's own
// gds.linkPrediction.*.stream procedures stay as extensions.
func init() {
	// One scoring for these functions and the gds.linkPrediction.*.stream
	// procedures: linkpredict.PairScore (#1192).
	//
	// A link-prediction function reads storage only through gdsNeighbors,
	// which reports each adjacency request it makes, so its whole access is
	// observed without the opaque-callback hook.
	for name, algorithm := range map[string]string{
		"adamicadar":             "adamic_adar",
		"commonneighbors":        "common_neighbors",
		"preferentialattachment": "preferential_attachment",
		"resourceallocation":     "resource_allocation",
		"totalneighbors":         "total_neighbors",
	} {
		cypherfn.Register("gds.alpha.linkprediction."+name, gdsLinkPrediction("gds.alpha.linkprediction."+name, algorithm), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	}
	cypherfn.Register("gds.alpha.linkprediction.samecommunity", fnGDSSameCommunity, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	// gds.util.asNode/asNodes read each node through the point-read owner
	// (getQueryNode), which records the read it performs; their whole access
	// is therefore already observed.
	cypherfn.Register("gds.util.asnode", gdsNodeFunction("gds.util.asNode", false), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.asnodes", gdsNodeFunction("gds.util.asNodes", true), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.nan", constantFunction("gds.util.NaN", math.NaN(), gdsConstantArguments), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.infinity", constantFunction("gds.util.infinity", math.Inf(1), gdsConstantArguments), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.isfinite", fnGDSIsFinite(true), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.isinfinite", fnGDSIsFinite(false), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.version", constantFunction("gds.version", gdsVersion, gdsConstantArguments), cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	// gds.graph.exists asks only the projection catalog, and
	// gds.util.nodeProperty only that catalog and the projected property it
	// reads; each records the requests it actually made.
	cypherfn.Register("gds.graph.exists", fnGDSGraphExists, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
	cypherfn.Register("gds.util.nodeproperty", fnGDSNodeProperty, cypherfn.CanonicalReads, cypherfn.MetadataArgumentInputImage)
}

// The catalog readers GDS's functions and its graph-catalog procedures report
// to a PROFILE statement. Each record is one request the reader actually made
// and the population that request returned, never the statement's row count and
// never GDS's plan numbers: the abstract logical catalog/entity operations
// below, not disk reads, page-cache misses or promised Neo4j-identical counts
// (https://neo4j.com/docs/cypher-manual/current/planning-and-tuning/execution-plans/).
const (
	// profileKindGraphCatalogSeek is one lookup in this database's projection
	// catalog: Rows is the projection the lookup returned (1 when the catalog
	// holds it, 0 when it does not) and Hits the one lookup, whatever the
	// statement then does with the answer.
	profileKindGraphCatalogSeek = "GraphCatalogSeek"
	// profileKindProjectedPropertySeek is one read of a projected node's
	// property: Rows is the entry the projection holds for that node and key
	// (1, or 0 when it holds none and the reader answers with GDS's
	// missing-value sentinel) and Hits the one read that asked for it.
	profileKindProjectedPropertySeek = "ProjectedPropertySeek"
	// profileKindGraphProjectionCatalog is one acquisition of this database's
	// projection catalog as a list: Rows is the population the acquisition
	// returned, every scoped projection the catalog listed, and Hits the one
	// acquisition. A caller's own name or label filter narrows those rows; it
	// never changes what the acquisition listed.
	profileKindGraphProjectionCatalog = "GraphProjectionCatalog"
)

// fnGDSGraphExists is gds.graph.exists(graphName): whether this database's
// catalog holds the graph (#1161).
func fnGDSGraphExists(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	if err := gdsArity("gds.graph.exists", args, 1, 1); err != nil {
		return nil, err
	}
	values, err := evalArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	name, ok := values[0].(string)
	if !ok {
		return nil, fmt.Errorf("gds.graph.exists expects a graph name, got %s", cypherTypeSystemName(values[0]))
	}
	// The function's whole database access is this one catalog request, which
	// the lookup owner records: the record keeps what the catalog returned, not
	// the one row the statement produces from it.
	_, lookupErr := lookupGraphProjection(workCtx, graphFunctionDatabase(ctx), name)
	return lookupErr == nil, nil
}

// fnGDSNodeProperty is gds.util.nodeProperty(graphName, nodeId, propertyKey,
// nodeLabel = '*'): the node's value of a projected property in the graph,
// NaN when it has none, as in GDS (#1161). A node the graph doesn't hold, or
// not with nodeLabel, gives null.
func fnGDSNodeProperty(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	const name = "gds.util.nodeProperty"
	if err := gdsArity(name, args, 3, 4); err != nil {
		return nil, err
	}
	values, err := evalArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	graph, ok := values[0].(string)
	if !ok {
		return nil, fmt.Errorf("%s expects a graph name as argument 1, got %s", name, cypherTypeSystemName(values[0]))
	}
	key, ok := values[2].(string)
	if !ok {
		return nil, fmt.Errorf("%s expects a property key as argument 3, got %s", name, cypherTypeSystemName(values[2]))
	}
	label := "*"
	if len(values) == 4 {
		if label, ok = values[3].(string); !ok {
			return nil, fmt.Errorf("%s expects a node label as argument 4, got %s", name, cypherTypeSystemName(values[3]))
		}
	}
	// The lookup owner records the catalog request, which runs before any
	// property can be read: the statement then fails with the error the lookup
	// returned, and the property read below reports on its own record.
	projection, lookupErr := lookupGraphProjection(workCtx, graphFunctionDatabase(ctx), graph)
	if lookupErr != nil {
		return nil, lookupErr
	}
	projected := false
	for projectedLabel, keys := range projection.NodePropertyKeys {
		if (label == "*" || label == projectedLabel) && containsString(keys, key) {
			projected = true
		}
	}
	if !projected {
		return nil, localizedError(localization.CypherGraphProceduresNodePropertyNotInGraph(key), nil)
	}
	id, ok := projection.nodeReference(values[1])
	if !ok {
		return nil, fmt.Errorf("%s expects a node or node id as argument 2, got %s", name, cypherTypeSystemName(values[1]))
	}
	if _, inGraph := projection.nodeIndex[string(id)]; !inGraph || !projection.nodeHasLabel(string(id), label) {
		return nil, nil
	}
	// GDS's utility reads scalars as Double and arrays in their projected
	// element type. Every value comes from the projection's typed reader.
	kind := projection.NodePropertyTypes[key]
	if !strings.HasPrefix(kind, "List") {
		kind = "Float"
	}
	value, err := projection.nodePropertyValue(string(id), key, kind)
	if profileRuntimeFromContext(workCtx) != nil {
		// One projected property read: the entry this node and key hold is what
		// the reader converted, and an absent entry is the read that answered
		// with GDS's missing-value sentinel.
		held := int64(0)
		if _, present := projection.NodeProperties[string(id)][key]; present {
			held = 1
		}
		queryprofile.Access(workCtx, profileKindProjectedPropertySeek, key).Add(held, 1)
	}
	if err != nil {
		return nil, err
	}
	if list, ok := cypherListValue(value); ok {
		return list, nil
	}
	return value, nil
}

// gdsArity is Neo4j's parameter-count error for a GDS function called with
// fewer than minimum or more than maximum arguments. An empty argument list
// may arrive as one empty argument.
func gdsArity(name string, args []string, minimum, maximum int) error {
	count := len(args)
	if count == 1 && strings.TrimSpace(args[0]) == "" {
		count = 0
	}
	if count < minimum || count > maximum {
		return &cypherfn.ParameterCountError{Function: name, TooMany: count > maximum}
	}
	return nil
}

// isGDSFunctionName reports whether a lower-cased name is one of GDS's
// functions, which the function registry evaluates for both evaluators.
func isGDSFunctionName(name string) bool {
	return strings.HasPrefix(name, "gds.alpha.linkprediction.") || strings.HasPrefix(name, "gds.util.") || name == "gds.version"
}

// gdsVersion is what gds.version() reports, the function and the procedure.
const gdsVersion = "2.6.0-nornicdb"

// gdsNeighborhood is a node's neighbours for link prediction, as GDS counts
// them (checked against GDS 2.13.12): each distinct other node joined to it by
// a relationship of the configured type and direction, and its degree, the
// number of those relationships (a parallel relationship counts again, a
// self-loop once).
type gdsNeighborhood struct {
	nodes  map[storage.NodeID]struct{}
	degree int
	// same marks a pair of one node with itself.
	same bool
}

// gdsLinkConfig is a link-prediction function's config map: relationshipQuery
// (one relationship type; every type when absent) and direction (BOTH,
// OUTGOING or INCOMING; BOTH when absent). As in GDS, other keys are ignored,
// and a direction other than BOTH or INCOMING reads outgoing relationships.
type gdsLinkConfig struct {
	relationshipType string
	direction        string
}

func gdsLinkPrediction(name, algorithm string) cypherfn.Func {
	return func(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
		if err := gdsArity(name, args, 2, 3); err != nil {
			return nil, err
		}
		values, err := evalArgs(ctx, args)
		if err != nil {
			return nil, err
		}
		first, second, err := gdsNodePair(name, values)
		if err != nil || first == nil || second == nil {
			return nil, err
		}
		config, err := gdsLinkPredictionConfig(name, values)
		if err != nil {
			return nil, err
		}
		store, err := ctx.GraphStorage()
		if err != nil {
			return nil, err
		}
		if store != nil {
			store = graphIdentityView(store)
		}
		firstID, secondID := storage.NodeID(first.IdentityKey()), storage.NodeID(second.IdentityKey())
		left, err := gdsNeighbors(workCtx, store, firstID, config)
		if err != nil {
			return nil, err
		}
		right, err := gdsNeighbors(workCtx, store, secondID, config)
		if err != nil {
			return nil, err
		}
		// A node and itself share no neighbours, as GDS scores them.
		left.same = firstID == secondID
		// The common neighbours' degrees, for Adamic-Adar and resource
		// allocation; a failed read is the statement's error, not an empty
		// neighbourhood.
		degrees := map[storage.NodeID]int{}
		for _, id := range gdsCommon(left, right) {
			neighbors, err := gdsNeighbors(workCtx, store, id, config)
			if err != nil {
				return nil, err
			}
			degrees[id] = neighbors.degree
		}
		degree := func(id storage.NodeID) int {
			switch id {
			case firstID:
				return left.degree
			case secondID:
				return right.degree
			}
			return degrees[id]
		}
		return linkpredict.PairScore(algorithm, firstID, secondID, linkpredict.NodeSet(left.nodes), linkpredict.NodeSet(right.nodes), degree), nil
	}
}

// gdsNodePair reads a link-prediction function's two node arguments; a null
// node gives null.
func gdsNodePair(name string, values []interface{}) (*storage.Node, *storage.Node, error) {
	nodes := make([]*storage.Node, 2)
	for index := range nodes {
		switch value := values[index].(type) {
		case nil:
		case *storage.Node:
			nodes[index] = value
		default:
			return nil, nil, fmt.Errorf("%s expects a node as argument %d, got %s", name, index+1, cypherTypeSystemName(value))
		}
	}
	return nodes[0], nodes[1], nil
}

func gdsLinkPredictionConfig(name string, values []interface{}) (gdsLinkConfig, error) {
	config := gdsLinkConfig{direction: "BOTH"}
	if len(values) < 3 || values[2] == nil {
		return config, nil
	}
	entries, ok := values[2].(map[string]interface{})
	if !ok {
		return config, fmt.Errorf("%s expects a config map as argument 3, got %s", name, cypherTypeSystemName(values[2]))
	}
	for key, value := range entries {
		text, isText := value.(string)
		switch key {
		case "relationshipQuery":
			if !isText {
				return config, fmt.Errorf("%s: relationshipQuery must be a relationship type", name)
			}
			config.relationshipType = text
		case "direction":
			if !isText {
				return config, fmt.Errorf("%s: direction must be BOTH, OUTGOING or INCOMING", name)
			}
			config.direction = strings.ToUpper(text)
		}
	}
	return config, nil
}

// gdsNeighbors returns a node's neighbourhood under config, or the error a
// read of its relationships gives. The adjacency reads are reported by the
// identity graph reader they go through, where it hands the entries over: this
// function's relationshipQuery filter and the neighbourhood's de-duplication
// run on what the read returned, so they never hide the repeated work a
// parallel relationship or a self-loop costs.
func gdsNeighbors(ctx context.Context, store storage.Engine, id storage.NodeID, config gdsLinkConfig) (gdsNeighborhood, error) {
	neighbors := gdsNeighborhood{nodes: map[storage.NodeID]struct{}{}}
	if store == nil {
		return neighbors, nil
	}
	add := func(edges []*storage.Edge, outgoing bool) {
		for _, edge := range edges {
			if config.relationshipType != "" && edge.Type != config.relationshipType {
				continue
			}
			other := edge.EndNode
			if !outgoing {
				other = edge.StartNode
			}
			if other == id {
				// A self-loop is one relationship: counted once, from its
				// outgoing side when both directions are read.
				if outgoing || config.direction == "INCOMING" {
					neighbors.degree++
				}
				continue
			}
			neighbors.degree++
			neighbors.nodes[other] = struct{}{}
		}
	}
	if config.direction != "INCOMING" {
		edges, err := store.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: id})
		if err != nil {
			return neighbors, err
		}
		add(edges, true)
	}
	if config.direction == "BOTH" || config.direction == "INCOMING" {
		edges, err := store.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: id})
		if err != nil {
			return neighbors, err
		}
		add(edges, false)
	}
	return neighbors, nil
}

func gdsCommon(a, b gdsNeighborhood) []storage.NodeID {
	common := make([]storage.NodeID, 0)
	if a.same {
		return common
	}
	for id := range a.nodes {
		if _, shared := b.nodes[id]; shared {
			common = append(common, id)
		}
	}
	return common
}

// fnGDSSameCommunity is gds.alpha.linkprediction.sameCommunity(node1, node2,
// communityProperty = 'community'): 1.0 when both nodes have the property
// with the same value, else 0.0.
func fnGDSSameCommunity(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
	const name = "gds.alpha.linkprediction.sameCommunity"
	if err := gdsArity(name, args, 2, 3); err != nil {
		return nil, err
	}
	values, err := evalArgs(ctx, args)
	if err != nil {
		return nil, err
	}
	first, second, err := gdsNodePair(name, values)
	if err != nil || first == nil || second == nil {
		return nil, err
	}
	property := "community"
	if len(values) == 3 {
		text, ok := values[2].(string)
		if !ok {
			return nil, fmt.Errorf("%s expects a property name as argument 3, got %s", name, cypherTypeSystemName(values[2]))
		}
		property = text
	}
	left, leftOK := first.Properties[property]
	right, rightOK := second.Properties[property]
	if equal, _ := cypherEquality(left, right).(bool); leftOK && rightOK && equal {
		return 1.0, nil
	}
	return 0.0, nil
}

// gdsNodeFunction owns argument evaluation and transaction-visible lookup for
// scalar and list node references. The list contract preserves order, skips
// absent nodes and rejects non-list inputs; scalar lookup returns null instead.
// The list iteration observes the caller's statement cancellation and then
// returns its error, never the nodes it resolved so far. Each member's lookup
// still costs one point read, so the observation sits on every iteration.
func gdsNodeFunction(name string, many bool) cypherfn.Func {
	return func(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
		if err := gdsArity(name, args, 1, 1); err != nil {
			return nil, err
		}
		values, err := evalArgs(ctx, args)
		if err != nil || many && values[0] == nil {
			return nil, err
		}
		var ids []interface{}
		if many {
			var ok bool
			ids, ok = cypherListValue(values[0])
			if !ok {
				return nil, fmt.Errorf("%s expects a list of node ids, got %s", name, cypherTypeSystemName(values[0]))
			}
			if err := workCtx.Err(); err != nil {
				return nil, err
			}
		}
		store, err := ctx.GraphStorage()
		if err != nil {
			return nil, err
		}
		if !many {
			return gdsNodeByID(workCtx, store, values[0]), nil
		}
		nodes := make([]interface{}, 0, len(ids))
		for _, id := range ids {
			if err := workCtx.Err(); err != nil {
				return nil, err
			}
			if node := gdsNodeByID(workCtx, store, id); node != nil {
				nodes = append(nodes, node)
			}
		}
		return nodes, nil
	}
}

func gdsNodeByID(ctx context.Context, store storage.Engine, value interface{}) interface{} {
	if store == nil || value == nil {
		return nil
	}
	id, ok := graphEntityLookupID(store, value)
	if !ok {
		return nil
	}
	// Storage's transaction owner decides visibility; preserve getQueryNode.
	var noExecutor *StorageExecutor
	if node, err := noExecutor.getQueryNode(ctx, store, id); err == nil && node != nil {
		return node
	}
	return nil
}

// fnGDSIsFinite is gds.util.isFinite / isInfinite: isFinite is true for a
// finite number, isInfinite for anything else (±Infinity, NaN, null), as in
// GDS.
func fnGDSIsFinite(finite bool) cypherfn.Func {
	name := "gds.util.isInfinite"
	if finite {
		name = "gds.util.isFinite"
	}
	return func(workCtx context.Context, ctx cypherfn.Context, args []string) (interface{}, error) {
		if err := gdsArity(name, args, 1, 1); err != nil {
			return nil, err
		}
		values, err := evalArgs(ctx, args)
		if err != nil {
			return nil, err
		}
		isFinite := false
		if values[0] != nil {
			number, ok := toFloat64(values[0])
			if !ok {
				return nil, fmt.Errorf("expected a number, got %s", cypherTypeSystemName(values[0]))
			}
			isFinite = !math.IsInf(number, 0) && !math.IsNaN(number)
		}
		return isFinite == finite, nil
	}
}
