package cypher

import (
	"context"
	"fmt"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// graphEntityReference is the sole reader of existing native graph node inputs.
// Its caller supplies the projection/engine ID domain for unscoped text IDs.
func graphEntityReference(value interface{}) (storage.EntityIdentity, bool) {
	switch node := value.(type) {
	case *storage.Node:
		if node != nil {
			return node.Identity(), true
		}
	case string:
		return storage.EntityIdentity{LocalID: node}, true
	default:
		if isIntegerProcedureValue(value) {
			return storage.EntityIdentity{LocalID: fmt.Sprint(value)}, true
		}
	}
	return storage.EntityIdentity{}, false
}

// graphElementIdentity decodes external text without discarding its database.
// The storage identity owner resolves that database at the actual read boundary;
// graph adapters must not turn an unresolved qualified ID back into a local ID.
func graphElementIdentity(value, kind string) (storage.EntityIdentity, bool, bool) {
	actual, database, local, qualified := storage.ParseElementID(value)
	if !qualified {
		return storage.EntityIdentity{LocalID: value}, false, true
	}
	if actual != kind || database == "" {
		return storage.EntityIdentity{}, true, false
	}
	return storage.EntityIdentity{Database: database, LocalID: local}, true, true
}

// graphEntityDisplayID renders the public value, before any graph-domain
// canonicalization. Internal keys must never be formatted in client messages.
func graphEntityDisplayID(value interface{}) (storage.NodeID, bool) {
	reference, ok := graphEntityReference(value)
	if !ok {
		return "", false
	}
	return storage.NodeID(reference.InDatabase("")), true
}

// identityGraphEngine preserves nil storage so existing graph builders return
// their established error. Wrapping nil would hide that contract from them.
func identityGraphEngine(engine storage.Engine) storage.Engine {
	if engine == nil {
		return nil
	}
	return graphIdentityView(engine)
}

// graphIdentityStorage is a read view for algorithms whose maps accept NodeID.
// Inside that view every node, edge and endpoint uses the canonical identity
// key. Native values are restored at the result boundary; no identity cache or
// graph-sized cross-stream seen set is retained by this adapter.
//
// The view also owns the population its bulk and adjacency reads actually
// returned: a read reports the entities storage handed over, before this view
// projects them into the identity key domain and before a consumer's own type
// selection narrows them, so one physical read is one record wherever it is
// read from.
type graphIdentityStorage struct {
	storage.Engine
}

func graphIdentityView(engine storage.Engine) *graphIdentityStorage {
	if view, ok := engine.(*graphIdentityStorage); ok {
		return view
	}
	return &graphIdentityStorage{Engine: engine}
}

func (v *graphIdentityStorage) node(node *storage.Node) *storage.Node {
	if node == nil {
		return nil
	}
	copy := *node
	copy.ID = storage.NodeID(node.IdentityKey())
	{
		metadata := copy.RuntimeMetadata()
		metadata.Database = ""
		copy.SetRuntimeMetadata(metadata)
	}
	return &copy
}

func graphIdentityNodeValue(node *storage.Node) *storage.Node {
	if node == nil {
		return nil
	}
	identity := storage.EntityIdentityFromKey(string(node.ID))
	copy := *node
	copy.ID = storage.NodeID(identity.LocalID)
	metadata := copy.RuntimeMetadata()
	metadata.Database = identity.Database
	copy.SetRuntimeMetadata(metadata)
	return &copy
}

func graphIdentityEdgeValue(edge *storage.Edge) *storage.Edge {
	if edge == nil {
		return nil
	}
	identity := storage.EntityIdentityFromKey(string(edge.ID))
	start := storage.EntityIdentityFromKey(string(edge.StartNode))
	end := storage.EntityIdentityFromKey(string(edge.EndNode))
	copy := *edge
	copy.ID, copy.Database = storage.EdgeID(identity.LocalID), identity.Database
	copy.StartNode, copy.EndNode = storage.NodeID(start.LocalID), storage.NodeID(end.LocalID)
	return &copy
}

func graphIdentityPathValue(path PathResult) PathResult {
	copy := path
	copy.Nodes = make([]*storage.Node, len(path.Nodes))
	copy.Relationships = make([]*storage.Edge, len(path.Relationships))
	for i, node := range path.Nodes {
		copy.Nodes[i] = graphIdentityNodeValue(node)
	}
	for i, edge := range path.Relationships {
		copy.Relationships[i] = graphIdentityEdgeValue(edge)
	}
	return copy
}

func (e *StorageExecutor) graphIdentityExecutor(ctx context.Context) *StorageExecutor {
	engine := identityGraphEngine(e.getStorage(ctx))
	if engine == nil {
		return e
	}
	return e.cloneWithStorage(engine, selectedDatabaseStorage)
}

func (e *StorageExecutor) graphReadArguments(ctx context.Context, args []interface{}, nodeCount int) (*StorageExecutor, []interface{}) {
	graph := e.graphIdentityExecutor(ctx)
	view := graph.storage.(*graphIdentityStorage)
	input := append([]interface{}(nil), args...)
	for i := 0; i < nodeCount && i < len(input); i++ {
		switch value := input[i].(type) {
		case *storage.Node:
			input[i] = view.node(value)
		case string:
			if key, ok := view.inputKey(ctx, value); ok {
				input[i] = string(key)
			}
		}
	}
	return graph, input
}

func (v *graphIdentityStorage) outputPath(path []storage.NodeID) []storage.NodeID {
	result := make([]storage.NodeID, len(path))
	for i, id := range path {
		result[i] = storage.NodeID(v.outputID(id))
	}
	return result
}

func (v *graphIdentityStorage) edge(edge *storage.Edge) *storage.Edge {
	if edge == nil {
		return nil
	}
	copy := *edge
	copy.ID = storage.EdgeID(edge.IdentityKey())
	copy.StartNode = storage.NodeID(edge.StartIdentity().Key())
	copy.EndNode = storage.NodeID(edge.EndIdentity().Key())
	copy.Database = ""
	return &copy
}

func (v *graphIdentityStorage) nodes(nodes []*storage.Node, err error) ([]*storage.Node, error) {
	if err != nil {
		return nil, err
	}
	result := make([]*storage.Node, len(nodes))
	for i, node := range nodes {
		result[i] = v.node(node)
	}
	return result, nil
}

func (v *graphIdentityStorage) edges(edges []*storage.Edge, err error) ([]*storage.Edge, error) {
	if err != nil {
		return nil, err
	}
	result := make([]*storage.Edge, len(edges))
	for i, edge := range edges {
		result[i] = v.edge(edge)
	}
	return result, nil
}

func (v *graphIdentityStorage) GetNode(ctx context.Context, key storage.NodeID) (*storage.Node, error) {
	id, ok := storage.EntityIdentityFromKey(string(key)).NodeLookupID(v.Engine)
	if !ok {
		return nil, storage.ErrNotFound
	}
	node, err := v.Engine.GetNode(ctx, id)
	return v.node(node), err
}

func (v *graphIdentityStorage) BatchGetNodes(ctx context.Context, keys []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	requests := make([]storage.NodeID, 0, len(keys))
	originals := make(map[storage.NodeID][]storage.NodeID, len(keys))
	for _, key := range keys {
		if id, ok := storage.EntityIdentityFromKey(string(key)).NodeLookupID(v.Engine); ok {
			if _, requested := originals[id]; !requested {
				requests = append(requests, id)
			}
			originals[id] = append(originals[id], key)
		}
	}
	nodes, err := v.Engine.BatchGetNodes(ctx, requests)
	if err != nil {
		return nil, err
	}
	result := make(map[storage.NodeID]*storage.Node, len(nodes))
	for id, node := range nodes {
		for _, key := range originals[id] {
			result[key] = v.node(node)
		}
	}
	return result, nil
}

func (v *graphIdentityStorage) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	nodes, err := v.Engine.AllNodes(ctx)
	if err != nil {
		return nil, err
	}
	// A PROFILE statement counts the nodes this scan returned, where the read
	// hands them over: before the identity projection the algorithm runs over.
	queryprofile.EntityPopulation(ctx, profileKindAllNodesScan, "", nodes)
	return v.nodes(nodes, nil)
}
func (v *graphIdentityStorage) AllEdges(ctx context.Context) ([]*storage.Edge, error) {
	return v.edges(v.Engine.AllEdges(ctx))
}
func (v *graphIdentityStorage) GetNodesByLabel(ctx context.Context, label string) ([]*storage.Node, error) {
	nodes, err := v.Engine.GetNodesByLabel(ctx, label)
	if err != nil {
		return nil, err
	}
	// The label's population, where the read hands it over, before the identity
	// projection: the algorithm orders it afterwards, not this reader.
	queryprofile.EntityPopulation(ctx, profileKindNodeByLabelScan, label, nodes)
	return v.nodes(nodes, nil)
}
func (v *graphIdentityStorage) GetFirstNodeByLabel(ctx context.Context, label string) (*storage.Node, error) {
	node, err := v.Engine.GetFirstNodeByLabel(ctx, label)
	return v.node(node), err
}
func (v *graphIdentityStorage) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	qualified := request
	if id, ok := storage.EntityIdentityFromKey(string(request.Node)).NodeLookupID(v.Engine); ok {
		qualified.Node = id
	} else {
		return nil, nil
	}
	if request.Other != "" {
		if id, ok := storage.EntityIdentityFromKey(string(request.Other)).NodeLookupID(v.Engine); ok {
			qualified.Other = id
		} else {
			return nil, nil
		}
	}
	edges, err := v.Engine.ReadAdjacentEdges(ctx, qualified)
	if err != nil {
		return nil, err
	}
	// The entries this request returned, before the identity projection below
	// and before the caller's own type selection narrows them.
	recordAdjacentPopulation(ctx, request, edges)
	return v.edges(edges, nil)
}
func (v *graphIdentityStorage) GetEdgesByType(ctx context.Context, kind string) ([]*storage.Edge, error) {
	return v.edges(v.Engine.GetEdgesByType(ctx, kind))
}

func (v *graphIdentityStorage) GetEdgeBetween(ctx context.Context, start, end storage.NodeID, kind string) (*storage.Edge, error) {
	left, leftOK := storage.EntityIdentityFromKey(string(start)).NodeLookupID(v.Engine)
	right, rightOK := storage.EntityIdentityFromKey(string(end)).NodeLookupID(v.Engine)
	if !leftOK || !rightOK {
		return nil, nil
	}
	edge, err := v.Engine.GetEdgeBetween(ctx, left, right, kind)
	return v.edge(edge), err
}
func (v *graphIdentityStorage) GetInDegree(ctx context.Context, key storage.NodeID) (int, error) {
	return storage.CountAdjacentEdges(ctx, v, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: key})
}
func (v *graphIdentityStorage) GetOutDegree(ctx context.Context, key storage.NodeID) (int, error) {
	return storage.CountAdjacentEdges(ctx, v, storage.AdjacentEdgeRead{Node: key})
}
func (v *graphIdentityStorage) StreamNodesWithOptions(ctx context.Context, options storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	return v.Engine.StreamNodesWithOptions(ctx, options, func(node *storage.Node) error { return visit(v.node(node)) })
}
func (v *graphIdentityStorage) StreamEdgesByType(ctx context.Context, kind string, visit func(*storage.Edge) error) error {
	return storage.StreamEdgesByType(ctx, v.Engine, kind, func(edge *storage.Edge) error { return visit(v.edge(edge)) })
}

func (v *graphIdentityStorage) inputKey(ctx context.Context, value interface{}) (storage.NodeID, bool) {
	reference, ok := graphEntityReference(value)
	if !ok {
		return "", false
	}
	if reference.Database == "" {
		var qualified, valid bool
		reference, qualified, valid = graphElementIdentity(reference.LocalID, "4")
		if !valid {
			return "", false
		}
		if !qualified {
			if storage.CompositeDatabaseOf(v.Engine) == "" {
				reference.Database = storage.DatabaseOf(v.Engine)
			} else {
				// A composite engine resolves an unqualified id by reading the
				// node the id names. That read is what the statement performs, so
				// it reports the attempt and the row here, once.
				counter := queryprofile.Access(ctx, profileKindNodeByIdSeek, "")
				node, err := v.Engine.GetNode(ctx, storage.NodeID(reference.LocalID))
				queryprofile.EntityReadResult(counter, node, err)
				if err == nil && node != nil {
					reference = node.Identity()
				}
			}
		}
	}
	return storage.NodeID(reference.Key()), true
}

// algorithmIdentityInput gives all whole-graph algorithms one key domain for
// native arguments, graph scans, adjacency and their computed maps.
func (e *StorageExecutor) algorithmIdentityInput(ctx context.Context, procedure string, args []interface{}) (*StorageExecutor, []*storage.Node, error) {
	view := graphIdentityView(e.storage)
	graph := e.cloneWithStorage(view, selectedDatabaseStorage)
	input := append([]interface{}(nil), args...)
	if len(input) > 0 {
		if items, ok := cypherListValue(input[0]); ok && len(items) > 0 {
			if _, native := items[0].(*storage.Node); native {
				values := append([]interface{}(nil), items...)
				for i, value := range values {
					if node, ok := value.(*storage.Node); ok {
						values[i] = view.node(node)
					}
				}
				input[0] = values
			}
		}
	}
	nodes, err := graph.algorithmNodes(ctx, procedure, input)
	return graph, nodes, err
}

func graphAlgorithmRows[T any](nodes []*storage.Node, values map[storage.NodeID]T) [][]interface{} {
	rows := algorithmRows(nodes, values)
	for _, row := range rows {
		if node, ok := row[0].(*storage.Node); ok {
			row[0] = graphIdentityNodeValue(node)
		}
	}
	return rows
}

// bindIdentity converts native/config references only after the graph's key
// domain is known. Projection IDs retain their public catalog domain; stored
// graphs use the same canonical read view as scalar and APOC algorithms.
func (c *linkPredictionConfig) bindIdentity(ctx context.Context, engine storage.Engine, projection *GraphProjection) {
	c.identityStore = engine
	var read func(context.Context, interface{}) (storage.NodeID, bool)
	if projection != nil {
		read = func(_ context.Context, value interface{}) (storage.NodeID, bool) {
			id, ok := projection.nodeReference(value)
			return storage.NodeID(id), ok
		}
		c.identityOutput = func(id storage.NodeID) interface{} { return projection.nodeIDValue(string(id)) }
	} else {
		c.identityStore = identityGraphEngine(engine)
		view := graphIdentityView(c.identityStore)
		read = view.inputKey
		c.identityOutput = func(id storage.NodeID) interface{} { return view.outputID(id) }
	}
	value := c.sourceValue
	if value == nil {
		value = string(c.SourceNode)
	}
	c.SourceNode, _ = read(ctx, value)
	if c.TargetNodes != nil {
		values := c.targetValues
		if values == nil {
			for id := range c.TargetNodes {
				values = append(values, string(id))
			}
		}
		c.TargetNodes = make(map[storage.NodeID]bool, len(values))
		for _, value := range values {
			if id, ok := read(ctx, value); ok {
				c.TargetNodes[id] = true
			}
		}
	}
}

func (c *linkPredictionConfig) identityRows(result *ExecuteResult) *ExecuteResult {
	if c.identityOutput != nil {
		for _, row := range result.Rows {
			for i := 0; i < 2 && i < len(row); i++ {
				if id, ok := row[i].(string); ok {
					row[i] = c.identityOutput(storage.NodeID(id))
				}
			}
		}
	}
	return result
}

// readNode is a link prediction's one point read of a node's full image: the
// semantic score reads the embeddings no projection replaces. A PROFILE
// statement counts the attempt and the row it returned here, so the hybrid
// score's input is the read that produced it; a node the read did not return is
// a zero row for the attempt, not a missing record.
func (c *linkPredictionConfig) readNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	counter := queryprofile.Access(ctx, profileKindNodeByIdSeek, "")
	node, err := c.identityStore.GetNode(ctx, id)
	queryprofile.EntityReadResult(counter, node, err)
	return node, err
}

func (v *graphIdentityStorage) outputID(key storage.NodeID) string {
	return storage.EntityIdentityFromKey(string(key)).InDatabase(storageDatabaseName(v.Engine))
}

func (c *linkPredictionConfig) sourceDisplay() string {
	value := c.sourceValue
	if value == nil {
		value = string(c.SourceNode)
	}
	id, _ := graphEntityDisplayID(value)
	return string(id)
}

// graphEntityLookupID is the storage-domain adapter for utility functions.
// Preserve their legacy string coercion without losing native provenance.
func graphEntityLookupID(engine storage.Engine, value interface{}) (storage.NodeID, bool) {
	reference, ok := graphEntityReference(value)
	if !ok {
		reference = storage.EntityIdentity{LocalID: fmt.Sprint(value)}
	}
	if _, native := value.(*storage.Node); !native {
		var valid bool
		reference, _, valid = graphElementIdentity(reference.LocalID, "4")
		if !valid {
			return "", false
		}
	}
	return reference.NodeLookupID(engine)
}

// SubscribeEvents retains the underlying engine's publication owner through
// the identity read view; the adapter never publishes a second event stream.
func (v *graphIdentityStorage) SubscribeEvents(handlers storage.EventHandlers) error {
	return storage.SubscribeEvents(v.Engine, handlers)
}
