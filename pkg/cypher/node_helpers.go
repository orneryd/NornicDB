// Node and edge conversion helpers for NornicDB Cypher.
//
// This file contains helper functions for converting storage nodes and edges
// to map representations suitable for query results, and for extracting
// information from Cypher patterns.
//
// # Conversion Functions
//
// These functions convert internal storage types to result-friendly formats:
//
//   - nodeToMap: Convert storage.Node to map for RETURN
//   - edgeToMap: Convert storage.Edge to map for RETURN
//
// # Pattern Extraction
//
// These functions extract information from Cypher pattern strings:
//
//   - extractVarName: Get variable name from "(n:Label)"
//   - extractLabels: Get labels from "(n:Label1:Label2)"
//
// # ELI12
//
// When you search for something in NornicDB, you get back "nodes" (like
// people or places) and "edges" (like "knows" or "lives at"). These helper
// functions:
//
//  1. Turn internal storage format into nice readable maps
//  2. Hide the huge embedding arrays (they're just numbers, not useful to see)
//  3. Pull out useful info like variable names and labels from patterns
//
// It's like when you ask someone about their friend - they say "Alice, 30,
// from New York" not the person's entire DNA sequence!
//
// # Neo4j Compatibility
//
// These conversions match Neo4j's result format for compatibility.

package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"strings"

	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// profileKindNodeByIdSeek names the point node read a PROFILE statement
// actually performed: the plan operator a point read is claimed as.
const profileKindNodeByIdSeek = queryprofile.KindNodeByIDSeek

// getQueryNode follows the admitted statement's node-image contract. Native
// consumers retain full vectors; metadata consumers read settled embedding
// metadata without separately stored vectors. Writes outside native staging
// keep full images because those engines cannot reconcile omitted vectors.
//
// A PROFILE statement counts the point read here: one entity read attempt and
// one row when the node exists. This is the one owner of a point read, so the
// seek that hydrates the entries its index listed, the traversal that reads an
// endpoint and the MERGE that reads its own pattern each report those reads
// here, and never under the operator that named the node.
func (e *StorageExecutor) getQueryNode(ctx context.Context, store storage.Engine, id storage.NodeID, projection ...[]string) (*storage.Node, error) {
	return e.readQueryNode(ctx, store, id, false, projection...)
}

// A scalar reduction can prove that it never consumes a complete node even
// when the general statement image policy selected full reads.
func (e *StorageExecutor) readQueryNode(ctx context.Context, store storage.Engine, id storage.NodeID, reductionProjection bool, projection ...[]string) (*storage.Node, error) {
	reader := e.queryNodeReader(ctx, store)
	counter := queryprofile.Access(ctx, profileKindNodeByIdSeek, "")
	var node *storage.Node
	var err error
	var projected storage.ProjectedNodeReader
	if len(projection) > 0 && projection[0] != nil && (reductionProjection || reader != nil) {
		projected, _ = store.(storage.ProjectedNodeReader)
	}
	switch {
	case projected != nil:
		node, err = projected.GetNodeProjected(ctx, id, projection[0])
	case reader != nil:
		node, err = reader.GetQueryNode(ctx, id)
	default:
		node, err = store.GetNode(ctx, id)
	}

	queryprofile.EntityReadResult(counter, node, err)
	return node, err
}

// readHitNode is getQueryNode for a node a search found: nil without an error
// when it is gone or hidden, and the end of the search when it cannot be read.
func (e *StorageExecutor) readHitNode(ctx context.Context, id storage.NodeID, projection ...[]string) (*storage.Node, error) {
	return search.ReadHit(ctx, id, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
		return e.getQueryNode(ctx, e.storage, id, projection...)
	})
}

// readHitNodes reads the nodes of the hits of a search procedure, in their order,
// and only as far as demand asks: nil for one that is gone or hidden. A statement
// that needs whole images with their vectors gets those. What is read of them is
// read together, but whole nodes without their vectors.
//
// gone is told of the hits that are gone or hidden when all could be read. When one
// cannot be read, the search ends with that error, and the next one reports them; only
// hits read one by one are reported as they are read.
func (e *StorageExecutor) readHitNodes(ctx context.Context, ids []storage.NodeID, demand procedureNodeDemand, gone func(storage.NodeID)) (nodes []*storage.Node, err error) {
	if len(ids) == 0 {
		return nil, nil
	}
	answered := false
	reader := e.queryNodeReader(ctx, e.storage)
	if metadata, readOnly := statementReadsMetadata(ctx); metadata && readOnly || reader != nil {
		nodes, answered, err = search.ReadHitNodes(ctx, e.storage, ids, demand.read, demand.properties)
	}
	if !answered && err == nil {
		if reader != nil || e.readsComposite() {
			return search.ReadHitsSingly(ctx, ids, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
				node, err := e.readHitNode(ctx, id, demand.projection())
				if err == nil && node == nil {
					gone(id)
				}
				return node, err
			})
		}
		nodes, err = e.readHitImages(ctx, ids)
	}
	if err != nil {
		return nil, err
	}
	for index, node := range nodes {
		if node == nil {
			gone(ids[index])
		}
	}
	return nodes, nil
}

// readsComposite reports whether the statement reads a composite database, also behind rights.
func (e *StorageExecutor) readsComposite() bool {
	return compositeEngineOf(e.storage) != nil || compositeEngineOf(e.fineGrainedSource) != nil
}

// readHitImages is readHitNodes for whole nodes with their vectors.
func (e *StorageExecutor) readHitImages(ctx context.Context, ids []storage.NodeID) ([]*storage.Node, error) {
	if e.readsComposite() {
		// Its read of many opens every one of its databases and fails when one of them does
		// not open. The read of one needs only the database that holds the node.
		return search.ReadHitsSingly(ctx, ids, func(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
			return e.getQueryNode(ctx, e.storage, id)
		})
	}
	images, err := search.ReadHits(ctx, ids, e.storage.BatchGetNodes)
	if len(ids) > 0 {
		queryprofile.Access(ctx, queryprofile.KindNodeBatchByIDSeek, "").Add(int64(len(images)), 1)
	}
	if err != nil {
		return nil, err
	}
	nodes := make([]*storage.Node, len(ids))
	for index, id := range ids {
		nodes[index] = images[id]
	}
	return nodes, nil
}

// queryNodeReader is the shared read decision for point reads and MATCH scans.
func (e *StorageExecutor) queryNodeReader(ctx context.Context, store storage.Engine) storage.QueryNodeReader {
	metadata, readOnly := statementReadsMetadata(ctx)
	if !metadata {
		return nil
	}
	if !readOnly {
		// Only native staging reconciles a metadata image against stored vectors.
		if _, transactional := store.(*transactionStorageWrapper); !transactional {
			return nil
		}
	}
	reader, _ := store.(storage.QueryNodeReader)
	return reader
}

// statementReadsMetadata reports whether the statement's nodes are read without
// their vectors, and whether it only reads.
func statementReadsMetadata(ctx context.Context) (metadata, readOnly bool) {
	statement, _ := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	if statement == nil || !statement.nodeImages.resolved || statement.nodeImages.images != MetadataNodeImages {
		return false, false
	}
	return true, statement.nodeImages.readOnly
}

// streamQueryNodes carries the query-node read contract to storage. Each
// consumer keeps its own row admission and stopping state: a bounded
// traversal already checks labels, visibility and its remaining limit. The
// stream reads labels[0]: callers order a pattern's labels with
// nodeScanLabels.
func streamQueryNodes(ctx context.Context, store storage.Engine, labels []string, visit func(*storage.Node) error, keysOnly ...bool) error {
	// Every caller enters this stream only after queryNodeReader has admitted
	// the statement's metadata image. Pending or cached transaction nodes may
	// still hold resident vectors, so strip those before the row is copied.
	opts := storage.StreamNodesOptions{QueryNodes: true, StripEmbeddings: true, ApplyDecayFilter: true, PropertyKeysOnly: len(keysOnly) > 0 && keysOnly[0]}
	if len(labels) > 0 {
		opts.Label = labels[0]
	}
	return store.StreamNodesWithOptions(ctx, opts, visit)
}

// nodeScanLabels orders a node pattern's labels for a label scan: the label
// with the fewest nodes first, the others in their written order. A scan reads
// the first label and checks the others on every node it reads, so a pattern
// such as (n:Large:Small) reads the small label, as Neo4j starts from the
// label with the fewest nodes (NOR-414). The sizes are the count store's
// (countStoreRead); when one is not answered the written order is kept. A
// pattern with fewer than two labels is returned as written, unread.
func nodeScanLabels(ctx context.Context, store storage.Engine, labels []string) []string {
	if len(labels) < 2 {
		return labels
	}
	smallest, smallestCount := 0, int64(0)
	for i, label := range labels {
		count, answered, err := countStoreRead(ctx, store, storage.CountStoreReadRequest{Kind: storage.CountStoreNodesByLabel, Name: label, Estimate: true})
		if err != nil || !answered.available() {
			return labels
		}
		if i == 0 || count < smallestCount {
			smallest, smallestCount = i, count
		}
	}
	if smallest == 0 {
		return labels
	}
	ordered := make([]string, 0, len(labels))
	ordered = append(ordered, labels[smallest])
	ordered = append(ordered, labels[:smallest]...)
	return append(ordered, labels[smallest+1:]...)
}

type materializedAccessRecorder interface {
	RecordMaterializedAccess(entityID string)
}

// recordMaterializedResultAccess records an access (ON ACCESS policies) for
// every node and relationship a result returns.
func (e *StorageExecutor) recordMaterializedResultAccess(ctx context.Context, result *ExecuteResult) {
	if result == nil {
		return
	}
	recorder, ok := e.storage.(materializedAccessRecorder)
	if !ok || recorder == nil {
		return
	}
	if labels := knowledgepolicy.QueryAccessFrom(ctx); labels != (knowledgepolicy.QueryAccess{}) {
		if be, ok := storage.UnwrapEngine(e.storage).(*storage.BadgerEngine); ok {
			recorder = labeledResultAccess{e.storage, be, labels}
		}
	}
	materializedRows(recorder, result.Rows)
}

type labeledResultAccess struct {
	engine storage.Engine
	base   *storage.BadgerEngine
	labels knowledgepolicy.QueryAccess
}

func (r labeledResultAccess) RecordMaterializedAccess(id string) {
	r.base.RecordQueryAccess(storage.QualifiedEntityID(r.engine, id), r.labels)
}

// resultHasMaterializedEntities reports whether result returns a node or a
// relationship whose access recordMaterializedResultAccess records. The
// result cache asks once per stored result, so a cached result with none is
// not walked on every hit.
func resultHasMaterializedEntities(result *ExecuteResult) bool {
	return result != nil && materializedRows(nil, result.Rows)
}

// materializedRows walks rows for the nodes and relationships they return:
// with a recorder it records an access for each one and reports whether
// there was any; with a nil recorder it only reports whether there is one,
// stopping at the first.
func materializedRows(recorder materializedAccessRecorder, rows [][]interface{}) bool {
	found := false
	var path resultValuePath
	for _, row := range rows {
		if materializedValues(recorder, row, &path) {
			if recorder == nil {
				return true
			}
			found = true
		}
	}
	return found
}

// materializedValues is materializedRows for a list of values.
func materializedValues(recorder materializedAccessRecorder, values []interface{}, path *resultValuePath) bool {
	if !path.enter(values) {
		return false
	}
	defer path.leave()
	found := false
	for _, value := range values {
		if materializedValue(recorder, value, path) {
			if recorder == nil {
				return true
			}
			found = true
		}
	}
	return found
}

// materializedValue is materializedRows for one value, including the nodes
// and relationships inside maps and lists.
func materializedValue(recorder materializedAccessRecorder, value interface{}, path *resultValuePath) bool {
	id := ""
	switch v := value.(type) {
	case *storage.Node:
		if v == nil {
			return false
		}
		id = string(v.ID)
	case *storage.Edge:
		if v == nil {
			return false
		}
		id = string(v.ID)
	case storage.RemotePathValue:
		if _, _, valid := v.Parts(); !valid {
			return false
		}
		found := false
		for _, entity := range v {
			if materializedValue(recorder, entity, path) {
				if recorder == nil {
					return true
				}
				found = true
			}
		}
		return found
	case storage.RemoteEntityValue:
		if v == nil {
			return false
		}
		id, _ = v["elementId"].(string)
		if id == "" {
			return false
		}
	case PathResult:
		return materializedPathResult(recorder, &v, path)
	case *PathResult:
		return materializedPathResult(recorder, v, path)
	case map[string]interface{}:
		if !path.enter(v) {
			return false
		}
		defer path.leave()
		if decoded, ok := cypherPathResultOf(v, v, true); ok {
			return materializedPathResult(recorder, &decoded, path)
		}
		found := false
		for _, nested := range v {
			if materializedValue(recorder, nested, path) {
				if recorder == nil {
					return true
				}
				found = true
			}
		}
		return found
	case []interface{}:
		return materializedValues(recorder, v, path)
	case []map[string]interface{}:
		if !path.enter(v) {
			return false
		}
		defer path.leave()
		found := false
		for _, nested := range v {
			if materializedValue(recorder, nested, path) {
				if recorder == nil {
					return true
				}
				found = true
			}
		}
		return found
	default:
		return false
	}
	if recorder != nil {
		recorder.RecordMaterializedAccess(id)
	}
	return true
}

// materializedPathResult visits the native entities carried by a local path.
// The typed carrier is authoritative, so its public map fields are not walked
// a second time.
func materializedPathResult(recorder materializedAccessRecorder, path *PathResult, traversal *resultValuePath) bool {
	if path == nil {
		return false
	}
	found := false
	for _, node := range path.Nodes {
		if materializedValue(recorder, node, traversal) {
			if recorder == nil {
				return true
			}
			found = true
		}
	}
	for _, relationship := range path.Relationships {
		if materializedValue(recorder, relationship, traversal) {
			if recorder == nil {
				return true
			}
			found = true
		}
	}
	return found
}

// nodeToMap converts a storage.Node to a map for result output.
// Filters out internal properties like embeddings which are huge.
// Properties are included at the top level for Neo4j compatibility.
// Embeddings are replaced with a summary showing status and dimensions.
//
// # Parameters
//
//   - node: The storage node to convert
//
// # Returns
//
//   - A map suitable for query result rows
//
// # Example
//
//	node := &storage.Node{
//	    ID: "123",
//	    Labels: []string{"Person"},
//	    Properties: map[string]interface{}{"name": "Alice"},
//	}
//	result := exec.nodeToMap(node)
//	// result = {"_nodeId": "123", "labels": ["Person"], "name": "Alice", ...}
func (e *StorageExecutor) nodeToMap(node *storage.Node) map[string]interface{} {
	// Start with node metadata
	// Use _nodeId for internal storage ID to avoid conflicts with user "id" property
	result := map[string]interface{}{
		"_nodeId": string(node.ID), // Internal storage ID for DELETE operations
		"labels":  node.Labels,
	}

	// Add properties both at top level (for Neo4j compatibility) and nested (for standard graph format)
	props := e.decayVisibleNodeProperties(node)
	for k, v := range props {
		result[k] = v
	}
	result["properties"] = props

	// If no user "id" property, use storage ID for backward compatibility
	if _, hasUserID := result["id"]; !hasUserID {
		result["id"] = string(node.ID)
	}

	return result
}

// decayVisibleNodeProperties is the shared property-visibility owner for node
// maps and expression/result projections. It never changes the stored map.
func (e *StorageExecutor) decayVisibleNodeProperties(node *storage.Node) map[string]interface{} {
	if e.statementPropertyViews != nil {
		return e.statementPropertyViews.node(node).Properties
	}
	return storage.NewQueryResultProjection(e.storage).NodeProperties(node)
}

func nodeVersionAtNanos(node *storage.Node, createdAt int64) int64 {
	if node == nil || node.UpdatedAt.IsZero() {
		return createdAt
	}
	return node.UpdatedAt.UnixNano()
}

// edgeToMap converts a storage.Edge to a map for result output.
//
// # Parameters
//
//   - edge: The storage edge to convert
//
// # Returns
//
//   - A map suitable for query result rows
//
// # Example
//
//	edge := &storage.Edge{
//	    ID: "e1",
//	    Type: "KNOWS",
//	    StartNode: "n1",
//	    EndNode: "n2",
//	}
//	result := exec.edgeToMap(edge)
//	// result = {"_edgeId": "e1", "type": "KNOWS", "startNode": "n1", ...}
func (e *StorageExecutor) edgeToMap(edge *storage.Edge) map[string]interface{} {
	props := e.decayVisibleEdgeProperties(edge)
	if fields, ok := LinkRelationshipFields(edge, props, e.databaseName); ok {
		return fields
	}
	return map[string]any{
		"_edgeId": string(edge.ID), "type": edge.Type, "properties": props,
		"startNode": string(edge.StartNode), "endNode": string(edge.EndNode),
	}
}

// LinkRelationshipFields projects a relationship with at least one relationship
// endpoint, for example [a]-[link:BACKS]->[b]. Native Bolt relationships require
// two nodes. Use references to the endpoints, never their internal adjacency
// keys or a recursive expansion of the graph. Pass only caller-visible properties.
// The database is needed only for links without stored provenance.
func LinkRelationshipFields(edge *storage.Edge, properties map[string]any, database func() string) (map[string]any, bool) {
	start, fromEdge := storage.ParseEdgeEndpointID(edge.StartNode)
	end, toEdge := storage.ParseEdgeEndpointID(edge.EndNode)
	if !fromEdge && !toEdge {
		return nil, false
	}
	db := edge.Database
	if db == "" && database != nil {
		db = database()
	}
	fields := map[string]any{
		"_edgeId": string(edge.ID), "type": edge.Type, "properties": properties,
		"elementId": edge.ElementID(db),
	}
	if fromEdge {
		fields["startRelationship"] = string(start)
		fields["startElementId"] = (&storage.Edge{ID: start, Database: edge.Database}).ElementID(db)
	} else {
		fields["startNode"] = string(edge.StartNode)
		fields["startElementId"] = edge.StartElementID(db)
	}
	if toEdge {
		fields["endRelationship"] = string(end)
		fields["endElementId"] = (&storage.Edge{ID: end, Database: edge.Database}).ElementID(db)
	} else {
		fields["endNode"] = string(edge.EndNode)
		fields["endElementId"] = edge.EndElementID(db)
	}
	return fields, true
}

// decayVisibleEdgeProperties returns edge's properties without the ones decay
// hides at the current scoring time (the edge's own map when decay filtering
// doesn't apply).
func (e *StorageExecutor) decayVisibleEdgeProperties(edge *storage.Edge) map[string]interface{} {
	if e.statementPropertyViews != nil {
		return e.statementPropertyViews.edge(edge).Properties
	}
	return storage.NewQueryResultProjection(e.storage).EdgeProperties(edge)
}

// procedureRelationship is a relationship a procedure yields: the
// relationship itself (Neo4j's RELATIONSHIP, so `rel.prop` and Bolt see a
// relationship, not a map), with the properties decay hides removed.
func (e *StorageExecutor) procedureRelationship(edge *storage.Edge) *storage.Edge {
	visible := *edge
	visible.ShowProperties(e.decayVisibleEdgeProperties(edge))
	return &visible
}

// extractVarName extracts the variable name from a pattern like "(n:Label {...})".
//
// # Parameters
//
//   - pattern: The Cypher pattern string
//
// # Returns
//
//   - The variable name, or "n" as default
//
// # Example
//
//	extractVarName("(person:Person {name: 'Alice'})")
//	// Returns: "person"
//
//	extractVarName("(:Person)")
//	// Returns: "n" (default)
func (e *StorageExecutor) extractVarName(pattern string) string {
	pattern = strings.TrimSpace(pattern)
	pattern = strings.TrimPrefix(pattern, "(")
	// Find first : or { or )
	for i, c := range pattern {
		if c == ':' || c == '{' || c == ')' || cyphertext.IsWhitespace(c) {
			name := strings.TrimSpace(pattern[:i])
			if name != "" {
				return name
			}
			break
		}
	}
	return "n" // Default variable name
}

// extractLabels extracts labels from a pattern like "(n:Label1:Label2 {...})".
//
// # Parameters
//
//   - pattern: The Cypher pattern string
//
// # Returns
//
//   - Slice of label strings
//
// # Example
//
//	extractLabels("(n:Person:Employee {name: 'Alice'})")
//	// Returns: ["Person", "Employee"]
//
//	extractLabels("(n)")
//	// Returns: []
func (e *StorageExecutor) extractLabels(pattern string) []string {
	head, _ := splitNodePatternProperties(pattern)
	_, labels, _ := parseNodeHead(head)
	return labels
}

// admitTraversalStartNodes applies complete pattern admission once, before
// either traversal executor runs. Preserve the candidate slice when all pass;
// a rejected candidate requires a separate slice because seeds may be shared.
func (e *StorageExecutor) admitTraversalStartNodes(ctx context.Context, pattern nodePatternInfo, nodes []*storage.Node) []*storage.Node {
	for i, node := range nodes {
		if e.pipelineNodeMatchesPattern(ctx, node, pattern) {
			continue
		}
		admitted := append([]*storage.Node(nil), nodes[:i]...)
		for _, rest := range nodes[i+1:] {
			if e.pipelineNodeMatchesPattern(ctx, rest, pattern) {
				admitted = append(admitted, rest)
			}
		}
		return admitted
	}
	return nodes
}
