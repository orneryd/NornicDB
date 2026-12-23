package cypher

// Author: declared-list-owners lane (Claude), 2026-10-30: result headers come from procedure_result_columns.go.

import (
	"context"
	"github.com/orneryd/nornicdb/internal/collection"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"slices"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

func (e *StorageExecutor) callDbSchemaVisualizationWithContext(ctx context.Context) (*ExecuteResult, error) {
	store := e.getStorage(ctx)
	nodes, err := store.AllNodes(ctx)
	if err != nil {
		return nil, err
	}
	// The two scans are the populations this call read, so they are the
	// populations PROFILE reports: the virtual nodes and relationships below
	// are built from them, not read from the database.
	queryprofile.EntityPopulation(ctx, profileKindAllNodesScan, "", nodes)
	edges, err := store.AllEdges(ctx)
	if err != nil {
		return nil, err
	}
	queryprofile.EntityPopulation(ctx, profileKindAllRelationshipsScan, "", edges)
	labels := make(map[string]bool)
	nodesByID := make(map[string]*storage.Node, len(nodes))
	for _, node := range nodes {
		nodesByID[node.IdentityKey()] = node
		for _, label := range node.Labels {
			labels[label] = true
		}
	}
	virtualNodes := make([]*storage.Node, 0, len(labels))
	virtualByLabel := make(map[string]*storage.Node, len(labels))
	for _, label := range collection.SortedKeys(labels) {
		indexes, constraints, err := schemaVisualizationLabelMetadata(ctx, store.GetSchema(), label)
		if err != nil {
			return nil, err
		}
		node := &storage.Node{
			ID:         storage.NodeID("-" + strconv.Itoa(len(virtualNodes)+1)),
			Labels:     []string{label},
			Properties: map[string]interface{}{"name": label, "indexes": indexes, "constraints": constraints},
		}
		node.SetRuntimeMetadata(storage.NodeRuntimeMetadata{Database: e.executionDatabaseName(ctx), Virtual: true})
		virtualNodes = append(virtualNodes, node)
		virtualByLabel[label] = node
	}
	startLabels := make(map[string]map[string]bool)
	endLabels := make(map[string]map[string]bool)
	types := make(map[string]bool)
	for _, edge := range edges {
		types[edge.Type] = true
		if startLabels[edge.Type] == nil {
			startLabels[edge.Type] = make(map[string]bool)
			endLabels[edge.Type] = make(map[string]bool)
		}
		if node := nodesByID[storage.EntityIdentityKey(edge.Database, string(edge.StartNode))]; node != nil {
			for _, label := range node.Labels {
				startLabels[edge.Type][label] = true
			}
		}
		if node := nodesByID[storage.EntityIdentityKey(edge.Database, string(edge.EndNode))]; node != nil {
			for _, label := range node.Labels {
				endLabels[edge.Type][label] = true
			}
		}
	}
	virtualEdges := make([]*storage.Edge, 0)
	for _, relationshipType := range collection.SortedKeys(types) {
		for _, start := range collection.SortedKeys(startLabels[relationshipType]) {
			for _, end := range collection.SortedKeys(endLabels[relationshipType]) {
				virtual := &storage.Edge{
					Database:   e.executionDatabaseName(ctx),
					ID:         storage.EdgeID("-" + strconv.Itoa(len(virtualNodes)+len(virtualEdges)+1)),
					StartNode:  virtualByLabel[start].ID,
					EndNode:    virtualByLabel[end].ID,
					Type:       relationshipType,
					Properties: map[string]interface{}{"name": relationshipType},
				}
				virtual.MarkVirtual()
				virtualEdges = append(virtualEdges, virtual)
			}
		}
	}
	return &ExecuteResult{
		Columns: columnNames(graphColumns),
		Rows:    [][]interface{}{{virtualNodes, virtualEdges}},
	}, nil
}

// schemaVisualizationLabelMetadata is the metadata of one label's virtual node.
// Each catalog it asks for is an acquisition of the schema owner's catalog, so
// it reports that acquisition through the canonical access owner - the
// entries the request returned, before the node/relationship and per-label
// filtering below narrows them. An empty catalog is an observed zero.
func schemaVisualizationLabelMetadata(ctx context.Context, schema *storage.SchemaManager, label string) ([]string, []string, error) {
	indexes := []string{}
	constraints := []string{}
	ownedIndexes := make(map[string]bool)
	discovered, err := schema.GetConstraintsForLabels(ctx, []string{label})
	if err != nil {
		return nil, nil, err
	}
	queryprofile.Access(ctx, profileKindSchemaConstraintCatalog, "").Add(int64(len(discovered)), 1)
	for _, constraint := range discovered {
		if constraint.EffectiveEntityType() != storage.ConstraintEntityNode {
			continue
		}
		if statement, ok := showConstraintCreateStatement(constraint).(string); ok {
			constraints = append(constraints, statement)
		}
		ownedIndexes[constraint.OwnedIndex] = true
	}
	catalog := readSchemaIndexCatalog(ctx, schema)
	for _, raw := range catalog {
		index, ok := raw.(map[string]interface{})
		if !ok || index["entityType"] == string(storage.ConstraintEntityRelationship) {
			continue
		}
		name, _ := index["name"].(string)
		if ownedIndexes[name] {
			continue
		}
		labels, _ := index["labels"].([]string)
		if index["label"] != label && !slices.Contains(labels, label) {
			continue
		}
		properties, _ := index["properties"].([]string)
		if property, ok := index["property"].(string); ok {
			properties = []string{property}
		}
		if len(properties) > 0 {
			indexes = append(indexes, strings.Join(properties, ","))
		}
	}
	slices.Sort(indexes)
	slices.Sort(constraints)
	return indexes, constraints, nil
}
