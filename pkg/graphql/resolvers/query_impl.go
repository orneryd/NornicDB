package resolvers

import (
	"context"
	"errors"

	"fmt"
	"github.com/orneryd/nornicdb/pkg/auth"
	"time"

	"github.com/orneryd/nornicdb/pkg/graphql/models"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/util"
)

// QueryNode fetches a single node by ID
func (r *queryResolver) queryNode(ctx context.Context, id string) (*models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	node, err := r.getNode(ctx, id)
	if errors.Is(err, errNodeAbsent) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return dbNodeToModel(node), nil
}

// QueryNodes fetches multiple nodes by IDs
// If ids is nil or empty, returns an empty array
func (r *queryResolver) queryNodes(ctx context.Context, ids []string) ([]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	if ids == nil || len(ids) == 0 {
		return []models.Node{}, nil
	}
	result := make([]models.Node, 0, len(ids))
	for _, id := range ids {
		node, err := r.getNode(ctx, id)
		if errors.Is(err, errNodeAbsent) {
			continue
		}
		if err != nil {
			return nil, err
		}
		result = append(result, *dbNodeToModel(node))
	}
	return result, nil
}

// QueryAllNodes fetches all nodes with optional label filter
func (r *queryResolver) queryAllNodes(ctx context.Context, labels []string, limit *int, offset *int) ([]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	lim := 100
	off := 0
	if limit != nil {
		lim = *limit
	}
	if offset != nil {
		off = *offset
	}

	label := ""
	if len(labels) > 0 {
		label = labels[0]
	}

	nodes, err := r.listNodes(ctx, label, lim+off, 0)
	if err != nil {
		return nil, err
	}

	start := off
	end := off + lim
	if start > len(nodes) {
		start = len(nodes)
	}
	if end > len(nodes) {
		end = len(nodes)
	}

	result := make([]models.Node, 0, end-start)
	for i := start; i < end; i++ {
		result = append(result, *dbNodeToModel(nodes[i]))
	}
	return result, nil
}

// QueryNodesByLabel fetches nodes by label
func (r *queryResolver) queryNodesByLabel(ctx context.Context, label string, limit *int, offset *int) ([]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	return r.queryAllNodes(ctx, []string{label}, limit, offset)
}

// QueryNodeCount returns the count of nodes
func (r *queryResolver) queryNodeCount(ctx context.Context, label *string) (int, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return 0, err
	}

	if label != nil {
		nodes, err := r.listNodes(ctx, *label, 10000, 0)
		if err != nil {
			return 0, err
		}
		return len(nodes), nil
	}
	_, stats, err := r.stats(ctx)
	if err != nil {
		return 0, err
	}
	return util.ClampInt64ToInt(stats.NodeCount), nil
}

// QueryRelationship fetches a single relationship by ID
func (r *queryResolver) queryRelationship(ctx context.Context, id string) (*models.Relationship, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	edge, err := r.getEdge(ctx, id)
	if errors.Is(err, errEdgeAbsent) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return dbEdgeToModel(edge), nil
}

// QueryAllRelationships fetches all relationships with optional type filter
func (r *queryResolver) queryAllRelationships(ctx context.Context, types []string, limit *int, offset *int) ([]models.Relationship, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	lim := 100
	off := 0
	if limit != nil {
		lim = *limit
	}
	if offset != nil {
		off = *offset
	}

	relType := ""
	if len(types) > 0 {
		relType = types[0]
	}

	edges, err := r.listEdges(ctx, relType, lim+off, 0)
	if err != nil {
		return nil, err
	}

	start := off
	end := off + lim
	if start > len(edges) {
		start = len(edges)
	}
	if end > len(edges) {
		end = len(edges)
	}

	result := make([]models.Relationship, 0, end-start)
	for i := start; i < end; i++ {
		result = append(result, *dbEdgeToModel(edges[i]))
	}
	return result, nil
}

// QueryRelationshipsByType fetches relationships by type
func (r *queryResolver) queryRelationshipsByType(ctx context.Context, typeArg string, limit *int, offset *int) ([]models.Relationship, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	return r.queryAllRelationships(ctx, []string{typeArg}, limit, offset)
}

// QueryRelationshipsBetween fetches relationships between two nodes
func (r *queryResolver) queryRelationshipsBetween(ctx context.Context, startNodeID string, endNodeID string) ([]models.Relationship, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	edges, err := r.getEdgesForNode(ctx, startNodeID)
	if err != nil {
		return nil, err
	}

	result := make([]models.Relationship, 0)
	for _, edge := range edges {
		if edge.Target == endNodeID || edge.Source == endNodeID {
			result = append(result, *dbEdgeToModel(edge))
		}
	}
	return result, nil
}

// QueryRelationshipCount returns the count of relationships
func (r *queryResolver) queryRelationshipCount(ctx context.Context, typeArg *string) (int, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return 0, err
	}

	if typeArg != nil {
		edges, err := r.listEdges(ctx, *typeArg, 10000, 0)
		if err != nil {
			return 0, err
		}
		return len(edges), nil
	}
	_, stats, err := r.stats(ctx)
	if err != nil {
		return 0, err
	}
	return util.ClampInt64ToInt(stats.EdgeCount), nil
}

// QuerySearch performs a search query
func (r *queryResolver) querySearch(ctx context.Context, query string, options *models.SearchOptions) (*models.SearchResponse, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	start := time.Now()

	limit := 10
	if options != nil && options.Limit != nil {
		limit = *options.Limit
	}

	var labels []string
	if options != nil && len(options.Labels) > 0 {
		labels = options.Labels
	}

	database, engine, err := r.readDatabase(ctx)
	if err != nil {
		return nil, err
	}
	if request := auth.FineGrainedRequestFromContext(ctx); request != nil &&
		!request.AllowsDatabase("database.search.execute", database, "") {
		return nil, auth.ErrFineGrainedForbidden
	}
	opts := search.GetAdaptiveRRFConfig(query)
	opts.Types, opts.Limit = labels, limit
	if options != nil {
		opts.Guided, err = search.ParseGuidedTraversal(options.Guided, limit)
		if err != nil {
			return nil, err
		}
	}
	results, err := r.DB.SearchDatabaseWithOptions(ctx, database, engine, query, nil, opts)
	if err != nil {
		return nil, err
	}

	searchResults := make([]*models.SearchResult, 0, len(results))
	for _, res := range results {
		rrfScore := res.RRFScore
		vectorRank := res.VectorRank
		bm25Rank := res.BM25Rank
		foundBy := []string{}
		if vectorRank > 0 {
			foundBy = append(foundBy, "VECTOR")
		}
		if bm25Rank > 0 {
			foundBy = append(foundBy, "BM25")
		}
		searchResults = append(searchResults, &models.SearchResult{
			Node:       dbNodeToModel(res.Node),
			Score:      res.Score,
			RRFScore:   &rrfScore,
			VectorRank: &vectorRank,
			BM25Rank:   &bm25Rank,
			FoundBy:    foundBy,
		})
	}

	return &models.SearchResponse{
		Results:         searchResults,
		TotalCount:      len(searchResults),
		ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
	}, nil
}

// QuerySimilar finds similar nodes
func (r *queryResolver) querySimilar(ctx context.Context, nodeID string, limit *int, threshold *float64) ([]models.SimilarNode, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	lim := 10
	if limit != nil {
		lim = *limit
	}
	// threshold is ignored - FindSimilar doesn't support it

	database, engine, err := r.readDatabase(ctx)
	if err != nil {
		return nil, err
	}
	if request := auth.FineGrainedRequestFromContext(ctx); request != nil {
		if !request.AllowsDatabase("database.search.execute", database, "") {
			return nil, auth.ErrFineGrainedForbidden
		}
		engine = request.Graph(engine, database)
	}
	results, err := r.DB.FindSimilarInDatabase(ctx, engine, nodeID, lim)
	if err != nil {
		return nil, err
	}

	similar := make([]models.SimilarNode, 0, len(results))
	for _, res := range results {
		if res.Node == nil {
			continue
		}
		similar = append(similar, models.SimilarNode{
			Node:       dbNodeToModel(res.Node),
			Similarity: res.Score,
		})
	}
	return similar, nil
}

// QuerySearchByProperty searches nodes by property
func (r *queryResolver) querySearchByProperty(ctx context.Context, key string, value models.JSON, labels []string, limit *int) ([]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	cypher := fmt.Sprintf("MATCH (n) WHERE n.%s = $value RETURN n LIMIT $limit", graphIdentifier(key))
	if len(labels) > 0 {
		cypher = fmt.Sprintf("MATCH (n:%s) WHERE n.%s = $value RETURN n LIMIT $limit", graphIdentifier(labels[0]), graphIdentifier(key))
	}

	lim := 100
	if limit != nil {
		lim = *limit
	}

	result, err := r.executeCypher(ctx, cypher, map[string]interface{}{
		"value": value,
		"limit": lim,
	}, "")
	if err != nil {
		return nil, err
	}

	nodes := make([]models.Node, 0)
	for _, row := range result.Rows {
		if len(row) > 0 {
			if nodeMap, ok := row[0].(map[string]interface{}); ok {
				if id, ok := nodeMap["id"].(string); ok {
					node, err := r.getNode(ctx, id)
					if err == nil {
						nodes = append(nodes, *dbNodeToModel(node))
					}
				}
			}
		}
	}
	return nodes, nil
}

// QueryCypher executes a Cypher query
func (r *queryResolver) queryCypher(ctx context.Context, input models.CypherInput) (*models.CypherResult, error) {
	params := make(map[string]interface{})
	for k, v := range input.Parameters {
		params[k] = v
	}

	database := ""
	if input.Database != nil {
		database = *input.Database
	}

	result, err := r.executeCypher(ctx, input.Statement, params, database)
	if err != nil {
		return nil, err
	}

	return &models.CypherResult{
		Columns:  result.Columns,
		Rows:     result.Rows,
		RowCount: len(result.Rows),
	}, nil
}

// QueryStats returns database statistics
func (r *queryResolver) queryStats(ctx context.Context) (*models.DatabaseStats, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	database, stats, err := r.stats(ctx)
	if err != nil {
		return nil, err
	}

	labels, err := r.getLabels(ctx)
	if err != nil {
		return nil, err
	}
	labelStats := make([]*models.LabelStats, 0, len(labels))
	for _, label := range labels {
		// Use Cypher COUNT for accurate label counts
		result, err := r.executeCypher(ctx, fmt.Sprintf("MATCH (n:%s) RETURN count(n) as cnt", graphIdentifier(label)), nil, "")
		if err != nil {
			return nil, err
		}
		count := 0
		if len(result.Rows) > 0 && len(result.Rows[0]) > 0 {
			if cnt, ok := result.Rows[0][0].(int64); ok {
				count = util.ClampInt64ToInt(cnt)
			} else if cnt, ok := result.Rows[0][0].(int); ok {
				count = cnt
			}
		}
		labelStats = append(labelStats, &models.LabelStats{Label: label, Count: count})
	}

	relTypes, err := r.getRelationshipTypes(ctx)
	if err != nil {
		return nil, err
	}
	typeStats := make([]*models.RelationshipTypeStats, 0, len(relTypes))
	for _, typ := range relTypes {
		// Use Cypher COUNT for accurate relationship counts
		result, err := r.executeCypher(ctx, fmt.Sprintf("MATCH ()-[r:%s]->() RETURN count(r) as cnt", graphIdentifier(typ)), nil, "")
		if err != nil {
			return nil, err
		}
		count := 0
		if len(result.Rows) > 0 && len(result.Rows[0]) > 0 {
			if cnt, ok := result.Rows[0][0].(int64); ok {
				count = util.ClampInt64ToInt(cnt)
			} else if cnt, ok := result.Rows[0][0].(int); ok {
				count = cnt
			}
		}
		typeStats = append(typeStats, &models.RelationshipTypeStats{Type: typ, Count: count})
	}

	embeddedCount := 0
	if request := auth.FineGrainedRequestFromContext(ctx); request == nil || request.AllowsDatabase("embedding.status.read", database, "") {
		embeddedCount, _, _ = r.DB.GetDatabaseManagedEmbeddingStats(database)
	}

	return &models.DatabaseStats{
		NodeCount:         util.ClampInt64ToInt(stats.NodeCount),
		RelationshipCount: util.ClampInt64ToInt(stats.EdgeCount),
		Labels:            labelStats,
		RelationshipTypes: typeStats,
		EmbeddedNodeCount: embeddedCount,
		UptimeSeconds:     time.Since(r.StartTime).Seconds(),
	}, nil
}

// QuerySchema returns the graph schema
func (r *queryResolver) querySchema(ctx context.Context) (*models.GraphSchema, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	labels, _ := r.getLabels(ctx)
	relTypes, _ := r.getRelationshipTypes(ctx)

	return &models.GraphSchema{
		NodeLabels:               labels,
		RelationshipTypes:        relTypes,
		NodePropertyKeys:         []string{},
		RelationshipPropertyKeys: []string{},
		Constraints:              []*models.SchemaConstraint{},
	}, nil
}

// QueryLabels returns all labels
func (r *queryResolver) queryLabels(ctx context.Context) ([]string, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	return r.getLabels(ctx)
}

// QueryRelationshipTypes returns all relationship types
func (r *queryResolver) queryRelationshipTypes(ctx context.Context) ([]string, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	return r.getRelationshipTypes(ctx)
}

// QueryShortestPath finds a shortest path, including paths at maxDepth.
func (r *queryResolver) queryShortestPath(ctx context.Context, startNodeID string, endNodeID string, maxDepth *int, relationshipTypes []string) ([]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	depth := 10
	if maxDepth != nil {
		depth = *maxDepth
	}
	paths, err := r.queryPaths(ctx, startNodeID, endNodeID, depth, 1, relationshipTypes, true)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return []models.Node{}, nil
	}
	return paths[0], nil
}

// QueryAllPaths returns up to limit paths using the shared Cypher traversal owner.
func (r *queryResolver) queryAllPaths(ctx context.Context, startNodeID string, endNodeID string, maxDepth *int, limit *int) ([][]models.Node, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	depth, count := 5, 10
	if maxDepth != nil {
		depth = *maxDepth
	}
	if limit != nil {
		count = *limit
	}
	return r.queryPaths(ctx, startNodeID, endNodeID, depth, count, nil, false)
}

// QueryNeighborhood returns the neighborhood subgraph
func (r *queryResolver) queryNeighborhood(ctx context.Context, nodeID string, depth *int, relationshipTypes []string, labels []string, limit *int) (*models.Subgraph, error) {
	if err := r.authorizeDirectOperation(ctx, auth.PermRead); err != nil {
		return nil, err
	}

	maxDepth := 2
	if depth != nil {
		maxDepth = *depth
	}

	lim := 100
	if limit != nil {
		lim = *limit
	}

	visited := make(map[string]bool)
	seenEdges := make(map[string]bool)
	collectedNodes := make([]*models.Node, 0)
	collectedEdges := make([]*models.Relationship, 0)

	queue := []string{nodeID}

	for d := 0; d <= maxDepth && len(queue) > 0; d++ {
		nextQueue := []string{}

		for _, nid := range queue {
			if visited[nid] || len(collectedNodes) >= lim {
				continue
			}
			visited[nid] = true

			node, err := r.getNode(ctx, nid)
			if err != nil {
				continue
			}

			if len(labels) > 0 && nid != nodeID {
				hasLabel := false
				for _, reqLabel := range labels {
					for _, nodeLabel := range node.Labels {
						if nodeLabel == reqLabel {
							hasLabel = true
							break
						}
					}
					if hasLabel {
						break
					}
				}
				if !hasLabel {
					continue
				}
			}

			collectedNodes = append(collectedNodes, dbNodeToModel(node))

			edges, err := r.getEdgesForNode(ctx, nid)
			if err != nil {
				continue
			}

			for _, edge := range edges {
				if len(relationshipTypes) > 0 {
					found := false
					for _, t := range relationshipTypes {
						if edge.Type == t {
							found = true
							break
						}
					}
					if !found {
						continue
					}
				}

				if !seenEdges[edge.ID] {
					seenEdges[edge.ID] = true
					collectedEdges = append(collectedEdges, dbEdgeToModel(edge))
				}

				var neighborID string
				if edge.Source == nid {
					neighborID = edge.Target
				} else {
					neighborID = edge.Source
				}
				if !visited[neighborID] {
					nextQueue = append(nextQueue, neighborID)
				}
			}
		}
		queue = nextQueue
	}

	return &models.Subgraph{
		Nodes:         collectedNodes,
		Relationships: collectedEdges,
	}, nil
}
