package nornicdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	"github.com/orneryd/nornicdb/internal/typedrow"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/gpu"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// =============================================================================
// HTTP Server Interface Methods
// =============================================================================

// Stats returns database statistics.
type DBStats struct {
	NodeCount int64 `json:"node_count"`
	EdgeCount int64 `json:"edge_count"`
	// Removed TransactionCount - was never incremented (always 0)
	// NornicDB uses thread-safe maps with RWMutex, not ACID transactions
}

// Stats returns current database statistics.
func (db *DB) Stats(ctx context.Context) (DBStats, error) {
	stats := DBStats{}
	db.mu.RLock()
	st := db.storage
	db.mu.RUnlock()
	if st == nil {
		return stats, nil
	}
	nodeCount, err := st.NodeCount(ctx)
	if err != nil {
		return DBStats{}, err
	}
	edgeCount, err := st.EdgeCount(ctx)
	if err != nil {
		return DBStats{}, err
	}
	stats.NodeCount, stats.EdgeCount = nodeCount, edgeCount
	return stats, nil
}

// SetGPUManager sets the GPU manager for vector search acceleration.
// Uses interface{} to avoid circular import with gpu package.
// If clustering is already enabled (via feature flag), this upgrades it to use GPU.
func (db *DB) SetGPUManager(manager interface{}) {
	db.gpuManagerMu.Lock()
	db.gpuManager = manager
	db.gpuManagerMu.Unlock()

	gpuMgr, _ := manager.(*gpu.Manager)

	// Upgrade all cached per-database search services.
	db.searchServicesMu.RLock()
	for _, entry := range db.searchServices {
		if entry == nil || entry.svc == nil {
			continue
		}
		entry.svc.SetGPUManager(gpuMgr)

		if gpuMgr != nil && db.kmeansEnabled() && entry.svc.IsClusteringEnabled() {
			entry.svc.EnableClustering(gpuMgr, db.kmeansNumClusters())
		}
	}
	db.searchServicesMu.RUnlock()

	if gpuMgr != nil {
		fmt.Println("🚀 GPU acceleration enabled for search services (all databases)")
	}
}

// GetGPUManager returns the GPU manager if set.
// Returns interface{} - caller must type assert to *gpu.Manager.
func (db *DB) GetGPUManager() interface{} {
	db.gpuManagerMu.RLock()
	defer db.gpuManagerMu.RUnlock()
	return db.gpuManager
}

// TriggerSearchClustering runs k-means clustering on search embeddings.
// Call this after bulk data loading to enable cluster-accelerated search.
// Returns nil if clustering is not enabled or there are too few embeddings.
func (db *DB) TriggerSearchClustering() error {
	db.mu.RLock()
	closed := db.work.Closing()
	db.mu.RUnlock()
	if closed {
		return ErrClosed
	}

	if !db.kmeansEnabled() {
		return nil
	}

	ctx := db.LifetimeContext()
	db.runClusteringOnceAllDatabases(ctx)
	return nil
}

// startClusteringTimer starts a background timer that runs k-means clustering
// at a regular interval. This is preferred over trigger-based clustering which
// can cause performance issues when embeddings are created frequently.
// Runs immediately on startup, then every interval thereafter (skipping if no changes).
//
// Between ticks, a growth check every NORNICDB_KMEANS_GROWTH_CHECK_INTERVAL
// (default 10s) clusters a database whose vectors grew by
// NORNICDB_KMEANS_GROWTH_RATIO (default 0.2, 0 disables) since its last
// clustering and then stopped changing, so a bulk load is clustered once it
// finishes rather than up to an interval later.
func (db *DB) startClusteringTimer(interval time.Duration) {
	db.mu.Lock()
	if db.clusterTicker != nil || !db.work.Enter() {
		db.mu.Unlock()
		return
	}
	ticker := time.NewTicker(interval)
	db.clusterTicker = ticker
	db.mu.Unlock()

	go func(t *time.Ticker) {
		defer db.work.Leave()
		log.Printf("🔬 K-means clustering timer started (interval: %v)", interval)

		// Use buildCtx so clustering stops when DB is closed (e.g. SIGINT/SIGTERM).
		ctx := db.LifetimeContext()

		// Run immediately on startup
		db.runClusteringOnceAllDatabases(ctx)

		var growthC <-chan time.Time
		growthRatio := envutil.GetFloat("NORNICDB_KMEANS_GROWTH_RATIO", 0.2)
		if growthRatio > 0 {
			every := envutil.GetDuration("NORNICDB_KMEANS_GROWTH_CHECK_INTERVAL", 10*time.Second)
			if every <= 0 {
				every = 10 * time.Second
			}
			growth := time.NewTicker(every)
			defer growth.Stop()
			growthC = growth.C
		}

		// Then run on timer
		for {
			select {
			case <-db.work.Context().Done():
				log.Printf("🔬 K-means clustering timer stopped")
				return
			case <-t.C:
				db.runClusteringOnceAllDatabases(ctx)
			case <-growthC:
				db.runClusteringAllDatabases(ctx, clusteringGrowthDue(growthRatio), false)
			}
		}
	}(ticker)
}

// stopClusteringTimer stops the k-means clustering timer if running.
func (db *DB) stopClusteringTimer() {
	db.mu.Lock()
	ticker := db.clusterTicker
	db.clusterTicker = nil
	db.mu.Unlock()
	// The loop exits on the DB owner's cancellation; Close joins it.
	if ticker != nil {
		ticker.Stop()
	}
}

// SearchStats contains search service statistics.
type SearchStats struct {
	EmbeddingCount    int     `json:"embedding_count"`
	ClusteringEnabled bool    `json:"clustering_enabled"`
	IsClustered       bool    `json:"is_clustered"`
	NumClusters       int     `json:"num_clusters,omitempty"`
	AvgClusterSize    float64 `json:"avg_cluster_size,omitempty"`
	ClusterIterations int     `json:"cluster_iterations,omitempty"`
}

// GetSearchStats returns search service statistics including clustering info.
func (db *DB) GetSearchStats() *SearchStats {
	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	if err != nil || svc == nil {
		return nil
	}

	stats := &SearchStats{
		EmbeddingCount:    svc.EmbeddingCount(),
		ClusteringEnabled: svc.IsClusteringEnabled(),
	}

	if clusterStats := svc.ClusterStats(); clusterStats != nil {
		stats.IsClustered = clusterStats.Clustered
		stats.NumClusters = clusterStats.NumClusters
		stats.AvgClusterSize = clusterStats.AvgClusterSize
		stats.ClusterIterations = clusterStats.Iterations
	}

	return stats
}

// IsAsyncWritesEnabled returns true if async writes (eventual consistency) is enabled.
// When enabled, write operations return immediately and are flushed in the background.
// HTTP handlers should return 202 Accepted instead of 201 Created for writes.
func (db *DB) IsAsyncWritesEnabled() bool {
	// This storage setting is fixed at Open. HTTP response formatting
	// must not wait for backup validation or replacement.
	return db.config.Database.AsyncWritesEnabled
}

// CypherResult holds results from a Cypher query.
type CypherResult struct {
	Columns  []string               `json:"columns"`
	Rows     [][]interface{}        `json:"rows"`
	Metadata map[string]interface{} `json:"metadata,omitempty"`
}

// ExecuteCypher runs a Cypher query and returns structured results.
func (db *DB) ExecuteCypher(ctx context.Context, query string, params map[string]interface{}) (*CypherResult, error) {
	if db.work.Closing() {
		return nil, ErrClosed
	}
	executor := db.GetCypherExecutor()

	// Execute query through Cypher executor
	result, err := executor.Execute(ctx, query, params)
	if err != nil {
		return nil, err
	}

	return &CypherResult{
		Columns:  result.Columns,
		Rows:     result.Rows,
		Metadata: result.Metadata,
	}, nil
}

// TypedCypherResult holds typed query results.
type TypedCypherResult[T any] struct {
	Columns []string `json:"columns"`
	Rows    []T      `json:"rows"`
}

// ExecuteCypherTyped runs a Cypher query and decodes results into typed structs.
// Use qualified tags such as cypher:"a.originId" and cypher:"b.originId"
// when a projection contains two properties with the same name.
// Usage:
//
//	type Task struct {
//	    ID     string `cypher:"id"`
//	    Title  string `cypher:"title"`
//	    Status string `cypher:"status"`
//	}
//	result, err := ExecuteCypherTyped[Task](db, ctx, "MATCH (t:Task) RETURN t.id, t.title, t.status", nil)
func ExecuteCypherTyped[T any](db *DB, ctx context.Context, query string, params map[string]interface{}) (*TypedCypherResult[T], error) {
	raw, err := db.ExecuteCypher(ctx, query, params)
	if err != nil {
		return nil, err
	}

	rows := make([]T, 0, len(raw.Rows))
	for _, row := range raw.Rows {
		var decoded T
		if err := decodeRow(raw.Columns, row, &decoded); err != nil {
			return nil, localizedError(localization.NornicDBCoreCypherRowDecodeFailed(err), err)
		}
		rows = append(rows, decoded)
	}

	return &TypedCypherResult[T]{
		Columns: raw.Columns,
		Rows:    rows,
	}, nil
}

// First returns the first row or zero value if empty.
func (r *TypedCypherResult[T]) First() (T, bool) {
	if len(r.Rows) == 0 {
		var zero T
		return zero, false
	}
	return r.Rows[0], true
}

// decodeRow decodes a row into a typed struct using reflection.
func decodeRow(columns []string, values []interface{}, dest interface{}) error {
	destVal := reflect.ValueOf(dest)
	if destVal.Kind() != reflect.Ptr || destVal.IsNil() {
		return localizedError(localization.NornicDBCoreDecodeDestinationRequired(), nil)
	}

	destElem := destVal.Elem()
	destType := destElem.Type()

	// Handle map return (node as map)
	if len(values) == 1 {
		if m, ok := values[0].(map[string]interface{}); ok {
			// Check for nested properties
			if props, ok := m["properties"].(map[string]interface{}); ok {
				return decodeMapToStruct(props, destElem, destType)
			}
			return decodeMapToStruct(m, destElem, destType)
		}
	}

	if col, err := typedrow.Project(destElem, columns, values, strings.ToLower, assignValue); err != nil {
		return localizedError(localization.NornicDBCoreDecodeFieldFailed(col, err), err)
	}
	return nil
}

// decodeMapToStruct decodes a map into a struct
func decodeMapToStruct(m map[string]interface{}, destElem reflect.Value, destType reflect.Type) error {
	for i := 0; i < destType.NumField(); i++ {
		field := destType.Field(i)
		fieldVal := destElem.Field(i)

		if !fieldVal.CanSet() {
			continue
		}

		name := typedrow.FieldName(field, strings.ToLower)
		val, ok := m[name]
		if !ok {
			val, ok = m[strings.ToLower(name)]
		}
		if !ok {
			val, ok = m[field.Name]
		}
		if !ok {
			continue
		}

		if err := assignValue(fieldVal, val); err != nil {
			return localizedError(localization.NornicDBCoreDecodeFieldFailed(name, err), err)
		}
	}
	return nil
}

// assignValue assigns a value to a reflect.Value with type conversion
func assignValue(field reflect.Value, val interface{}) error {
	if val == nil {
		return nil
	}

	valReflect := reflect.ValueOf(val)

	// Direct assignment if types match
	if valReflect.Type().AssignableTo(field.Type()) {
		field.Set(valReflect)
		return nil
	}

	// Type conversion
	if valReflect.Type().ConvertibleTo(field.Type()) {
		field.Set(valReflect.Convert(field.Type()))
		return nil
	}

	switch field.Kind() {
	case reflect.String:
		field.SetString(fmt.Sprintf("%v", val))
		return nil
	case reflect.Bool:
		if b, ok := val.(bool); ok {
			field.SetBool(b)
			return nil
		}
	}

	return localizedError(localization.NornicDBCoreDecodeAssignmentFailed(val, field.Type()), nil)
}

// Node represents a graph node for HTTP API.
type Node struct {
	ID         string                 `json:"id"`
	Labels     []string               `json:"labels"`
	Properties map[string]interface{} `json:"properties"`
	CreatedAt  time.Time              `json:"created_at"`
}

// ListNodes returns nodes with optional label filter.
// Uses streaming iteration to avoid loading all nodes into memory.
func (db *DB) ListNodes(ctx context.Context, label string, limit, offset int) ([]*Node, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	var nodes []*Node
	count := 0

	err := storage.StreamNodesWithFallback(ctx, db.storage, 1000, func(n *storage.Node) error {
		// Filter by label if specified
		if label != "" {
			hasLabel := false
			for _, l := range n.Labels {
				if l == label {
					hasLabel = true
					break
				}
			}
			if !hasLabel {
				return nil // Skip, continue iteration
			}
		}

		// Handle offset
		if count < offset {
			count++
			return nil
		}

		// Handle limit - stop early when we have enough
		if len(nodes) >= limit {
			return storage.ErrIterationStopped
		}

		// Decrypt sensitive fields before returning
		decryptedProps := db.decryptProperties(n.Properties)

		nodes = append(nodes, &Node{
			ID:         string(n.ID),
			Labels:     n.Labels,
			Properties: decryptedProps,
			CreatedAt:  n.CreatedAt,
		})
		count++
		return nil
	})

	if err != nil && err != storage.ErrIterationStopped {
		return nil, err
	}

	return nodes, nil
}

// GetNode retrieves a node by ID.
func (db *DB) GetNode(ctx context.Context, id string) (*Node, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	n, err := db.storage.GetNode(ctx, storage.NodeID(id))
	if err != nil {
		return nil, ErrNotFound
	}

	// Decrypt sensitive fields after retrieval
	decryptedProps := db.decryptProperties(n.Properties)

	return &Node{
		ID:         string(n.ID),
		Labels:     n.Labels,
		Properties: decryptedProps,
		CreatedAt:  n.CreatedAt,
	}, nil
}

// CreateNode creates a new node.
func (db *DB) CreateNode(ctx context.Context, labels []string, properties map[string]interface{}) (*Node, error) {
	return db.createNode(ctx, generateID(), labels, properties, false)
}

// CreateNodeWithID creates a new node with caller-provided stable identity.
// It is useful for idempotent imports where retrying the same logical record
// must not create a duplicate physical node.
func (db *DB) CreateNodeWithID(ctx context.Context, id string, labels []string, properties map[string]interface{}) (*Node, error) {
	if strings.TrimSpace(id) == "" {
		return nil, localizedError(localization.NornicDBCoreNodeIDRequired(), nil)
	}
	return db.createNode(ctx, id, labels, properties, true)
}

func (db *DB) createNode(ctx context.Context, id string, labels []string, properties map[string]interface{}, rejectExisting bool) (*Node, error) {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	storageEngine := db.storage
	embedQueue := db.embedQueue
	db.mu.RUnlock()
	if rejectExisting {
		if _, err := storageEngine.GetNode(ctx, storage.NodeID(id)); err == nil {
			return nil, localizedError(localization.NornicDBCoreNodeAlreadyExists(id), nil)
		} else if !errors.Is(err, storage.ErrNotFound) {
			return nil, err
		}
	}

	now := time.Now()

	// Encrypt sensitive fields before storage (PHI/PII protection)
	encryptedProps := db.encryptProperties(properties)

	node := &storage.Node{
		ID:         storage.NodeID(id),
		Labels:     labels,
		Properties: encryptedProps,
		CreatedAt:  now,
	}

	actualID, err := storageEngine.CreateNode(ctx, node)
	if err != nil {
		return nil, err
	}

	// Always queue for async embedding generation (non-blocking trigger).
	if embedQueue != nil {
		embedQueue.Enqueue(string(actualID))
	}

	// Keep request-path read-your-write behavior for search by indexing immediately.
	// Storage event callbacks still provide eventual consistency for external writers.
	svc, svcErr := db.GetOrCreateSearchService(db.defaultDatabaseName(), storageEngine)
	if svcErr == nil && svc != nil {
		if indexErr := svc.RefreshNode(context.WithoutCancel(ctx), actualID); indexErr != nil && !db.shouldIgnoreSearchIndexingError(indexErr) {
			return nil, indexErr
		}
	}

	return &Node{
		ID:         id,
		Labels:     labels,
		Properties: properties,
		CreatedAt:  now,
	}, nil
}

// UpdateNode updates a node's properties.
func (db *DB) UpdateNode(ctx context.Context, id string, properties map[string]interface{}) (*Node, error) {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	storageEngine := db.storage
	embedQueue := db.embedQueue
	db.mu.RUnlock()

	n, err := storageEngine.GetNode(ctx, storage.NodeID(id))
	if err != nil {
		return nil, ErrNotFound
	}

	// The node keeps its managed embeddings when the update leaves its
	// embedding source (the properties and labels the embedding text policy
	// feeds) unchanged, and they're invalidated otherwise so the embed worker
	// regenerates them (#963). We intentionally do NOT touch NamedEmbeddings
	// here (those are user-provided, e.g., Qdrant points).
	before := *n
	before.Properties = make(map[string]interface{}, len(n.Properties))
	for k, v := range n.Properties {
		before.Properties[k] = v
	}

	// Encrypt sensitive fields before merging
	encryptedProps := db.encryptProperties(properties)

	// Merge properties (encrypted values replace existing)
	for k, v := range encryptedProps {
		n.Properties[k] = v
	}

	invalidateManagedEmbeddings := !storage.EmbeddingSourceMatches(&before, n, embeddingutil.TextPolicy(embeddingutil.EmbedTextOptionsFromConfig(db.config)))
	if invalidateManagedEmbeddings {
		embeddingutil.InvalidateManagedEmbeddings(n)
	}

	if err := storageEngine.UpdateNode(ctx, storage.NodeUpdateRequest{Before: &before, After: n}); err != nil {
		return nil, err
	}

	// Every committed body update can start a new attempt, even when its
	// embedding source is unchanged. The attempt owner compares revisions.
	if embedQueue != nil {
		embedQueue.Enqueue(string(n.ID))
	}

	// Keep search results immediately consistent after updates.
	svc, svcErr := db.GetOrCreateSearchService(db.defaultDatabaseName(), storageEngine)
	if svcErr == nil && svc != nil {
		if indexErr := svc.RefreshNode(context.WithoutCancel(ctx), n.ID); indexErr != nil && !db.shouldIgnoreSearchIndexingError(indexErr) {
			return nil, indexErr
		}
	}

	// Decrypt for return
	decryptedProps := db.decryptProperties(n.Properties)

	return &Node{
		ID:         string(n.ID),
		Labels:     n.Labels,
		Properties: decryptedProps,
		CreatedAt:  n.CreatedAt,
	}, nil
}

// DeleteNode deletes a node.
func (db *DB) DeleteNode(ctx context.Context, id string) error {
	return db.deleteNodeInDatabase(ctx, db.defaultDataScope(), id)
}

func (db *DB) defaultDataScope() DatabaseAndStorage {
	return DatabaseAndStorage{Name: db.defaultDatabaseName(), Storage: db.storage}
}

func (db *DB) deleteNodeInDatabase(ctx context.Context, target DatabaseAndStorage, id string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	storageEngine := target.Storage

	db.mu.RUnlock()

	if err := storageEngine.DeleteNode(ctx, storage.NodeID(id)); err != nil {
		return err
	}
	// With write-behind, the storage reports the deletion only once it is in the store.
	db.embeddingNodesGone(storage.QualifiedEntityID(storageEngine, id), false)
	// The refresh reads the deletion, and waits for any in-flight build to
	// finish so a stale scan cannot re-add the deleted node.
	if err := search.RefreshIndexes(ctx, dbRefreshScope{db: db, dbName: target.Name, storage: storageEngine}, search.RefreshRequest{Node: storage.NodeID(id)}); err != nil && !db.shouldIgnoreSearchIndexingError(err) {
		return err
	}
	return nil
}

// GraphEdge represents an edge for HTTP API.
type GraphEdge struct {
	ID         string                 `json:"id"`
	Source     string                 `json:"source"`
	Target     string                 `json:"target"`
	Type       string                 `json:"type"`
	Properties map[string]interface{} `json:"properties,omitempty"`
	CreatedAt  time.Time              `json:"created_at"`
}

// graphEdgeResult projects a detached stored relationship into the public Go
// result without changing its identity, properties or creation time.
func graphEdgeResult(edge *storage.Edge) *GraphEdge {
	return &GraphEdge{
		ID: string(edge.ID), Source: string(edge.StartNode), Target: string(edge.EndNode),
		Type: edge.Type, Properties: edge.Properties, CreatedAt: edge.CreatedAt,
	}
}

// ListEdges returns edges with optional type filter.
func (db *DB) ListEdges(ctx context.Context, relType string, limit, offset int) ([]*GraphEdge, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	allEdges, err := db.storage.AllEdges(ctx)
	if err != nil {
		return nil, err
	}

	var edges []*GraphEdge
	count := 0
	for _, e := range allEdges {
		// Filter by type if specified
		if relType != "" && e.Type != relType {
			continue
		}

		// Handle offset
		if count < offset {
			count++
			continue
		}

		// Handle limit
		if len(edges) >= limit {
			break
		}

		edges = append(edges, graphEdgeResult(e))
		count++
	}

	return edges, nil
}

// GetEdge retrieves an edge by ID.
func (db *DB) GetEdge(ctx context.Context, id string) (*GraphEdge, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	e, err := db.storage.GetEdge(ctx, storage.EdgeID(id))
	if err != nil {
		return nil, ErrNotFound
	}

	return graphEdgeResult(e), nil
}

// GetEdgesForNode returns all edges (both incoming and outgoing) for a given node.
// This is useful for graph traversal and relationship inspection.
func (db *DB) GetEdgesForNode(ctx context.Context, nodeID string) ([]*GraphEdge, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	if nodeID == "" {
		return nil, ErrInvalidID
	}

	storageNodeID := storage.NodeID(nodeID)
	outgoing, err := db.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: storageNodeID})
	if err != nil {
		return nil, err
	}
	incoming, err := db.storage.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: storageNodeID})
	if err != nil {
		return nil, err
	}
	// Publish no partial adjacency if either directional read fails. The
	// projection is shared with individual and listed relationship results.
	var edges []*GraphEdge
	for _, batch := range [][]*storage.Edge{outgoing, incoming} {
		for _, edge := range batch {
			edges = append(edges, graphEdgeResult(edge))
		}
	}

	return edges, nil
}

// CreateEdge creates a new edge.
func (db *DB) CreateEdge(ctx context.Context, source, target, edgeType string, properties map[string]interface{}) (*GraphEdge, error) {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return nil, ErrClosed
	}
	storageEngine := db.storage
	db.mu.RUnlock()

	// Verify nodes exist
	if _, err := storageEngine.GetNode(ctx, storage.NodeID(source)); err != nil {
		return nil, localizedError(localization.NornicDBCoreSourceNodeNotFound(), nil)
	}
	if _, err := storageEngine.GetNode(ctx, storage.NodeID(target)); err != nil {
		return nil, localizedError(localization.NornicDBCoreTargetNodeNotFound(), nil)
	}

	id := generateID()
	now := time.Now()

	edge := &storage.Edge{
		ID:         storage.EdgeID(id),
		StartNode:  storage.NodeID(source),
		EndNode:    storage.NodeID(target),
		Type:       edgeType,
		Properties: properties,
		CreatedAt:  now,
	}

	if err := storageEngine.CreateEdge(ctx, edge); err != nil {
		return nil, err
	}

	return &GraphEdge{
		ID:         id,
		Source:     source,
		Target:     target,
		Type:       edgeType,
		Properties: properties,
		CreatedAt:  now,
	}, nil
}

// DeleteEdge deletes an edge.
func (db *DB) DeleteEdge(ctx context.Context, id string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	storageEngine := db.storage
	db.mu.RUnlock()

	return storageEngine.DeleteEdge(ctx, storage.EdgeID(id))
}

// SearchResult holds a search result with score.
type SearchResult struct {
	// Node is the matching node; nil for a relationship search's result,
	// which sets Relationship instead (#1065).
	Node     *Node           `json:"node,omitempty"`
	GroupKey string          `json:"group_key,omitempty"`
	Phase    string          `json:"phase,omitempty"`
	Passages []*SearchResult `json:"passages,omitempty"`
	Matches  []any           `json:"matches,omitempty"` // what matched and where (search.SearchMatch.Value)
	Score    float64         `json:"score"`

	// RRF metadata (vector_rank/bm25_rank always emitted so clients see original
	// ranks even when Stage-2 reranking is applied; 0 = not in that result set)
	RRFScore   float64 `json:"rrf_score,omitempty"`
	VectorRank int     `json:"vector_rank"`
	BM25Rank   int     `json:"bm25_rank"`
	// RerankScore is the reranker's score, null when no reranker scored the result.
	RerankScore search.RerankScore `json:"rerank_score"`

	Relationship *SearchRelationship `json:"relationship,omitempty"`
}

// SearchRelationship is a relationship search's matching relationship: its
// ID, type, endpoints and properties (#1065).
type SearchRelationship struct {
	ID         string                 `json:"id"`
	Type       string                 `json:"type"`
	StartNode  string                 `json:"startNode"`
	EndNode    string                 `json:"endNode"`
	Properties map[string]interface{} `json:"properties"`
}

// MapSearchResponse converts search service responses into DB API result shapes.
func MapSearchResponse(response *search.SearchResponse) []*SearchResult {
	if response == nil || len(response.Results) == 0 {
		return []*SearchResult{}
	}

	out := make([]*SearchResult, len(response.Results))
	for i := range response.Results {
		out[i] = mapSingleSearchResult(response.Results[i])
	}
	return out
}

func mapSingleSearchResult(r search.SearchResult) *SearchResult {
	if rel := r.Relationship; rel != nil {
		return &SearchResult{
			Relationship: &SearchRelationship{
				ID:         string(rel.ID),
				Type:       rel.Type,
				StartNode:  string(rel.StartNode),
				EndNode:    string(rel.EndNode),
				Properties: rel.Properties,
			},
			Score:      r.Score,
			RRFScore:   r.RRFScore,
			VectorRank: r.VectorRank,
			BM25Rank:   r.BM25Rank,

			RerankScore: r.RerankScore,
		}
	}
	result := &SearchResult{
		Node: &Node{
			ID:         r.ID,
			Labels:     r.Labels,
			Properties: r.Properties,
		},
		Score:      r.Score,
		RRFScore:   r.RRFScore,
		VectorRank: r.VectorRank,
		BM25Rank:   r.BM25Rank,

		RerankScore: r.RerankScore,
	}
	result.GroupKey = r.GroupKey
	result.Phase = r.Phase
	if len(r.Matches) > 0 {
		result.Matches = search.SearchMatchValues(r.Matches)
	}
	if len(r.Passages) > 0 {
		result.Passages = make([]*SearchResult, len(r.Passages))
		for index := range r.Passages {
			passage := r.Passages[index]
			result.Passages[index] = mapSingleSearchResult(passage)
		}
	}
	return result
}

// Search performs full-text BM25 search.
// For hybrid vector+text search, use HybridSearch with pre-computed query embedding.
func (db *DB) Search(ctx context.Context, query string, labels []string, limit int) ([]*SearchResult, error) {
	return db.SearchDatabase(ctx, db.defaultDatabaseName(), db.storage, query, labels, limit)
}

// SearchDatabase is Search over one database: database names it and engine
// is its storage (the caller has resolved and authorized both).
func (db *DB) SearchDatabase(ctx context.Context, database string, engine storage.Engine, query string, labels []string, limit int) ([]*SearchResult, error) {
	ctx, finish, err := db.beginProviderUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()

	svc, err := db.GetOrCreateSearchService(database, engine)
	if err != nil || svc == nil {
		return nil, localizedError(localization.NornicDBCoreSearchServiceNotInitialized(), err)
	}

	// Get adaptive search options based on query
	opts := search.GetAdaptiveRRFConfig(query)
	opts.Limit = limit
	if len(labels) > 0 {
		opts.Types = labels
	}

	// Full-text search only (no embedding generation)
	// For hybrid search, call VectorSearch with a pre-computed embedding
	response, err := db.searchAfterInitialBuild(ctx, func() (*search.SearchResponse, error) {
		return svc.Search(ctx, query, nil, opts)
	})
	if err != nil {
		return nil, err
	}

	return MapSearchResponse(response), nil
}

// HybridSearch performs RRF hybrid search combining vector similarity and BM25 full-text.
// The queryEmbedding should be pre-computed by the caller.
// This is the primary search method for semantic search with ranking fusion.
func (db *DB) HybridSearch(ctx context.Context, query string, queryEmbedding []float32, labels []string, limit int) ([]*SearchResult, error) {
	opts := search.GetAdaptiveRRFConfig(query)
	opts.Limit = limit
	if len(labels) > 0 {
		opts.Types = labels
	}
	return db.HybridSearchWithOptions(ctx, query, queryEmbedding, opts)
}

// HybridSearchWithOptions performs hybrid search using caller-supplied search options.
// It is intended for callers that need reproducible retrieval settings, such as
// offline benchmark runners.
func (db *DB) HybridSearchWithOptions(ctx context.Context, query string, queryEmbedding []float32, opts *search.SearchOptions) ([]*SearchResult, error) {
	ctx, finish, err := db.beginProviderUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()

	svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
	if err != nil || svc == nil {
		return nil, localizedError(localization.NornicDBCoreSearchServiceNotInitialized(), err)
	}

	if opts == nil {
		opts = search.GetAdaptiveRRFConfig(query)
	}

	// Execute RRF hybrid search with the caller's pre-computed embedding
	response, err := db.searchAfterInitialBuild(ctx, func() (*search.SearchResponse, error) {
		return svc.Search(ctx, query, queryEmbedding, opts)
	})
	if err != nil {
		return nil, err
	}

	return MapSearchResponse(response), nil
}

// FindSimilar finds nodes similar to a given node by embedding.
func (db *DB) FindSimilar(ctx context.Context, nodeID string, limit int) ([]*SearchResult, error) {
	return db.FindSimilarInDatabase(ctx, db.storage, nodeID, limit)
}

// FindSimilarInDatabase is FindSimilar over one database's storage, engine
// (the caller has resolved and authorized it).
func (db *DB) FindSimilarInDatabase(ctx context.Context, engine storage.Engine, nodeID string, limit int) ([]*SearchResult, error) {
	ctx, finish, err := db.beginProviderUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	if limit <= 0 {
		return nil, localizedError(localization.NornicDBCoreFindSimilarLimitInvalid(), nil)
	}

	ctx, projection, releaseProjection := storage.BeginQueryResultProjectionContext(ctx, engine)
	defer releaseProjection()

	// Get target node
	target, err := engine.GetNode(ctx, storage.NodeID(nodeID))
	if err != nil {
		return nil, ErrNotFound
	}

	if len(target.ChunkEmbeddings) == 0 || len(target.ChunkEmbeddings[0]) == 0 {
		return nil, localizedError(localization.NornicDBCoreNodeEmbeddingMissing(), nil)
	}

	// Find similar by embedding using streaming iteration
	type scored struct {
		node  *storage.Node
		score float64
	}
	var results []scored

	err = storage.StreamNodesWithFallback(ctx, engine, 1000, func(n *storage.Node) error {
		// Skip self and nodes without embeddings
		if string(n.ID) == nodeID || len(n.ChunkEmbeddings) == 0 || len(n.ChunkEmbeddings[0]) == 0 {
			return nil
		}

		// Use first chunk embedding for similarity (both nodes should have at least one chunk)
		sim := vector.CosineSimilarity(target.ChunkEmbeddings[0], n.ChunkEmbeddings[0])

		// Maintain top-k results
		if len(results) < limit {
			results = append(results, scored{node: n, score: sim})
			if len(results) == limit {
				sort.Slice(results, func(i, j int) bool {
					return results[i].score > results[j].score
				})
			}
		} else if sim > results[limit-1].score {
			results[limit-1] = scored{node: n, score: sim}
			sort.Slice(results, func(i, j int) bool {
				return results[i].score > results[j].score
			})
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	// Final sort
	sort.Slice(results, func(i, j int) bool {
		return results[i].score > results[j].score
	})

	searchResults := make([]*SearchResult, len(results))
	for i, r := range results {
		searchResults[i] = &SearchResult{
			Node: &Node{
				ID:         string(r.node.ID),
				Labels:     r.node.Labels,
				Properties: projection.NodeProperties(r.node),
				CreatedAt:  r.node.CreatedAt,
			},
			Score: r.score,
		}
	}

	return searchResults, nil
}

// GetLabels returns all distinct node labels.
// Uses streaming iteration to avoid loading all nodes into memory.
func (db *DB) GetLabels(ctx context.Context) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	// Use streaming helper for memory efficiency
	labels, err := storage.CollectLabels(ctx, db.storage)
	if err != nil {
		return nil, err
	}

	sort.Strings(labels)
	return labels, nil
}

// GetRelationshipTypes returns all distinct edge types.
// Uses streaming iteration to avoid loading all edges into memory.
func (db *DB) GetRelationshipTypes(ctx context.Context) ([]string, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	// Use streaming helper for memory efficiency
	types, err := storage.CollectEdgeTypes(ctx, db.storage)
	if err != nil {
		return nil, err
	}

	sort.Strings(types)

	return types, nil
}

// IndexInfo holds index metadata.
type IndexInfo struct {
	Name     string `json:"name"`
	Label    string `json:"label"`
	Property string `json:"property"`
	Type     string `json:"type"` // btree, fulltext, vector
}

// toStringValue safely converts interface{} to string
func toStringValue(v interface{}) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprintf("%v", v)
}

// GetIndexes returns all indexes from the storage schema manager.
func (db *DB) GetIndexes(ctx context.Context) ([]*IndexInfo, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	schema, err := storage.ReadSchema(ctx, db.storage)
	if err != nil {
		return nil, err
	}
	if schema == nil {
		return []*IndexInfo{}, nil
	}

	// Get all indexes from schema manager
	rawIndexes := schema.GetIndexes()
	result := make([]*IndexInfo, 0, len(rawIndexes))

	for _, idx := range rawIndexes {
		if m, ok := idx.(map[string]interface{}); ok {
			info := &IndexInfo{
				Name:  toStringValue(m["name"]),
				Label: toStringValue(m["label"]),
				Type:  strings.ToLower(toStringValue(m["type"])),
			}
			// Handle single property or first property from array
			if prop, ok := m["property"].(string); ok {
				info.Property = prop
			} else if props, ok := m["properties"].([]string); ok && len(props) > 0 {
				info.Property = props[0]
			}
			result = append(result, info)
		}
	}

	return result, nil
}

// CreateIndex creates a new index on a label/property combination.
// Supported types: "property", "btree", "fulltext", "vector", "range"
//
// The property and btree types declare the index through the canonical Cypher
// DDL owner (CREATE INDEX), the same statement a client writes. The
// declaration and its fill from the stored nodes are staged in one schema
// transaction and published together at commit, so an equality read that
// overlaps CreateIndex, and every read after it returns, sees the complete
// population: the index is either absent (the read scans the label) or filled.
// Every name is emitted with cyphertext.PrintIdentifier, so a label or
// property that is not a plain identifier (a dot, comma, backtick or Unicode)
// keeps its identity.
//
// The statement is CREATE INDEX ... IF NOT EXISTS, the canonical duplicate
// rule: an index that already has this name, or an equivalent index under
// another name, is left as it is and the call succeeds.
func (db *DB) CreateIndex(ctx context.Context, label, property, indexType string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	storageEngine := db.storage
	config := db.config
	db.mu.RUnlock()

	schema := storageEngine.GetSchema()
	if schema == nil {
		return localizedError(localization.NornicDBCoreSchemaManagerNotInitialized(), nil)
	}

	indexName := fmt.Sprintf("idx_%s_%s", label, property)

	switch strings.ToLower(indexType) {
	case "property", "btree":
		statement := "CREATE INDEX " + cyphertext.PrintIdentifier(indexName, nil, cyphertext.RawSource) +
			" IF NOT EXISTS FOR (n:" + cyphertext.PrintIdentifier(label, nil, cyphertext.RawSource) +
			") ON (n." + cyphertext.PrintIdentifier(property, nil, cyphertext.RawSource) + ")"
		_, err := db.ExecuteCypher(ctx, statement, nil)
		return err
	case "fulltext":
		return schema.AddFulltextIndex(indexName, []string{label}, []string{property}, storage.ConstraintEntityNode)
	case "vector":
		// Declared through the canonical Cypher DDL owner too, so the index is
		// published like a client's CREATE VECTOR INDEX: its vector space is
		// registered and search catches up with queued writes before it serves.
		// Use configured embedding dimensions instead of hardcoded value
		dims := 1024
		if config != nil {
			dims = config.Memory.EmbeddingDimensions
		}
		statement := "CREATE VECTOR INDEX " + cyphertext.PrintIdentifier(indexName, nil, cyphertext.RawSource) +
			" IF NOT EXISTS FOR (n:" + cyphertext.PrintIdentifier(label, nil, cyphertext.RawSource) +
			") ON (n." + cyphertext.PrintIdentifier(property, nil, cyphertext.RawSource) + ")" +
			" OPTIONS {indexConfig: {`vector.similarity_function`: 'cosine'"
		if dims > 0 {
			statement += ", `vector.dimensions`: " + strconv.Itoa(dims)
		}
		statement += "}}"
		_, err := db.ExecuteCypher(ctx, statement, nil)
		return err
	case "range":
		return schema.AddRangeIndex(indexName, label, property)
	default:
		return localizedError(localization.NornicDBCoreIndexTypeUnsupported(indexType), nil)
	}
}

// BackupableEngine is an interface for engines that support backup.
type BackupableEngine interface {
	Backup(path string) error
}

// RestorableEngine is implemented by engines that can load their native
// streaming backup format without materializing the graph in memory.
type RestorableEngine interface {
	Restore(path string) error
}

func (db *DB) rebuildTemporalIndexesNoLock(ctx context.Context) error {
	if maint, ok := db.baseStorage.(storage.TemporalMaintenanceEngine); ok {
		return maint.RebuildTemporalIndexes(ctx)
	}
	return nil
}

// RebuildTemporalIndexes rebuilds temporal history/current indexes from stored nodes.
func (db *DB) RebuildTemporalIndexes(ctx context.Context) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}
	return db.rebuildTemporalIndexesNoLock(ctx)
}

// PruneTemporalHistory prunes older closed temporal versions according to opts.
func (db *DB) PruneTemporalHistory(ctx context.Context, opts storage.TemporalPruneOptions) (int64, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return 0, ErrClosed
	}
	if maint, ok := db.baseStorage.(storage.TemporalMaintenanceEngine); ok {
		return maint.PruneTemporalHistory(ctx, opts)
	}
	return 0, nil
}

// RebuildMVCCHeads rebuilds MVCC current-head state from stored MVCC history and current records.
func (db *DB) RebuildMVCCHeads(ctx context.Context) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}
	if maint, ok := db.baseStorage.(storage.MVCCMaintenanceEngine); ok {
		return maint.RebuildMVCCHeads(ctx)
	}
	return nil
}

// PruneMVCCVersions prunes older MVCC versions according to opts.
func (db *DB) PruneMVCCVersions(ctx context.Context, opts storage.MVCCPruneOptions) (int64, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return 0, ErrClosed
	}
	if maint, ok := db.baseStorage.(storage.MVCCMaintenanceEngine); ok {
		return maint.PruneMVCCVersions(ctx, opts)
	}
	return 0, nil
}

// LifecycleStatus returns MVCC lifecycle status for the current database.
func (db *DB) LifecycleStatus() (map[string]interface{}, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}
	return storage.ReadLifecycleStatus(db.baseStorage)
}

// TriggerLifecyclePrune triggers an immediate MVCC lifecycle prune.
func (db *DB) TriggerLifecyclePrune(ctx context.Context) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}
	if lce, ok := db.baseStorage.(interface{ TriggerPruneNow(context.Context) error }); ok {
		return lce.TriggerPruneNow(ctx)
	}
	return nil
}

// PauseLifecycle pauses the MVCC lifecycle manager.
func (db *DB) PauseLifecycle() error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}
	return storage.PauseLifecycleChecked(db.baseStorage)
}

// ResumeLifecycle resumes the MVCC lifecycle manager.
func (db *DB) ResumeLifecycle() error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}
	return storage.ResumeLifecycleChecked(db.baseStorage)
}

// NativeBackupWriteKey returns a copy of the independent key when encrypted
// native backup publication is enabled. The DB's startup settings are immutable.
func (db *DB) NativeBackupWriteKey() []byte {
	if db.config == nil || db.config.Database.BackupEncryptionSuite == "" {
		return nil
	}
	return append([]byte(nil), db.config.Database.BackupEncryptionKey...)
}

// Backup creates a database backup to the specified path.
// For BadgerDB, this creates a streaming backup that is consistent and portable.
// For in-memory databases, it exports all data as JSON.
func (db *DB) Backup(ctx context.Context, path string) error {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return ErrClosed
	}

	if key := db.NativeBackupWriteKey(); len(key) != 0 {
		stream, ok := db.baseStorage.(storage.NativeBackupStreamer)
		if !ok {
			return fmt.Errorf("encrypted backup requires native streaming: %w", storage.ErrNotImplemented)
		}
		return storage.WriteNativeDatabaseBackupWithKey(ctx, path, stream, key)
	}

	// Check if storage engine supports backup
	if backupable, ok := db.storage.(BackupableEngine); ok {
		if err := backupable.Backup(path); err == nil {
			return nil
		} else if !errors.Is(err, storage.ErrNotImplemented) {
			return err
		}
	}

	// Fallback: Export as JSON for non-backupable engines (memory). A backup
	// holds every stored entity, those the visibility layer hides included.
	nodes, err := storage.CollectStoredNodes(ctx, db.storage)
	if err != nil {
		return localizedError(localization.NornicDBCoreBackupNodesReadFailed(err), err)
	}

	edges, err := storage.CollectStoredEdges(ctx, db.storage)
	if err != nil {
		return localizedError(localization.NornicDBCoreBackupEdgesReadFailed(err), err)
	}

	backup := map[string]interface{}{
		"version":    "2.0", // Exact PropertyJSON numbers, including whole FLOATs and -0.
		"created_at": time.Now().Format(time.RFC3339),
		"nodes":      nodes,
		"edges":      edges,
	}

	data, err := valueconvert.PropertyJSON.MarshalIndent(backup, "", "  ")
	if err != nil {
		return localizedError(localization.NornicDBCoreBackupMarshalFailed(err), err)
	}

	if err := security.WriteRootedFile(path, data, 0o600); err != nil {
		return localizedError(localization.NornicDBCoreBackupWriteFailed(err), err)
	}

	return nil
}

// restoreEmbeddingDrainTimeout bounds how long Restore waits for the nodes the
// embedding worker is embedding when it starts.
const restoreEmbeddingDrainTimeout = 30 * time.Second

// Restore restores a native streaming backup, or a legacy JSON backup when
// the current engine does not provide native restore support. The embedding
// worker is held for the duration, so it neither reads nor drops pending
// nodes of a store being replaced, and scans the restored store afterwards.
// A pause of automatic embedding, or its absence, stays as it was before.
//
// Example:
//
//	err := db.Restore(ctx, "backup-20241201.json")
func (db *DB) Restore(ctx context.Context, path string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	restorable, supportsNativeRestore := db.storage.(RestorableEngine)
	embedQueue := db.embedQueue
	db.mu.RUnlock()

	// Hold the embedding worker before taking db.mu: a node it is finishing
	// may need the lock, and the hold waits for those (#1020).
	if embedQueue != nil {
		release := embedQueue.holdForRestore(restoreEmbeddingDrainTimeout)
		defer release()
	}

	if supportsNativeRestore {
		isJSON, err := isJSONBackupFile(path)
		if err != nil {
			return localizedError(localization.NornicDBCoreBackupReadFailed(err), err)
		}
		if !isJSON {
			replaced := false
			err = db.withRestoreWriteLock(func() error {
				// A pause or resume waits meanwhile, or it could reach the replaced store only.
				db.embeddingPause.change.Lock()
				defer db.embeddingPause.change.Unlock()
				// Rebuilds need physical reads, but queries cannot safely use
				// incomplete temporal indexes or MVCC heads.
				engine, _ := storage.UnwrapEngine(db.baseStorage).(*storage.BadgerEngine)
				if engine != nil {
					resume, err := engine.GuardNativeRestore(func() error {
						status := inspectRecoveryStatus(db.config.Database.DataDir)
						status.Phase = RecoveryPhaseNativeRestore
						return writeRecoveryManifest(status.SourceDataDir, status)
					})
					if err != nil {
						return err
					}
					defer resume()
				}
				// Capture the old store's boundary before replacing it. Commands
				// accepted after this point must remain eligible for crash replay.
				var restoreWALFloor uint64
				if db.wal != nil {
					var err error
					if restoreWALFloor, err = db.wal.NativeRestoreBoundary(); err != nil {
						return fmt.Errorf("find the end of the journal before a native restore: %w", err)
					}
				}
				if err := restorable.Restore(path); err != nil {
					if errors.Is(err, storage.ErrNotImplemented) {
						return err
					}
					return localizedError(localization.NornicDBCoreBackupParseFailed(err), err)
				}
				replaced = true
				// The replacement has committed. A disconnected request must not
				// interrupt the derived state needed to serve the restored store.
				settleCtx := db.LifetimeContext()
				if db.config != nil && db.config.Database.DataDir != "" {
					marker := filepath.Join(db.config.Database.DataDir, nativeRestoreMarker)
					boundary := nativeRestoreBoundary{RestoredAt: time.Now().UTC(), WALSequence: restoreWALFloor}
					data, err := valueconvert.PropertyJSON.Marshal(boundary)
					if err != nil {
						return fmt.Errorf("encode native restore recovery boundary: %w", err)
					}
					file, err := security.CreateRootedFile(marker, 0o600)
					if err == nil {
						_, writeErr := file.Write(data)
						err = errors.Join(writeErr, file.Sync(), file.Close(), storage.SyncDir(db.config.Database.DataDir))
					}
					if err != nil {
						return fmt.Errorf("record native restore recovery boundary: %w", err)
					}
					if db.wal != nil {
						db.wal.RecordNativeRestore(storage.NativeRestore{Through: restoreWALFloor})
					}
				}
				if err := db.rebuildTemporalIndexesNoLock(settleCtx); err != nil {
					return localizedError(localization.NornicDBCoreRestoreTemporalIndexesFailed(err), err)
				}
				if maint, ok := db.baseStorage.(storage.MVCCMaintenanceEngine); ok {
					if err := maint.RebuildMVCCHeads(settleCtx); err != nil {
						return localizedError(localization.NornicDBCoreRestoreMVCCHeadsFailed(err), err)
					}
				}
				if err := db.reloadChangeCaptureAfterRestore(settleCtx); err != nil {
					return err
				}
				// The backup holds the system database too, with the pause of its time. The
				// live one is stored before the restore counts as finished, so no start in
				// between takes over that of the backup.
				if err := db.keepEmbeddingPauseLocked(settleCtx); err != nil {
					return err
				}
				if engine != nil && db.config.Database.DataDir != "" {
					if err := errors.Join(engine.FlushWriteBehind(settleCtx), engine.Sync()); err != nil {
						return fmt.Errorf("sync native restore: %w", err)
					}
					return clearRecoveryIntent(db.config.Database.DataDir)
				}
				return nil
			})
			if replaced && embedQueue != nil {
				embedQueue.storeReplaced(db.nodesIn(db.storage)) // the one that restorable is
			}
			if errors.Is(err, storage.ErrNotImplemented) {
				goto legacyJSONRestore
			}
			if err != nil {
				return err
			}
			db.restartSearchAfterRestore()
			return nil
		}
	}

legacyJSONRestore:
	// Read backup file
	data, err := os.ReadFile(path)
	if err != nil {
		return localizedError(localization.NornicDBCoreBackupReadFailed(err), err)
	}

	// Parse backup
	var backup struct {
		Version   string          `json:"version"`
		CreatedAt string          `json:"created_at"`
		Nodes     []*storage.Node `json:"nodes"`
		Edges     []*storage.Edge `json:"edges"`
	}

	if err := valueconvert.PropertyJSON.Unmarshal(data, &backup); err != nil {
		return localizedError(localization.NornicDBCoreBackupParseFailed(err), err)
	}

	// A JSON backup is written into the default database. The pause is in the system database,
	// so it stays as it is, as long as the default database is not system itself.
	err = db.withRestoreWriteLock(func() error {
		// Restore nodes
		for _, node := range backup.Nodes {
			_, err := db.storage.CreateNode(ctx, node)
			if err != nil {
				// Try update if node exists
				if updateErr := db.storage.UpdateNode(ctx, storage.NodeUpdateRequest{After: node}); updateErr != nil {
					return localizedError(localization.NornicDBCoreRestoreNodeFailed(string(node.ID), err), err)
				}
			}
		}
		// Restore edges
		for _, edge := range backup.Edges {
			if err := db.storage.CreateEdge(ctx, edge); err != nil {
				// Try update if edge exists
				if updateErr := db.storage.UpdateEdge(ctx, storage.EdgeUpdateRequest{After: edge}); updateErr != nil {
					return localizedError(localization.NornicDBCoreRestoreEdgeFailed(string(edge.ID), err), err)
				}
			}
		}
		settleCtx := db.LifetimeContext()
		if err := db.rebuildTemporalIndexesNoLock(settleCtx); err != nil {
			return localizedError(localization.NornicDBCoreRestoreTemporalIndexesFailed(err), err)
		}
		if maint, ok := db.baseStorage.(storage.MVCCMaintenanceEngine); ok {
			if err := maint.RebuildMVCCHeads(settleCtx); err != nil {
				return localizedError(localization.NornicDBCoreRestoreMVCCHeadsFailed(err), err)
			}
		}
		return db.reloadChangeCaptureAfterRestore(settleCtx)
	})
	if err != nil {
		return err
	}

	db.restartSearchAfterRestore()
	return nil
}

// withRestoreWriteLock owns the database admission across both native and
// legacy restore paths, including a panic from a storage implementation.
func (db *DB) withRestoreWriteLock(restore func() error) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.work.Closing() {
		return ErrClosed
	}
	return restore()
}

func (db *DB) reloadChangeCaptureAfterRestore(ctx context.Context) error {
	if err := multidb.LoadChangeCaptureModes(ctx, db.baseStorage, "system"); err != nil {
		return fmt.Errorf("load restored database change-capture modes: %w", err)
	}
	return nil
}

func isJSONBackupFile(path string) (bool, error) {
	file, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer file.Close()

	buffer := make([]byte, 4096)
	read, err := io.ReadFull(file, buffer)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return false, err
	}
	// Badger's native backup starts with an eight-byte little-endian frame
	// length. The low byte can equal '{' or '[', so check its framing before
	// interpreting the same bytes as legacy JSON.
	if read >= 8 {
		info, err := file.Stat()
		if err != nil {
			return false, err
		}
		frameLength := binary.LittleEndian.Uint64(buffer[:8])
		if info.Size() >= 8 && frameLength > 0 && frameLength <= uint64(info.Size()-8) {
			return false, nil
		}
	}
	trimmed := bytes.TrimSpace(buffer[:read])
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return false, nil
	}
	// A native Badger stream begins with an eight-byte binary record length.
	// Its low byte can be a JSON opening delimiter, but a literal NUL in
	// that prefix cannot occur in valid JSON text.
	if bytes.IndexByte(trimmed[:min(len(trimmed), 8)], 0) >= 0 {
		return false, nil
	}
	return true, nil
}

func (db *DB) restartSearchAfterRestore() {
	// Restart search indexing after releasing the DB write lock; starting the
	// background search build while Restore still holds db.mu deadlocks via
	// startBackgroundTask's read lock. A restore replaces every database, so
	// every database's search state goes, loaded or only persisted, including
	// any service created while storage was being replaced; the default one is
	// rebuilt now, the others when next used. Consumers resolve the service on
	// each use, so the default Cypher executor uses the rebuilt one.
	db.invalidateSearchState(func(string) bool { return true }, true)
	dbName := db.defaultDatabaseName()
	if svc, err := db.GetOrCreateSearchService(dbName, db.storage); err == nil && svc != nil {
		db.searchServicesMu.RLock()
		entry := db.searchServices[dbName]
		db.searchServicesMu.RUnlock()
		if entry != nil {
			ctx := db.LifetimeContext()
			db.startSearchIndexBuild(entry, ctx)
		}
	} else if err != nil {
		log.Printf("⚠️  Warning: failed to restart search indexing after restore: %v", err)
	}
}

// ExportUserData exports matching data in the default database.
// Uses streaming iteration to avoid loading all nodes into memory.
// Supports "json" (default) and "csv" formats.
func (db *DB) ExportUserData(ctx context.Context, userID, format string) ([]byte, error) {
	return db.ExportUserDataInDatabase(ctx, db.defaultDataScope(), userID, format)
}

// ExportUserDataInDatabase applies the subject policy to one authorized database.
func (db *DB) ExportUserDataInDatabase(ctx context.Context, target DatabaseAndStorage, userID, format string) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()

	if db.work.Closing() {
		return nil, ErrClosed
	}

	// Collect user data using streaming
	var userData []map[string]interface{}
	err := storage.StreamStoredNodes(ctx, target.Storage, storage.StreamNodesOptions{WithEmbeddings: true}, func(n *storage.Node) error {
		if db.nodeMatchesSubject(n, userID) {
			userData = append(userData, map[string]interface{}{
				"id":         string(n.ID),
				"labels":     n.Labels,
				"properties": n.Properties,
				"created_at": n.CreatedAt,
			})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	// Format output
	if format == "csv" {
		return db.exportUserDataCSV(userData)
	}

	// Default to JSON
	return valueconvert.PropertyJSON.Marshal(map[string]interface{}{
		"user_id":     userID,
		"data":        userData,
		"exported_at": time.Now(),
		"database":    target.Name,
	})
}

// exportUserDataCSV converts user data to CSV format.
func (db *DB) exportUserDataCSV(userData []map[string]interface{}) ([]byte, error) {
	var buf bytes.Buffer

	// Collect all unique property keys across all nodes
	propertyKeys := make(map[string]bool)
	for _, data := range userData {
		if props, ok := data["properties"].(map[string]interface{}); ok {
			for k := range props {
				propertyKeys[k] = true
			}
		}
	}

	// Sort property keys for consistent output
	sortedKeys := make([]string, 0, len(propertyKeys))
	for k := range propertyKeys {
		sortedKeys = append(sortedKeys, k)
	}
	sort.Strings(sortedKeys)

	// Write CSV header
	headers := []string{"id", "labels", "created_at"}
	headers = append(headers, sortedKeys...)
	buf.WriteString(strings.Join(headers, ","))
	buf.WriteByte('\n')

	// Write data rows
	for _, data := range userData {
		row := make([]string, len(headers))

		// ID
		row[0] = escapeCSV(toStringValue(data["id"]))

		// Labels
		if labels, ok := data["labels"].([]string); ok {
			row[1] = escapeCSV(strings.Join(labels, ";"))
		} else {
			row[1] = ""
		}

		// Created at
		if createdAt, ok := data["created_at"].(time.Time); ok {
			row[2] = escapeCSV(createdAt.Format(time.RFC3339))
		} else {
			row[2] = ""
		}

		// Properties
		if props, ok := data["properties"].(map[string]interface{}); ok {
			for i, key := range sortedKeys {
				if val, exists := props[key]; exists {
					row[3+i] = escapeCSV(toStringValue(val))
				} else {
					row[3+i] = ""
				}
			}
		}

		buf.WriteString(strings.Join(row, ","))
		buf.WriteByte('\n')
	}

	return buf.Bytes(), nil
}

// escapeCSV escapes a string for CSV output
func escapeCSV(s string) string {
	needsQuote := strings.ContainsAny(s, ",\"\n\r")
	if !needsQuote {
		return s
	}
	// Escape double quotes by doubling them
	escaped := strings.ReplaceAll(s, "\"", "\"\"")
	return "\"" + escaped + "\""
}

// DeleteUserData deletes matching data in the default database.
// Uses streaming iteration to avoid loading all nodes into memory.
func (db *DB) DeleteUserData(ctx context.Context, userID string) error {
	return db.DeleteUserDataInDatabase(ctx, db.defaultDataScope(), userID)
}

// DeleteUserDataInDatabase applies the subject policy to one authorized database.
func (db *DB) DeleteUserDataInDatabase(ctx context.Context, target DatabaseAndStorage, userID string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	storageEngine := target.Storage
	db.mu.RUnlock()

	// Collect IDs to delete first (can't delete while iterating)
	var toDelete []storage.NodeID
	err := storage.StreamStoredNodes(ctx, storageEngine, storage.StreamNodesOptions{WithEmbeddings: true}, func(n *storage.Node) error {
		if db.nodeMatchesSubject(n, userID) {
			toDelete = append(toDelete, n.ID)
		}
		return nil
	})
	if err != nil {
		return err
	}

	// Now delete the collected nodes
	for _, id := range toDelete {
		if err := db.deleteNodeInDatabase(ctx, target, string(id)); err != nil {
			return err
		}
	}

	return nil
}

// AnonymizeUserData anonymizes matching data in the default database.
// Uses streaming iteration to avoid loading all nodes into memory.
func (db *DB) AnonymizeUserData(ctx context.Context, userID string) error {
	return db.AnonymizeUserDataInDatabase(ctx, db.defaultDataScope(), userID)
}

// AnonymizeUserDataInDatabase applies the subject policy to one authorized database.
func (db *DB) AnonymizeUserDataInDatabase(ctx context.Context, target DatabaseAndStorage, userID string) error {
	db.mu.RLock()
	if db.work.Closing() {
		db.mu.RUnlock()
		return ErrClosed
	}
	storageEngine := target.Storage
	embedQueue := db.embedQueue
	db.mu.RUnlock()

	anonymousID := generateID()

	// Collect nodes to update (can't update while streaming in some engines)
	// We must make copies since other goroutines might be iterating over these nodes
	var toUpdate []storage.NodeUpdateRequest
	err := storage.StreamStoredNodes(ctx, storageEngine, storage.StreamNodesOptions{WithEmbeddings: true}, func(n *storage.Node) error {
		if db.nodeMatchesSubject(n, userID) {
			toUpdate = append(toUpdate, storage.NodeUpdateRequest{Before: n, After: db.anonymizedNodeCopy(n, anonymousID)})
		}
		return nil
	})
	if err != nil {
		return err
	}

	// Now update the collected nodes
	for _, request := range toUpdate {
		if err := storageEngine.UpdateNode(ctx, request); err != nil {
			return err
		}
		if err := search.RefreshIndexes(ctx, dbRefreshScope{db: db, dbName: target.Name, storage: storageEngine}, search.RefreshRequest{Node: request.After.ID}); err != nil && !db.shouldIgnoreSearchIndexingError(err) {
			return err
		}
		if embedQueue != nil && target.Name == db.defaultDatabaseName() {
			embedQueue.Enqueue(string(request.After.ID))
		}
	}

	return nil
}

func (db *DB) subjectIdentifierProperties() []string {
	if db != nil && db.config != nil && len(db.config.Compliance.SubjectIdentifierProperties) > 0 {
		return db.config.Compliance.SubjectIdentifierProperties
	}
	return []string{"owner_id"}
}

func (db *DB) subjectPseudonymizeProperties() []string {
	if db != nil && db.config != nil && len(db.config.Compliance.SubjectPseudonymizeProperties) > 0 {
		return db.config.Compliance.SubjectPseudonymizeProperties
	}
	return db.subjectIdentifierProperties()
}

func (db *DB) subjectRedactProperties() []string {
	if db != nil && db.config != nil && len(db.config.Compliance.SubjectRedactProperties) > 0 {
		return db.config.Compliance.SubjectRedactProperties
	}
	return []string{"email", "name", "username", "ip_address"}
}

func (db *DB) nodeMatchesSubject(node *storage.Node, subjectID string) bool {
	if node == nil || subjectID == "" {
		return false
	}
	for _, key := range db.subjectIdentifierProperties() {
		if value, ok := node.Properties[key]; ok && fmt.Sprintf("%v", value) == subjectID {
			return true
		}
	}
	return false
}

func (db *DB) anonymizedNodeCopy(node *storage.Node, anonymousID string) *storage.Node {
	nodeCopy := &storage.Node{
		ID:         node.ID,
		Labels:     append([]string(nil), node.Labels...),
		Properties: make(map[string]any, len(node.Properties)),
		CreatedAt:  node.CreatedAt,
		UpdatedAt:  node.UpdatedAt,
		ChunkEmbeddings: func() [][]float32 {
			chunks := make([][]float32, len(node.ChunkEmbeddings))
			for i, emb := range node.ChunkEmbeddings {
				chunks[i] = append([]float32(nil), emb...)
			}
			return chunks
		}(),
	}
	nodeCopy.SetRuntimeMetadata(storage.NodeRuntimeMetadata{VisibilitySuppressed: node.RuntimeMetadata().VisibilitySuppressed})
	for k, v := range node.Properties {
		nodeCopy.Properties[k] = v
	}
	for _, key := range db.subjectPseudonymizeProperties() {
		nodeCopy.Properties[key] = anonymousID
	}
	for _, key := range db.subjectRedactProperties() {
		delete(nodeCopy.Properties, key)
	}
	return nodeCopy
}

// searchAfterInitialBuild runs search; when the default database's initial
// search index build is still running (search.ErrSearchIndexBuilding), it
// waits for that build once and runs search again. DB.Search and
// DB.HybridSearchWithOptions use it, so the DB API answers searches right
// after Open instead of failing while the background build runs. A caller
// whose context ends during that wait gets its own cancellation or deadline,
// not the build-in-progress error.
func (db *DB) searchAfterInitialBuild(ctx context.Context, run func() (*search.SearchResponse, error)) (*search.SearchResponse, error) {
	response, err := run()
	if errors.Is(err, search.ErrSearchIndexBuilding) {
		waitErr := db.ensureSearchIndexesBuilt(ctx, db.defaultDatabaseName())
		// Both signals can be ready; the wait may report a successful build
		// even though the caller's context has already ended.
		switch {
		case ctx.Err() != nil:
			return nil, ctx.Err()
		case waitErr != nil:
			return nil, waitErr
		default:
			response, err = run()
		}
	}
	return response, err
}
