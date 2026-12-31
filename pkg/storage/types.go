// Package storage provides the storage engine interface and implementations for NornicDB.
//
// The storage layer is designed for Neo4j compatibility while adding NornicDB-specific
// extensions for memory decay, vector embeddings, and automatic relationship inference.
//
// Design Principles:
//   - Neo4j JSON export/import compatibility
//   - Testability through dependency injection
//   - Thread-safe implementations
//   - Property graph model (labeled property graph)
//
// Example Usage:
//
//	// Create storage engine
//	engine := storage.NewMemoryEngine()
//	defer engine.Close()
//
//	// Create nodes
//	node := &storage.Node{
//		ID:     storage.NodeID("user-123"),
//		Labels: []string{"User", "Person"},
//		Properties: map[string]any{
//			"name":  "Alice",
//			"email": "alice@example.com",
//		},
//		CreatedAt: time.Now(),
//	}
//	engine.CreateNode(node)
//
//	// Create relationships
//	edge := &storage.Edge{
//		ID:        storage.EdgeID("follows-1"),
//		StartNode: storage.NodeID("user-123"),
//		EndNode:   storage.NodeID("user-456"),
//		Type:      "FOLLOWS",
//		CreatedAt: time.Now(),
//	}
//	engine.CreateEdge(edge)
//
//	// Export to Neo4j format
//	nodes, _ := engine.AllNodes()
//	edges, _ := engine.AllEdges()
//	export := storage.ToNeo4jExport(nodes, edges)
//
//	// Save as JSON
//	data, _ := valueconvert.PropertyJSON.MarshalIndent(export, "", "  ")
//	os.WriteFile("graph-export.json", data, 0644)
package storage

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// Common errors
var (
	ErrNotFound       = errors.New("not found")
	ErrAlreadyExists  = errors.New("already exists")
	ErrConflict       = errors.New("conflict")
	ErrDeadlock       = errors.New("transaction deadlock") // a lock wait closing a cycle of waiting transactions (DeadlockDetected)
	ErrExhausted      = errors.New("exhausted")
	ErrInvalidID      = errors.New("invalid id")
	ErrInvalidData    = errors.New("invalid data")
	ErrNotImplemented = errors.New("not implemented")
	ErrInvalidEdge    = errors.New("invalid edge: start or end node not found")
	ErrStorageClosed  = errors.New("storage closed")
	// ErrStorageRestoring is returned by a read or write that starts while
	// Restore replaces the store. It is transient (DatabaseUnavailable):
	// retrying once the restore completes succeeds.
	ErrStorageRestoring = errors.New("storage restoring")
	ErrIterationStopped = errors.New("iteration stopped") // Sentinel to stop streaming early
	// ErrEmbeddingSourceChanged is returned by an embedding writeback whose
	// node changed (properties or labels) after the worker read it: the
	// embedding describes content the node no longer has, so nothing is
	// written and the node stays pending for re-embedding (#889).
	ErrEmbeddingSourceChanged = errors.New("node changed since it was read for embedding")
	// ErrCrossNamespaceTransaction is returned when a single transaction
	// attempts to mix writes from multiple namespaces. The transaction layer
	// pins each transaction to one namespace at the first prefixed write, and
	// every subsequent write must share that prefix. Per-database MVCC
	// counters depend on this invariant.
	ErrCrossNamespaceTransaction = errors.New("transaction spans multiple namespaces")
	// ErrNotVisibleAtSnapshot signals that the entity exists (a head
	// record is present) but is not visible to the snapshot version
	// the caller passed. Distinct from ErrNotFound, which means the
	// entity has no head at all. Callers that maintain transaction
	// snapshot isolation MUST treat this as a hard miss rather than
	// falling back to a fresh-view read of the primary key, which
	// would expose peer commits that landed between the reader's
	// begin and the read.
	ErrNotVisibleAtSnapshot = errors.New("entity not visible at snapshot")
	// ErrHistoryNotRetained reports a historical read at a time before the
	// retained history of the entity: a persisted prune floor says the store
	// discarded the versions that answer it. Distinct from ErrNotFound, which
	// reports an entity that did not exist at the requested time.
	ErrHistoryNotRetained = errors.New("history not retained at requested time")
	// ErrHistoryUnavailable reports a historical read whose retained records
	// hold no state of the entity at or after its creation floor: the record
	// the read needs is missing, so the answer cannot be given.
	ErrHistoryUnavailable = errors.New("history unavailable at requested time")
	// ErrHistoricalReadOnly reports a mutation attempted through a historical
	// read engine, which answers reads only.
	ErrHistoricalReadOnly = errors.New("historical read is read-only")
)

// NodeID is a strongly-typed unique identifier for graph nodes.
//
// Using a custom type provides:
//   - Type safety (can't accidentally use EdgeID where NodeID is expected)
//   - Clear API semantics
//   - Future extensibility (could add methods)
//
// Example:
//
//	id := storage.NodeID("user-123")
//	node, err := engine.GetNode(id)
type NodeID string

// EdgeID is a strongly-typed unique identifier for graph edges (relationships).
//
// Similar to NodeID, provides type safety and API clarity.
//
// Example:
//
//	id := storage.EdgeID("follows-456")
//	edge, err := engine.GetEdge(id)
type EdgeID string

// Node represents a graph node (vertex) in the labeled property graph.
//
// Nodes follow the Neo4j data model with NornicDB-specific extensions for
// memory decay, semantic search, and access tracking. Nodes are the fundamental
// entities in the graph and can represent people, documents, concepts, or any
// other entity in your domain.
//
// Core Neo4j Fields:
//   - ID: Unique identifier (must be unique across all nodes)
//   - Labels: Type tags like ["Person", "User"] (Neo4j :Person:User)
//   - Properties: Key-value data (any JSON-serializable types)
//     See docs/user-guides/property-data-types.md for complete type reference
//
// NornicDB Extensions (not exported to Neo4j):
//   - CreatedAt: When the node was first created
//   - UpdatedAt: Last modification timestamp
//   - NamedEmbeddings: Named vector embeddings (e.g., "title", "content", "default")
//   - ChunkEmbeddings: Chunked embeddings for long documents (legacy, migration support)
//
// Decay scoring is handled by the knowledge-layer scoring system (pkg/knowledgepolicy).
// Scores are computed at query time from AccessMeta and retention bindings, not stored on the node.
//
// Example 1 - Basic User Node:
//
//	node := &storage.Node{
//		ID:     storage.NodeID("user-alice"),
//		Labels: []string{"Person", "User"},
//		Properties: map[string]any{
//			"name":     "Alice Johnson",
//			"age":      30,
//			"email":    "alice@example.com",
//			"verified": true,
//		},
//		CreatedAt: time.Now(),
//	}
//	engine.CreateNode(node)
//
// Example 2 - Document Node with Metadata:
//
//	doc := &storage.Node{
//		ID:     storage.NodeID("doc-readme"),
//		Labels: []string{"Document", "Markdown"},
//		Properties: map[string]any{
//			"title":    "README.md",
//			"content":  "# Welcome to...",
//			"path":     "./README.md",
//			"size":     4096,
//			"language": "markdown",
//		},
//		CreatedAt: time.Now(),
//		Embedding: generateEmbedding("# Welcome to..."), // For semantic search
//	}
//
// Example 3 - Concept Node for Knowledge Graph:
//
//	concept := &storage.Node{
//		ID:     storage.NodeID("concept-database"),
//		Labels: []string{"Concept", "Technology"},
//		Properties: map[string]any{
//			"name":        "Database Systems",
//			"definition":  "Systems for storing and retrieving data",
//			"category":    "Software",
//			"importance":  "high",
//		},
//		CreatedAt: time.Now(),
//	}
//
// ELI12:
//
// Think of a Node like a character card in a trading card game:
//   - ID: The card's unique number (no two cards have the same)
//   - Labels: The types on the card (["Hero", "Warrior"])
//   - Properties: Stats on the card (name: "Alice", strength: 10, health: 100)
//
// NornicDB adds extra info:
//   - Embedding: A secret code that helps find similar cards
//   - Decay scoring: How "fresh" the card is — computed automatically by knowledge-layer policies
//
// Just like trading cards can be rare or common, frequently used or forgotten,
// Nodes track their usage and importance in the graph!
//
// Neo4j Compatibility:
//   - Labels map to Neo4j labels (e.g., :Person:User)
//   - Properties map to Neo4j properties
//   - ID must be unique across all nodes
//   - Extensions stored with "_" prefix in Neo4j exports
//
// Thread Safety:
//
//	Node structs are NOT thread-safe. The storage engine handles concurrency.
type Node struct {
	// runtime is shared immutable provenance and storage metadata. Mutators
	// replace this record so detached node images remain independent.
	runtime    *nodeRuntime
	ID         NodeID         `json:"id"`
	Labels     []string       `json:"labels"`
	Properties map[string]any `json:"properties"`

	// NornicDB extensions
	CreatedAt       time.Time            `json:"-"`
	UpdatedAt       time.Time            `json:"-"`
	NamedEmbeddings map[string][]float32 `json:"-"` // Named vector embeddings (e.g., "title", "content", "default")
	ChunkEmbeddings [][]float32          `json:"-"` // Chunked embeddings for long documents (legacy, migration support)

	// Embedding metadata (separate from user Properties to avoid namespace pollution)
	// Keys: embedding_model, embedding_dimensions, has_embedding, embedded_at, has_chunks, chunk_count
	EmbedMeta map[string]any `json:"-"`
}

// Edge represents a directed graph relationship (arc) between two nodes.
//
// Edges are directed connections that link nodes together, representing relationships
// like "Alice KNOWS Bob" or "Document CITES Paper". They follow the Neo4j relationship
// model with NornicDB extensions for automatic relationship inference and confidence scoring.
//
// Core Neo4j Fields:
//   - ID: Unique identifier for the relationship
//   - StartNode: Source node ID (where the arrow starts)
//   - EndNode: Target node ID (where the arrow points)
//   - Type: Relationship type (e.g., "KNOWS", "FOLLOWS", "CONTAINS")
//   - Properties: Key-value data about the relationship
//
// NornicDB Extensions:
//   - CreatedAt: When the relationship was created
//   - Confidence: How certain we are this relationship exists (0.0-1.0)
//   - AutoGenerated: True if detected by ML/inference, false if manually created
//
// Example 1 - Social Network Relationship:
//
//	edge := &storage.Edge{
//		ID:         storage.EdgeID("friendship-123"),
//		StartNode:  storage.NodeID("alice"),
//		EndNode:    storage.NodeID("bob"),
//		Type:       "KNOWS",
//		Properties: map[string]any{
//			"since":    "2020-01-15",
//			"strength": "close_friend",
//			"mutuality": true,
//		},
//		CreatedAt:     time.Now(),
//		Confidence:    1.0,  // Manually created = 100% certain
//		AutoGenerated: false,
//	}
//	engine.CreateEdge(edge)
//
// Example 2 - Document Citation:
//
//	citation := &storage.Edge{
//		ID:        storage.EdgeID("cite-paper-5"),
//		StartNode: storage.NodeID("paper-123"),
//		EndNode:   storage.NodeID("paper-456"),
//		Type:      "CITES",
//		Properties: map[string]any{
//			"context":    "Methods section",
//			"page":       12,
//			"importance": "high",
//		},
//		CreatedAt: time.Now(),
//		Confidence: 1.0,
//	}
//
// Example 3 - Auto-Detected Semantic Relationship:
//
//	// NornicDB inference engine detected similarity
//	autoEdge := &storage.Edge{
//		ID:            storage.EdgeID("similar-42"),
//		StartNode:     storage.NodeID("note-1"),
//		EndNode:       storage.NodeID("note-2"),
//		Type:          "SIMILAR_TO",
//		Confidence:    0.87,  // 87% confidence from embedding similarity
//		AutoGenerated: true,  // Created automatically
//		Properties: map[string]any{
//			"similarity":  0.87,
//			"method":      "cosine_similarity",
//			"detected_at": time.Now(),
//			"reason":      "High semantic similarity in embeddings",
//		},
//	}
//
// ELI12:
//
// Think of an Edge like a string connecting two beads (nodes):
//   - StartNode: The first bead (where you start)
//   - EndNode: The second bead (where the string goes to)
//   - Type: What kind of string? ("FRIENDS_WITH", "PARENT_OF", "LIKES")
//   - Properties: Info about the connection ("since when?", "how strong?")
//
// The arrow matters! "Alice KNOWS Bob" is different from "Bob KNOWS Alice"
// (they could both be true, but they're separate relationships).
//
// NornicDB's cool additions:
//   - Confidence: "I'm 85% sure these two things are related"
//   - AutoGenerated: "I found this connection myself!" vs "A human told me"
//
// Imagine your brain automatically connecting ideas: "Oh, these two notes
// seem related!" That's what AutoGenerated edges do - the system notices
// patterns and creates connections for you!
//
// Neo4j Compatibility:
//   - Type maps to Neo4j relationship type (e.g., -[:KNOWS]->)
//   - StartNode/EndNode map to Neo4j node IDs
//   - Properties map to Neo4j relationship properties
//   - Direction is always preserved (Neo4j requirement)
//
// Thread Safety:
//
//	Edge structs are NOT thread-safe. The storage engine handles concurrency.
type Edge struct {
	// Database owns this relationship and both endpoint identities.
	Database string `json:"-" msgpack:"-"`

	ID         EdgeID         `json:"id"`
	StartNode  NodeID         `json:"startNode"`
	EndNode    NodeID         `json:"endNode"`
	Type       string         `json:"type"`
	Properties map[string]any `json:"properties"`

	// NornicDB extensions
	CreatedAt            time.Time `json:"-"`
	UpdatedAt            time.Time `json:"-"`
	Confidence           float64   `json:"-"`
	AutoGenerated        bool      `json:"-"`
	VisibilitySuppressed bool      `json:"-"`
	// virtual is query-only provenance, excluded from all stored/wire fields.
	virtual bool
	// currentReadOrigin is query-only read provenance, excluded from all
	// stored/wire fields.
	currentReadOrigin    bool
	writeOwnedReadOrigin bool
	// handed is the hand-out of this image to a statement that writes, see
	// noteDeliveredLocked. Copies of the image share it.
	handed *MutationRead
	// whole says that the image has all of the entity, see cut_image.go.
	whole bool
	// historic says that the image is from another point in time, see there, too.
	historic bool
}

// Engine defines the storage engine interface for graph database operations.
//
// All Engine implementations MUST be:
//   - Thread-safe: Safe for concurrent access from multiple goroutines
//   - ACID-like: Operations are atomic within their scope
//   - Idempotent where appropriate: CreateNode fails if ID exists
//
// The interface provides standard graph database operations:
//   - CRUD for nodes and edges
//   - Label-based queries
//   - Graph traversal (adjacent-edge reads in any direction)
//   - Bulk operations for import/export
//   - Statistics
//
// Implementations:
//   - MemoryEngine: In-memory storage for testing and small datasets
//   - BadgerEngine: Persistent disk storage (planned)
//
// Example Usage:
//
//	var engine storage.Engine
//	engine = storage.NewMemoryEngine()
//	defer engine.Close()
//
//	// Create data
//	node := &storage.Node{
//		ID:     "n1",
//		Labels: []string{"Person"},
//		Properties: map[string]any{"name": "Alice"},
//	}
//	if _, err := engine.CreateNode(node); err != nil {
//		log.Fatal(err)
//	}
//
//	// Query
//	people, _ := engine.GetNodesByLabel("Person")
//	// emit "Found N people" via the configured logger
//
//	// Traversal
//	outgoing, _ := engine.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Node: "n1"})
//	for _, edge := range outgoing {
//		// emit "<start> -> <end> [<type>]" via the configured logger
//		_ = edge
//	}
type Engine interface {
	// Context contract for every method that takes one: the caller's context
	// controls admission, preparation and read materialization. Durable work
	// accepted by an earlier call, its publication, callbacks and their
	// ordering keep their existing independent completion lifetime.
	//
	// Node operations
	CreateNode(ctx context.Context, node *Node) (NodeID, error) // Returns the actual stored ID (may be prefixed for namespaced engines)
	GetNode(ctx context.Context, id NodeID) (*Node, error)
	UpdateNode(ctx context.Context, updateRequest NodeUpdateRequest) error
	DeleteNode(ctx context.Context, id NodeID) error

	// Edge operations
	CreateEdge(ctx context.Context, edge *Edge) error
	GetEdge(ctx context.Context, id EdgeID) (*Edge, error)
	UpdateEdge(ctx context.Context, updateRequest EdgeUpdateRequest) error
	DeleteEdge(ctx context.Context, id EdgeID) error

	// Query operations
	GetNodesByLabel(ctx context.Context, label string) ([]*Node, error)
	GetFirstNodeByLabel(ctx context.Context, label string) (*Node, error) // Optimized for LIMIT 1
	// ReadAdjacentEdges lists the relationships one request selects: the
	// node's relationships in the requested direction (or between it and
	// Other), of the requested types, as full relationships or as headers
	// (AdjacentEdgeRead). It is the one adjacent-edge read of the engine
	// contract; whole-population reads (AllEdges, GetEdgesByType) are
	// different operations and stay separate.
	ReadAdjacentEdges(ctx context.Context, request AdjacentEdgeRead) ([]*Edge, error)
	GetEdgeBetween(ctx context.Context, startID, endID NodeID, edgeType string) (*Edge, error)
	GetEdgesByType(ctx context.Context, edgeType string) ([]*Edge, error) // Fast lookup by edge type
	AllNodes(ctx context.Context) ([]*Node, error)
	AllEdges(ctx context.Context) ([]*Edge, error)

	// Streaming operations
	// StreamNodesWithOptions iterates nodes one at a time without materializing
	// them, honoring prefix scoping, property projection, embedding and decay
	// options. Every engine must implement it; the legacy stream variants are
	// thin wrappers over this kernel.
	StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(node *Node) error) error

	// Degree operations (for graph algorithms)
	GetInDegree(ctx context.Context, nodeID NodeID) (int, error)
	GetOutDegree(ctx context.Context, nodeID NodeID) (int, error)

	// Schema operations
	GetSchema() *SchemaManager

	// Bulk operations (for import)
	BulkCreateNodes(ctx context.Context, nodes []*Node) error
	BulkCreateEdges(ctx context.Context, edges []*Edge) error

	// Bulk delete operations (for async flush performance)
	BulkDeleteNodes(ctx context.Context, ids []NodeID) error
	BulkDeleteEdges(ctx context.Context, ids []EdgeID) error

	// Batch read operations (for traversal performance)
	// BatchGetNodes fetches multiple nodes in a single operation
	// Returns a map for O(1) lookup by ID
	BatchGetNodes(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error)

	// Lifecycle
	Close() error

	// Stats
	NodeCount(ctx context.Context) (int64, error)
	EdgeCount(ctx context.Context) (int64, error)

	// EdgeCountByType returns the number of edges of the given relationship
	// type. Every engine maintains this per type so typed relationship counts
	// are answered from counters (O(1) point reads), never by materializing
	// edges (issue #638). The caller context owns admission of the counter
	// read, including any namespace fan-out it performs.
	EdgeCountByType(ctx context.Context, edgeType string) (int64, error)

	// EdgeCountByStartLabel / EdgeCountByEndLabel return the number of edges
	// of the given type whose physical start / end endpoint carries the label.
	// These are the positional (label, type) counters behind the
	// one-labeled-endpoint count shapes (issue #638), e.g.
	// MATCH (s:Label)-[:T]->() and MATCH ()-[:T]->(e:Label). The caller context
	// owns admission of the counter read.
	EdgeCountByStartLabel(ctx context.Context, label, edgeType string) (int64, error)
	EdgeCountByEndLabel(ctx context.Context, label, edgeType string) (int64, error)

	// DeleteByPrefix deletes all nodes and edges with IDs starting with the given prefix.
	// Used for DROP DATABASE operations to delete all data in a namespace.
	// Returns the number of nodes and edges deleted.
	//
	// This is an optional interface - engines that don't support it will return an error.
	// For multi-database support, this must be implemented.
	DeleteByPrefix(prefix string) (nodesDeleted int64, edgesDeleted int64, err error)
}

// PrefixStatsEngine is an optional extension interface that provides fast per-prefix
// statistics without scanning and decoding all records.
//
// The prefix refers to the *ID prefix* (e.g., a database namespace prefix like "nornic:")
// and is applied to stored NodeID/EdgeID values (not the internal key prefix bytes).
//
// This is primarily used by NamespacedEngine so that NodeCount/EdgeCount can remain fast
// in multi-database deployments while still returning namespace-scoped results. The
// caller context owns admission and any prefix scan the implementation performs: a
// canceled request gets its own context error, never a successful count.
type PrefixStatsEngine interface {
	NodeCountByPrefix(ctx context.Context, prefix string) (int64, error)
	EdgeCountByPrefix(ctx context.Context, prefix string) (int64, error)
}

// LabelStatsEngine is an optional extension interface for fast label-cardinality
// lookups without materializing rows. The caller context owns admission and any
// count scan; canceled reads return the original context error.
type LabelStatsEngine interface {
	NodeCountByLabel(ctx context.Context, label string) (int64, error)
}

// NamespaceEdgeTypeStatsProvider is an optional extension interface for
// namespace-scoped relationship-type counts (issue #638). Engines that keep
// per-(namespace, type) counters implement it; NamespacedEngine uses it to
// stay exact in multi-database deployments.
type NamespaceEdgeTypeStatsProvider interface {
	EdgeCountByTypeInNamespace(ctx context.Context, namespace, edgeType string) (int64, error)
	EdgeCountByStartLabelInNamespace(ctx context.Context, namespace, label, edgeType string) (int64, error)
	EdgeCountByEndLabelInNamespace(ctx context.Context, namespace, label, edgeType string) (int64, error)
}

// NamespaceLabelStatsProvider is an optional extension interface for fast
// namespace-scoped label-cardinality lookups under the caller context.
type NamespaceLabelStatsProvider interface {
	NodeCountByLabelInNamespace(ctx context.Context, namespace, label string) (int64, error)
}

// ProjectedNodeReader is an optional extension interface for reading a node
// while decoding only a caller-specified subset of user properties.
//
// Implementations still return node metadata such as ID, labels, and timestamps,
// but Properties contains only the requested keys. A nil properties slice means
// "full node"; an empty non-nil slice means "no user properties".
type ProjectedNodeReader interface {
	GetNodeProjected(ctx context.Context, id NodeID, properties []string) (*Node, error)
}

// RelationshipEndpointChecker is an optional extension interface for
// traversals that need a relationship's end node only to exist. For a node
// that a committed relationship visible to the caller points to,
// RelationshipEndpointVisible reports whether GetNode would return it, without
// reading it. answered is false when the engine can't tell without reading the
// node (a read-time filter such as decay can hide it); the caller then reads
// the node. The answer relies on a committed relationship's endpoints
// existing: a node with relationships can't be deleted without them.
type RelationshipEndpointChecker interface {
	RelationshipEndpointVisible(id NodeID) (visible, answered bool)
}

// NodeWithoutEmbeddingsReader is an optional extension interface for read paths
// that need a node's metadata and user properties but not stored embedding
// vectors. Implementations must preserve ID, labels, properties, timestamps,
// and embedding metadata, while avoiding separately stored vector payloads when
// possible.
type NodeWithoutEmbeddingsReader interface {
	GetNodeWithoutEmbeddings(ctx context.Context, id NodeID) (*Node, error)
}

// QueryNodeReader is an optional extension interface for the node a query
// row carries: GetNode's visibility, labels, properties and the node's
// settled embedding metadata (the worker sidecar's included, so
// Node.HasChunkEmbeddings answers as on a full read), without reading
// separately stored chunk vectors. Vectors already in memory may be present
// and belong to the caller; a caller that needs all vectors reads with
// GetNode. Unlike NodeWithoutEmbeddingsReader, whose read leaves the sidecar
// out, the metadata is the full read's.
type QueryNodeReader interface {
	GetQueryNode(ctx context.Context, id NodeID) (*Node, error)
}

// BatchNodeWithoutEmbeddingsReader is an optional extension interface for
// fetching several nodes without stored embedding vectors in one storage
// operation. Missing IDs are omitted from the returned map, matching
// BatchGetNodes semantics.
type BatchNodeWithoutEmbeddingsReader interface {
	BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error)
}

// NodeEmbeddingMetaReader is an optional extension interface for reading a
// node's embedding metadata (EmbedMeta: chunk count, model, kept chunk texts,
// chunk places) without its vectors, which an embedding-free read may leave
// out (Badger keeps it in the embedding sidecar).
type NodeEmbeddingMetaReader interface {
	GetNodeEmbeddingMeta(ctx context.Context, id NodeID) (map[string]any, error)
}

// BatchNodeWithoutEmbeddingsCapability lets wrappers expose whether their
// current inner engine can satisfy batched light node reads without falling
// back to one call per ID.
type BatchNodeWithoutEmbeddingsCapability interface {
	BatchGetNodesWithoutEmbeddingsSupported() bool
}

// ProjectedLabelNodeReader is an optional extension interface for iterating
// label-matching nodes while decoding only a caller-specified subset of user
// properties. The callback runs against one consistent storage snapshot and
// must treat the node as read-only.
//
// A nil properties slice requests the full node; an empty non-nil slice
// requests no user properties.
type ProjectedLabelNodeReader interface {
	StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*Node) error) error
}

// ProjectedPrefixNodeReader is an optional extension interface for iterating
// prefix-matching nodes while decoding only a caller-specified subset of user
// properties. The prefix is applied to stored NodeID values, matching
// PrefixStreamingEngine semantics.
//
// A nil properties slice requests the full node; an empty non-nil slice
// requests no user properties.
type ProjectedPrefixNodeReader interface {
	StreamNodesByPrefixProjected(ctx context.Context, prefix string, properties []string, visit func(*Node) error) error
}

// PrefixNodeWithoutEmbeddingsReader streams lightweight nodes by ID prefix
// while guaranteeing that no embedding vectors are decoded or copied.
type PrefixNodeWithoutEmbeddingsReader interface {
	StreamNodesByPrefixWithoutEmbeddings(ctx context.Context, prefix string, visit func(*Node) error) error
}

// NamespaceLister is an optional extension interface that reports the known
// database namespaces stored in an engine.
//
// Returned values are unqualified namespace names (e.g., "nornic", "db2"),
// not ID prefixes (e.g., "nornic:").
type NamespaceLister interface {
	ListNamespaces() []string
}

// PropertyKeyRegistry is an optional extension interface for the
// property-key names each namespace's writes have used: Neo4j's
// property-key tokens. A name is known once a write stores a value under
// it, even a write later rolled back or a key later removed, and it stays
// known (a name no commit stored is forgotten on restart; Neo4j keeps it).
// Reads, and writes of null, make no name known. Cypher's SET counts a null
// written for a known key the entity lacks (properties_set, #907).
type PropertyKeyRegistry interface {
	NotePropertyKeysInNamespace(namespace string, properties map[string]interface{})
	PropertyKeyKnownInNamespace(namespace, name string) bool
}

// PropertyKeyLookup is PropertyKeyRegistry's lookup on an engine bound to
// one namespace (NamespacedEngine).
type PropertyKeyLookup interface {
	PropertyKeyKnown(name string) bool
}

// NamespaceSchemaProvider is an optional extension interface that provides per-namespace schema.
//
// This enables multi-database deployments to maintain isolated constraints/indexes per database,
// matching Neo4j’s per-database schema model.
type NamespaceSchemaProvider interface {
	GetSchemaForNamespace(namespace string) *SchemaManager
}

// TemporalLookupEngine is an optional extension interface for efficient temporal lookups
// on a namespaced engine view.
type TemporalLookupEngine interface {
	GetTemporalNodeAsOf(ctx context.Context, label, keyProp string, keyValue interface{}, validFromProp, validToProp string, asOf time.Time) (*Node, error)
}

// NamespaceTemporalLookupProvider is an optional extension interface that provides
// efficient temporal lookups scoped to a storage namespace.
type NamespaceTemporalLookupProvider interface {
	GetTemporalNodeAsOfInNamespace(ctx context.Context, namespace, label, keyProp string, keyValue interface{}, validFromProp, validToProp string, asOf time.Time) (*Node, error)
}

// TemporalCurrentNodeEngine is an optional extension interface for deciding whether
// a temporal node represents the current/live version for indexing and query routing.
type TemporalCurrentNodeEngine interface {
	IsCurrentTemporalNode(ctx context.Context, node *Node, asOf time.Time) (bool, error)
}

// NamespaceTemporalCurrentNodeProvider is an optional extension interface that
// evaluates current/live temporal versions within a namespace.
type NamespaceTemporalCurrentNodeProvider interface {
	IsCurrentTemporalNodeInNamespace(ctx context.Context, namespace string, node *Node, asOf time.Time) (bool, error)
}

// TemporalPruneOptions controls pruning of older temporal versions.
type TemporalPruneOptions struct {
	// MaxVersionsPerKey keeps at most this many closed historical versions per temporal key.
	// Zero means unlimited.
	MaxVersionsPerKey int

	// MinRetentionAge protects versions newer than now-MinRetentionAge from pruning.
	// Zero means no age-based protection.
	MinRetentionAge time.Duration
}

// TemporalMaintenanceEngine is an optional extension interface for rebuilding and
// pruning temporal index state after upgrades, restores, or operator maintenance.
type TemporalMaintenanceEngine interface {
	RebuildTemporalIndexes(ctx context.Context) error
	PruneTemporalHistory(ctx context.Context, opts TemporalPruneOptions) (int64, error)
}

// MVCCVersion identifies one committed storage version.
//
// Versions are ordered first by committed timestamp, then by a monotonic
// sequence allocated at commit time to break same-timestamp ties.
type MVCCVersion struct {
	CommitTimestamp time.Time `json:"commit_timestamp"`
	CommitSequence  uint64    `json:"commit_sequence"`
}

// IsZero reports whether the version is uninitialized.
func (v MVCCVersion) IsZero() bool {
	return v.CommitTimestamp.IsZero() && v.CommitSequence == 0
}

// Compare returns -1, 0, or 1 using MVCC ordering semantics.
func (v MVCCVersion) Compare(other MVCCVersion) int {
	vTime := v.CommitTimestamp.UTC().UnixNano()
	oTime := other.CommitTimestamp.UTC().UnixNano()
	switch {
	case vTime < oTime:
		return -1
	case vTime > oTime:
		return 1
	case v.CommitSequence < other.CommitSequence:
		return -1
	case v.CommitSequence > other.CommitSequence:
		return 1
	default:
		return 0
	}
}

// String renders a stable debug form for logs and diagnostics.
func (v MVCCVersion) String() string {
	if v.IsZero() {
		return "mvcc<zero>"
	}
	return fmt.Sprintf("mvcc<ts=%s seq=%d>", v.CommitTimestamp.UTC().Format(time.RFC3339Nano), v.CommitSequence)
}

// MVCCReadMode selects latest-visible versus snapshot-visible reads.
type MVCCReadMode string

const (
	MVCCReadLatest   MVCCReadMode = "latest"
	MVCCReadSnapshot MVCCReadMode = "snapshot"
)

// MVCCReadSelector describes which committed version a read should resolve.
type MVCCReadSelector struct {
	Mode    MVCCReadMode
	Version MVCCVersion
}

// MVCCHead stores the current persisted head for a logical record.
type MVCCHead struct {
	Version      MVCCVersion
	Tombstoned   bool
	FloorVersion MVCCVersion
}

// DefaultRetentionPolicyMaxVersionsPerKey — closed historical versions
// preserved per key by default. Zero means "no history, head-only" which
// collapses every write to a single primary-key write (no MVCC version
// archival). Operators who need audit/rollback raise
// NORNICDB_MVCC_RETENTION_MAX_VERSIONS via config.
const DefaultRetentionPolicyMaxVersionsPerKey = 0

// RetentionPolicy controls default MVCC historical retention for a storage engine.
// MaxVersionsPerKey applies to closed historical versions; the current head is always preserved.
// When MaxVersionsPerKey <= 0 the engine skips archival entirely: updates
// overwrite in place and deletes remove the primary key without creating a
// version record.
// TTL optionally protects versions newer than now-TTL from pruning.
type RetentionPolicy struct {
	MaxVersionsPerKey int
	TTL               time.Duration
}

// RetainsHistory reports whether this policy keeps any closed historical
// versions. Callers on the write hot path use this to short-circuit archival
// work when the head-only configuration is active.
func (p RetentionPolicy) RetainsHistory() bool {
	return p.MaxVersionsPerKey > 0
}

// EngineOptions contains storage-engine-wide options shared across engine implementations.
type EngineOptions struct {
	RetentionPolicy RetentionPolicy
	// IDFreelistTTL debounces numID recycling: after a node/edge is
	// pruned, its numID stays parked for this long before allocations
	// can reclaim it. Zero = engine default (30 seconds).
	IDFreelistTTL time.Duration
	// LockWait bounds and reports a MERGE's wait for a UNIQUE / NODE KEY key
	// another transaction holds. The zero value waits until the key is
	// released, the wait would close a deadlock, or the statement ends.
	LockWait LockWaitOptions
}

func normalizeRetentionPolicy(policy RetentionPolicy) RetentionPolicy {
	// MaxVersionsPerKey == 0 is a legitimate setting ("head-only, no
	// historical archival"). Only negative values are coerced to the
	// default so YAML/env that explicitly set 0 are honored.
	if policy.MaxVersionsPerKey < 0 {
		policy.MaxVersionsPerKey = DefaultRetentionPolicyMaxVersionsPerKey
	}
	if policy.TTL < 0 {
		policy.TTL = 0
	}
	return policy
}

// MVCCPruneOptions controls pruning of older MVCC versions.
// Zero values inherit the engine's configured RetentionPolicy.
type MVCCPruneOptions struct {
	MaxVersionsPerKey int
	MinRetentionAge   time.Duration
	// MaxChainHardCap bounds the live head plus retained historical records.
	// Zero leaves the configured retention count unchanged. Reader and age
	// floors can still retain more records until they no longer protect them.
	MaxChainHardCap int
	// Stats, when non-nil, receives counters from the same native prune
	// traversal. The caller owns it and must not share it across calls.
	Stats *MVCCPruneStats
	// MaxRuntime bounds one engine's prune call, its waits for another pass,
	// for storage admission and for conflict retries included; reading the
	// reader floors takes short engine locks without a deadline. A spent call
	// returns what it committed and the next bounded call resumes after its
	// last committed decision. A commit storage has already admitted
	// completes, so a call can exceed MaxRuntime by that one commit. The
	// budget is per engine: a call that prunes several engines (a composite
	// database) gives each its own MaxRuntime. Zero walks every key.
	MaxRuntime time.Duration
}

// MVCCPruneStats summarizes the work observed by a native prune traversal.
// Partial indicates a runtime-bounded pass whose current debt sample is not
// complete; work counters still describe the records this pass processed.
type MVCCPruneStats struct {
	KeysProcessed       int
	KeysScanned         int
	BytesFreed          int64
	NamespaceBytesFreed map[string]int64
	DebtBytes           int64
	DebtKeys            int64
	NamespaceDebt       map[string]MVCCPruneNamespaceDebt
	TopDebtKeys         []MVCCLifecycleDebtKey
	Partial             bool
}

// MVCCPruneNamespaceDebt is the debt retained behind readers in a namespace.
type MVCCPruneNamespaceDebt struct {
	Bytes int64
	Keys  int64
}

// MVCCVisibilityEngine is an optional extension interface for latest and
// snapshot-visible node and edge reads under the caller's context, which owns
// admission and the read's materialization.
type MVCCVisibilityEngine interface {
	GetNodeLatestVisible(ctx context.Context, id NodeID) (*Node, error)
	GetNodeVisibleAt(ctx context.Context, id NodeID, version MVCCVersion) (*Node, error)
	GetEdgeLatestVisible(ctx context.Context, id EdgeID) (*Edge, error)
	GetEdgeVisibleAt(ctx context.Context, id EdgeID, version MVCCVersion) (*Edge, error)
}

// MVCCIndexedVisibilityEngine is an optional extension interface for
// snapshot-visible graph queries that resolve label, type, and topology against
// MVCC history instead of only the current materialized indexes.
type MVCCIndexedVisibilityEngine interface {
	GetNodesByLabelVisibleAt(ctx context.Context, label string, version MVCCVersion) ([]*Node, error)
	// ReadAdjacentEdgesVisibleAt answers one adjacent-edge request at the exact
	// requested version. A pinned adjacency entry carries only its tombstone
	// bit, so a typed request validates the current header against the
	// relationship's head version and resolves the historical relationship
	// when that header is stale.
	ReadAdjacentEdgesVisibleAt(ctx context.Context, request AdjacentEdgeRead, version MVCCVersion) ([]*Edge, error)
	GetEdgesByTypeVisibleAt(ctx context.Context, edgeType string, version MVCCVersion) ([]*Edge, error)
}

// MVCCHeadEngine is an optional extension interface for persisted head lookups
// under the caller's context, which owns admission of the head read.
type MVCCHeadEngine interface {
	GetNodeCurrentHead(ctx context.Context, id NodeID) (MVCCHead, error)
	GetEdgeCurrentHead(ctx context.Context, id EdgeID) (MVCCHead, error)
}

// MVCCAppendEngine is an optional extension interface for immutable MVCC writes.
type MVCCAppendEngine interface {
	AppendNodeVersion(node *Node, version MVCCVersion) error
	AppendNodeTombstone(id NodeID, version MVCCVersion) error
	AppendEdgeVersion(edge *Edge, version MVCCVersion) error
	AppendEdgeTombstone(id EdgeID, version MVCCVersion) error
	UpdateNodeCurrentHead(id NodeID, version MVCCVersion, tombstoned bool) error
	UpdateEdgeCurrentHead(id EdgeID, version MVCCVersion, tombstoned bool) error
}

// MVCCMaintenanceEngine is an optional extension interface for rebuild and prune operations.
type MVCCMaintenanceEngine interface {
	RebuildMVCCHeads(ctx context.Context) error
	PruneMVCCVersions(ctx context.Context, opts MVCCPruneOptions) (int64, error)
}

// StartupMaintenanceStateEngine persists and consumes the clean-shutdown
// boundary used to decide whether derived temporal/MVCC indexes need recovery.
type StartupMaintenanceStateEngine interface {
	ConsumeCleanShutdownMarker(ctx context.Context) (bool, error)
	MarkCleanShutdown(ctx context.Context) error
}

// MVCCLatestEffectiveEngine is an optional extension interface for wrapper-level
// latest reads that merge pending, in-flight, and persisted state. The caller
// context owns admission and the read's materialization.
type MVCCLatestEffectiveEngine interface {
	GetNodeLatestEffective(ctx context.Context, id NodeID) (*Node, error)
	GetEdgeLatestEffective(ctx context.Context, id EdgeID) (*Edge, error)
}

// MVCCEnumerationEngine is an optional extension interface for latest-visible iteration.
type MVCCEnumerationEngine interface {
	BatchGetNodesLatestVisible(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error)
	IterateLatestVisibleNodes(ctx context.Context, yield func(*Node) error) error
	IterateLatestVisibleEdges(yield func(*Edge) error) error
}

// SnapshotReaderInfo describes an active MVCC snapshot reader.
type SnapshotReaderInfo struct {
	ReaderID        string
	SnapshotVersion MVCCVersion
	StartTime       time.Time
	Namespace       string
}

// PressureBand represents the MVCC storage pressure level.
type PressureBand string

const (
	PressureNormal   PressureBand = "normal"
	PressureHigh     PressureBand = "high"
	PressureCritical PressureBand = "critical"
)

// ErrMVCCResourcePressure is returned when MVCC resource pressure exceeds snapshot lifetime.
var ErrMVCCResourcePressure = errors.New("mvcc: resource pressure exceeded snapshot lifetime")

// Snapshot expiration errors surface when an already-admitted reader is forced to stop.
var (
	ErrMVCCSnapshotGracefulCancel = errors.New("mvcc: snapshot cancelled due to resource pressure")
	ErrMVCCSnapshotHardExpired    = errors.New("mvcc: snapshot forcibly expired due to critical resource pressure")
)

// SnapshotReaderRegistry exposes active snapshot-reader tracking.
type SnapshotReaderRegistry interface {
	Register(info SnapshotReaderInfo) (string, func())
	ActiveCount() int64
	Snapshot() []SnapshotReaderInfo
}

// MVCCLifecycleEngine is an optional extension interface for lifecycle management.
type MVCCLifecycleEngine interface {
	RegisterSnapshotReader(info SnapshotReaderInfo) func()
	LifecycleStatus() map[string]interface{}
	TriggerPruneNow(ctx context.Context) error
	PauseLifecycle()
	ResumeLifecycle()
}

// MVCCLifecycleScheduleEngine is an optional extension for runtime lifecycle cadence control.
type MVCCLifecycleScheduleEngine interface {
	SetLifecycleSchedule(interval time.Duration) error
}

// MVCCLifecycleDebtKey describes one logical key contributing lifecycle debt.
type MVCCLifecycleDebtKey struct {
	LogicalKey       string `json:"logical_key"`
	Namespace        string `json:"namespace,omitempty"`
	DebtBytes        int64  `json:"debt_bytes"`
	TombstoneDepth   int    `json:"tombstone_depth"`
	FloorLagVersions int    `json:"floor_lag_versions"`
	VersionsToDelete int    `json:"versions_to_delete"`
}

// MVCCLifecycleDebtEngine is an optional extension for inspecting the highest-debt logical keys.
type MVCCLifecycleDebtEngine interface {
	TopLifecycleDebtKeys(limit int) []MVCCLifecycleDebtKey
}

// MVCCLifecycleController is the storage-facing control interface used by engines.
// A concrete implementation can live outside the storage package and be injected.
type MVCCLifecycleController interface {
	MVCCLifecycleEngine
	AcquireSnapshotReader(info SnapshotReaderInfo) (func(), error)
	EvaluateSnapshotReader(info SnapshotReaderInfo) (graceful bool, hard bool)
	RunPruneNow(ctx context.Context, opts MVCCPruneOptions) (int64, error)
	StartLifecycle(ctx context.Context)
	StopLifecycle()
	IsLifecycleEnabled() bool
	IsLifecycleRunning() bool
	ReaderRegistry() SnapshotReaderRegistry
}

// NodeEventCallback is called when storage operations complete successfully.
// This allows external services (like search indexes) to stay synchronized with storage.
type NodeEventCallback func(node *Node)

// NodeDeleteCallback is called when a node is successfully deleted from storage.
type NodeDeleteCallback func(nodeID NodeID)

// EdgeEventCallback is called when edge storage operations complete successfully.
type EdgeEventCallback func(edge *Edge)

// EdgeDeleteCallback is called when an edge is successfully deleted from storage.
type EdgeDeleteCallback func(edgeID EdgeID)

// StorageEventNotifier is an optional interface that storage engines can implement
// to notify listeners of storage changes. This enables automatic synchronization
// between storage and external services (search indexes, embeddings, caches, etc.).
//
// Events are fired AFTER the storage operation succeeds, ensuring consistency.
// Each On* call adds a listener: every registered callback is invoked, so
// one subscriber (the GraphQL subscriptions) doesn't replace another (the
// search indexes). Registration returns an error when a wrapped engine cannot
// reach every required participant; callers must handle it before serving a
// subscription. Use SubscribeEvents when registering several handlers together
// so admission is checked before any handler is installed.
//
// Example:
//
//	if notifier, ok := engine.(storage.StorageEventNotifier); ok {
//		if err := notifier.OnNodeCreated(func(node *storage.Node) {
//			searchService.IndexNode(node)
//		}); err != nil { return err }
//		if err := notifier.OnNodeDeleted(func(nodeID storage.NodeID) {
//			searchService.RemoveNode(nodeID)
//		}); err != nil { return err }
//		if err := notifier.OnEdgeCreated(func(edge *storage.Edge) {
//			graphAnalyzer.UpdateMetrics(edge)
//		}); err != nil { return err }
//	}
type StorageEventNotifier interface {
	// Node events
	OnNodeCreated(callback NodeEventCallback) error
	OnNodeUpdated(callback NodeEventCallback) error
	OnNodeDeleted(callback NodeDeleteCallback) error

	// Edge events
	OnEdgeCreated(callback EdgeEventCallback) error
	OnEdgeUpdated(callback EdgeEventCallback) error
	OnEdgeDeleted(callback EdgeDeleteCallback) error
}

// Neo4jExport represents the Neo4j JSON export format.
// This is compatible with `neo4j-admin database dump` JSON output.
type Neo4jExport struct {
	Nodes         []Neo4jNode         `json:"nodes"`
	Relationships []Neo4jRelationship `json:"relationships"`
}

// Neo4jNode is the Neo4j JSON export format for nodes.
type Neo4jNode struct {
	ID         string         `json:"id"`
	Labels     []string       `json:"labels"`
	Properties map[string]any `json:"properties"`
}

// Neo4jNodeRef is a reference to a node in Neo4j relationship format.
type Neo4jNodeRef struct {
	ID     string   `json:"id"`
	Labels []string `json:"labels,omitempty"`
}

// Neo4jRelationship is the Neo4j JSON export format for relationships.
// Supports both flat format (startNode/endNode strings) and APOC format (start/end objects).
type Neo4jRelationship struct {
	ID         string         `json:"id"`
	Type       string         `json:"type"`
	Properties map[string]any `json:"properties"`

	// Flat format (neo4j-admin dump)
	StartNode string `json:"startNode,omitempty"`
	EndNode   string `json:"endNode,omitempty"`

	// APOC format (apoc.export.json)
	Start Neo4jNodeRef `json:"start,omitempty"`
	End   Neo4jNodeRef `json:"end,omitempty"`
}

// GetStartID returns the start node ID supporting both Neo4j export formats.
//
// Neo4j exports can use two formats:
//  1. Flat format: startNode/endNode as strings (neo4j-admin dump)
//  2. APOC format: start/end as objects (apoc.export.json)
//
// This method abstracts the difference, always returning the start node ID.
//
// Example:
//
//	// Flat format
//	rel := &Neo4jRelationship{
//		StartNode: "user-123",
//	}
//	// rel.GetStartID() returns "user-123"
//
//	// APOC format
//	rel = &Neo4jRelationship{
//		Start: Neo4jNodeRef{ID: "user-456"},
//	}
//	// rel.GetStartID() returns "user-456"
func (r *Neo4jRelationship) GetStartID() string {
	if r.Start.ID != "" {
		return r.Start.ID
	}
	return r.StartNode
}

// GetEndID returns the end node ID regardless of format.
func (r *Neo4jRelationship) GetEndID() string {
	if r.End.ID != "" {
		return r.End.ID
	}
	return r.EndNode
}

// ToNeo4jExport converts NornicDB nodes and edges to Neo4j JSON export format.
//
// This function prepares data for export that can be imported into Neo4j
// using neo4j-admin or APOC procedures. NornicDB-specific fields (decay score,
// embeddings, access counts) are stored with "_" prefix to mark them as
// system properties.
//
// The output is compatible with:
//   - `neo4j-admin database import`
//   - `CALL apoc.import.json()`
//   - Standard Neo4j JSON format
//
// Example:
//
//	// Get all data
//	nodes, _ := engine.GetNodesByLabel("") // All nodes
//	edges, _ := engine.AllEdges()
//
//	// Convert to Neo4j format
//	export := storage.ToNeo4jExport(nodes, edges)
//
//	// Save as JSON
//	data, _ := valueconvert.PropertyJSON.MarshalIndent(export, "", "  ")
//	err := os.WriteFile("neo4j-export.json", data, 0644)
//
//	// Import into Neo4j
//	// $ neo4j-admin database import --nodes=neo4j-export.json full
//	// Or in Cypher:
//	// CALL apoc.import.json("file:///neo4j-export.json")
//
// NornicDB extensions are preserved as properties:
//
//	_decayScore, _lastAccessed, _accessCount, _confidence, _autoGenerated
func ToNeo4jExport(nodes []*Node, edges []*Edge) *Neo4jExport {
	export := &Neo4jExport{
		Nodes:         make([]Neo4jNode, len(nodes)),
		Relationships: make([]Neo4jRelationship, len(edges)),
	}

	for i, n := range nodes {
		export.Nodes[i] = Neo4jNode{
			ID:         string(n.ID),
			Labels:     n.Labels,
			Properties: n.mergeInternalProperties(),
		}
	}

	for i, e := range edges {
		props := make(map[string]any)
		for k, v := range e.Properties {
			props[k] = v
		}
		// Add edge-specific internal properties
		if e.Confidence > 0 {
			props["_confidence"] = e.Confidence
		}
		if e.AutoGenerated {
			props["_autoGenerated"] = e.AutoGenerated
		}
		if !e.CreatedAt.IsZero() {
			props["_createdAt"] = e.CreatedAt.Unix()
		}

		export.Relationships[i] = Neo4jRelationship{
			ID:         string(e.ID),
			StartNode:  string(e.StartNode),
			EndNode:    string(e.EndNode),
			Type:       e.Type,
			Properties: props,
		}
	}

	return export
}

// FromNeo4jExport converts Neo4j JSON export format to NornicDB nodes and edges.
//
// This function imports data exported from Neo4j, extracting NornicDB-specific
// properties (those with "_" prefix) back into their dedicated fields.
//
// Supports both export formats:
//   - neo4j-admin database dump (flat format)
//   - apoc.export.json (nested format)
//
// Example:
//
//	// Load Neo4j export file
//	data, _ := os.ReadFile("neo4j-export.json")
//
//	var export storage.Neo4jExport
//	json.Unmarshal(data, &export)
//
//	// Convert to NornicDB format
//	nodes, edges := storage.FromNeo4jExport(&export)
//
//	// Import into NornicDB
//	if err := engine.BulkCreateNodes(nodes); err != nil {
//		log.Fatal(err)
//	}
//	if err := engine.BulkCreateEdges(edges); err != nil {
//		log.Fatal(err)
//	}
//
//	// emit "Imported N nodes, M edges" via the configured logger
//
// Returns nodes and edges ready for storage engine insertion.
func FromNeo4jExport(export *Neo4jExport) ([]*Node, []*Edge) {
	nodes := make([]*Node, len(export.Nodes))
	edges := make([]*Edge, len(export.Relationships))

	for i, n := range export.Nodes {
		// Copy properties
		props := make(map[string]any)
		for k, v := range n.Properties {
			props[k] = v
		}

		node := &Node{
			ID:         NodeID(n.ID),
			Labels:     n.Labels,
			Properties: props,
		}
		// Extract internal properties from the properties map
		node.ExtractInternalProperties()
		nodes[i] = node
	}

	for i, r := range export.Relationships {
		// Copy properties
		props := make(map[string]any)
		for k, v := range r.Properties {
			props[k] = v
		}

		edge := &Edge{
			ID:         EdgeID(r.ID),
			StartNode:  NodeID(r.GetStartID()),
			EndNode:    NodeID(r.GetEndID()),
			Type:       r.Type,
			Properties: props,
		}

		edge.ExtractInternalProperties()

		edges[i] = edge
	}

	return nodes, edges
}

// MarshalNeo4jJSON serializes to Neo4j-compatible JSON.
func (n *Node) MarshalNeo4jJSON() ([]byte, error) {
	neo4j := Neo4jNode{
		ID:         string(n.ID),
		Labels:     n.Labels,
		Properties: n.mergeInternalProperties(),
	}
	return valueconvert.PropertyJSON.Marshal(neo4j)
}

// mergeInternalProperties adds NornicDB-specific fields to properties.
func (n *Node) mergeInternalProperties() map[string]any {
	props := make(map[string]any)
	for k, v := range n.Properties {
		props[k] = v
	}

	// Add internal properties with _ prefix (Neo4j convention for system props)
	props["_createdAt"] = n.CreatedAt.Unix()
	props["_updatedAt"] = n.UpdatedAt.Unix()

	return props
}

// ExtractInternalProperties extracts NornicDB-specific fields from properties.
func (n *Node) ExtractInternalProperties() {
	if n.Properties == nil {
		return
	}

	if v, ok := valueconvert.Int64(n.Properties["_createdAt"], valueconvert.IntegerFloat); ok {
		n.CreatedAt = time.Unix(v, 0)
		delete(n.Properties, "_createdAt")
	}
	if v, ok := valueconvert.Int64(n.Properties["_updatedAt"], valueconvert.IntegerFloat); ok {
		n.UpdatedAt = time.Unix(v, 0)
		delete(n.Properties, "_updatedAt")
	}
	// Clean up legacy keys if present (from pre-1.1.0 exports).
	delete(n.Properties, "_decayScore")
	delete(n.Properties, "_lastAccessed")
	delete(n.Properties, "_accessCount")
}

// GetDefaultEmbedding returns the default embedding for a node, implementing
// migration behavior from ChunkEmbeddings to NamedEmbeddings.
//
// Migration behavior (temporary):
//   - If NamedEmbeddings["default"] exists, return it
//   - Otherwise, if ChunkEmbeddings has at least one vector, treat ChunkEmbeddings[0] as "default"
//   - Otherwise, return nil
//
// This allows backward compatibility with existing nodes that only have ChunkEmbeddings
// while transitioning to the new NamedEmbeddings model.
//
// Example:
//
//	node := &storage.Node{
//		ID: storage.NodeID("doc-1"),
//		NamedEmbeddings: map[string][]float32{
//			"default": []float32{0.1, 0.2, 0.3},
//		},
//	}
//	emb := node.GetDefaultEmbedding() // Returns []float32{0.1, 0.2, 0.3}
//
//	// Legacy node with ChunkEmbeddings
//	legacyNode := &storage.Node{
//		ID: storage.NodeID("doc-2"),
//		ChunkEmbeddings: [][]float32{{0.4, 0.5, 0.6}},
//	}
//	emb = legacyNode.GetDefaultEmbedding() // Returns []float32{0.4, 0.5, 0.6}
func (n *Node) GetDefaultEmbedding() []float32 {
	if n == nil {
		return nil
	}

	// First, check NamedEmbeddings["default"]
	if n.NamedEmbeddings != nil {
		if emb, ok := n.NamedEmbeddings["default"]; ok && len(emb) > 0 {
			return emb
		}
	}

	// Migration behavior: treat ChunkEmbeddings[0] as "default"
	if len(n.ChunkEmbeddings) > 0 && len(n.ChunkEmbeddings[0]) > 0 {
		return n.ChunkEmbeddings[0]
	}

	return nil
}

// HasChunkEmbeddings reports whether the node has chunk embedding vectors, loaded or left in
// storage (EmbeddedChunkCount).
func (n *Node) HasChunkEmbeddings() bool {
	return n != nil && EmbeddedChunkCount(n.ChunkEmbeddings, n.EmbedMeta) > 0
}

// EmbeddedChunkCount is how many chunks an embedding has: as many as are loaded or as its
// metadata states (chunk_count), whichever is more and in whichever type the number was decoded
// into. An embedding whose first loaded chunk is empty has none. It is the one rule for a whole
// node and for one that was read without its vectors, which states the number of those left out
// (EmbedMetaWithoutVectors). What the number cannot tell is that a chunk after the first is
// empty or missing.
func EmbeddedChunkCount(vectors [][]float32, meta map[string]any) int {
	stated := max(0, chunkCountFromMeta(meta))
	if len(vectors) == 0 {
		return stated
	}
	if len(vectors[0]) == 0 {
		return 0
	}
	loaded := len(vectors)
	for len(vectors[loaded-1]) == 0 {
		loaded--
	}
	return max(loaded, stated)
}

// DropVectors takes the vectors out of the node for a reader that does without them. Its metadata
// states how many chunks there were, so that everybody who asks for them gets the same answer.
func (n *Node) DropVectors() {
	n.EmbedMeta = EmbedMetaWithoutVectors(n)
	n.ChunkEmbeddings, n.NamedEmbeddings = nil, nil
}

// EmbedMetaWithoutVectors is the node's embedding metadata for a reader that does not get its
// vectors: it states their number (EmbeddedChunkCount). The metadata of the node itself stays as
// it is.
func EmbedMetaWithoutVectors(node *Node) map[string]any {
	if node == nil {
		return nil
	}
	count := EmbeddedChunkCount(node.ChunkEmbeddings, node.EmbedMeta)
	if len(node.ChunkEmbeddings) == 0 || max(0, chunkCountFromMeta(node.EmbedMeta)) == count {
		return node.EmbedMeta
	}
	meta := maps.Clone(node.EmbedMeta)
	if meta == nil {
		meta = make(map[string]any, 1)
	}
	meta["chunk_count"] = count
	return meta
}

// =============================================================================
// STREAMING INTERFACE
// =============================================================================

// StreamingEngine extends Engine with streaming iteration support.
// This is optional - engines that don't support streaming will use
// the default AllNodes/AllEdges with chunked processing.
type StreamingEngine interface {
	Engine

	// StreamNodes iterates over all nodes without loading all into memory.
	// The callback is called for each node. Return an error to stop iteration.
	// Returns nil on successful completion, context.Canceled on cancellation.
	StreamNodes(ctx context.Context, fn func(node *Node) error) error

	// StreamEdges iterates over all edges without loading all into memory.
	StreamEdges(ctx context.Context, fn func(edge *Edge) error) error

	// StreamNodeChunks iterates over nodes in chunks for batch processing.
	// More efficient than StreamNodes when processing in batches.
	StreamNodeChunks(ctx context.Context, chunkSize int, fn func(nodes []*Node) error) error
}

// ResolveStreamingEngine preserves streaming through transparent tracing
// decorators while retaining any namespace or transaction boundary. It does
// not claim the optional capability when the wrapped engine lacks it.
func ResolveStreamingEngine(engine Engine) (StreamingEngine, bool) {
	if streamer, ok := engine.(StreamingEngine); ok {
		return streamer, true
	}
	if traced, ok := engine.(*TracedEngine); ok {
		if inner, ok := ResolveStreamingEngine(traced.Engine); ok {
			return &tracedStreamingEngine{TracedEngine: traced, inner: inner}, true
		}
	}
	return nil, false
}

// NodeWithoutEmbeddingsStreamer streams complete node metadata and user
// properties without loading separately stored embeddings. Snapshot writers
// use this optional capability because embeddings are intentionally excluded
// from snapshot records and are regenerated by the search index.
type NodeWithoutEmbeddingsStreamer interface {
	StreamNodesWithoutEmbeddings(ctx context.Context, fn func(node *Node) error) error
}

// PrefixStreamingEngine extends StreamingEngine with namespace/key-prefix-aware
// streaming for efficient bounded scans on engines where IDs embed tenant/db
// prefixes. This avoids full-store scans followed by callback filtering.
type PrefixStreamingEngine interface {
	StreamingEngine

	// StreamNodesByPrefix streams only nodes whose IDs start with the given prefix.
	StreamNodesByPrefix(ctx context.Context, prefix string, fn func(node *Node) error) error
}

// NodeVisitor is a function called for each node during streaming.
type NodeVisitor func(node *Node) error

// EdgeVisitor is a function called for each edge during streaming.
type EdgeVisitor func(edge *Edge) error

// EngineUnwrapper is implemented by storage engines that decorate another
// Engine (WAL, Async, Namespaced, Composite, size-tracking and transaction
// wrappers). GetInnerEngine is the single canonical accessor for the wrapped
// engine. Callers that walk wrapper layers MUST use this interface (directly
// or via UnwrapEngine) instead of type-switching over accessor variants.
type EngineUnwrapper interface {
	GetInnerEngine() Engine
}

// UnwrapEngine peels decorator layers until reaching an engine that does not
// implement EngineUnwrapper. It returns the engine unchanged when it is not
// wrapped and never loops on self-referencing wrappers.
func UnwrapEngine(engine Engine) Engine {
	for {
		unwrapper, ok := engine.(EngineUnwrapper)
		if !ok {
			return engine
		}
		inner := unwrapper.GetInnerEngine()
		if inner == nil || inner == engine {
			return engine
		}
		engine = inner
	}
}

// EngineAlias is a type that embeds an engine and is that engine in everything it
// stores and reads. Only something around it differs, for example how it is closed.
type EngineAlias interface {
	AliasedEngine() Engine
}

// ConcreteEngine returns the engine that an alias stands for, and any other engine as it
// is. An operation that chooses its way by the type of the engine asks it first; an alias
// would otherwise get the way for unknown engines, without an error that says so.
func ConcreteEngine(engine Engine) Engine {
	for {
		alias, ok := engine.(EngineAlias)
		if !ok {
			return engine
		}
		engine = alias.AliasedEngine()
	}
}

// StreamChunkSize is the batch size of a streaming read.
const StreamChunkSize = 1000

// StreamNodesWithFallback provides streaming iteration with fallback.
// If the engine supports StreamingEngine, it uses that.
// Otherwise, it loads all nodes but processes them in chunks.
func StreamNodesWithFallback(ctx context.Context, engine Engine, chunkSize int, fn NodeVisitor) error {
	// Try streaming interface first
	if streamer, ok := ResolveStreamingEngine(engine); ok {
		return streamer.StreamNodes(ctx, fn)
	}

	// Fallback: load all but process in chunks to allow GC between
	nodes, err := engine.AllNodes(ctx)
	if err != nil {
		return err
	}

	for i, node := range nodes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if err := fn(node); err != nil {
			return err
		}

		// Hint GC every chunk. We intentionally do not mutate the backing slice
		// returned by the engine because some engines may reuse that storage.
		if chunkSize > 0 && (i+1)%chunkSize == 0 {
			// runtime.GC() // Optional: enable for aggressive GC
		}
	}

	return nil
}

// StreamEdgesWithFallback provides streaming iteration with fallback.
func StreamEdgesWithFallback(ctx context.Context, engine Engine, chunkSize int, fn EdgeVisitor) error {
	// Try streaming interface first
	if streamer, ok := ResolveStreamingEngine(engine); ok {
		return streamer.StreamEdges(ctx, fn)
	}

	// Fallback: load all but process in chunks
	edges, err := engine.AllEdges(ctx)
	if err != nil {
		return err
	}

	for _, edge := range edges {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		if err := fn(edge); err != nil {
			return err
		}

	}

	return nil
}

// NodeNeedsEmbedding checks if a node needs an embedding to be generated.
// Returns true if the node should have an embedding generated, false if it should be skipped.
//
// A node is skipped (returns false) if:
//   - It has an internal label (starts with '_')
//   - It already has an embedding
//   - It has the "embedding_skipped" property set
//   - It has a persisted permanent embedding failure
//
// Example:
//
//	for _, node := range nodes {
//	    if storage.NodeNeedsEmbedding(node) {
//	        generateEmbedding(node)
//	    }
//	}
func NodeNeedsEmbedding(node *Node) bool {
	if node == nil {
		return false
	}

	// Skip internal nodes (labels starting with _)
	for _, label := range node.Labels {
		if len(label) > 0 && label[0] == '_' {
			return false
		}
	}

	// Skip if node already has user-provided named embeddings (e.g., Qdrant vectors).
	// Managed embeddings are generated into ChunkEmbeddings by the embed worker.
	if len(node.NamedEmbeddings) > 0 {
		for _, emb := range node.NamedEmbeddings {
			if len(emb) > 0 {
				return false
			}
		}
	}

	// Skip if already has managed embeddings (ChunkEmbeddings).
	if node.HasChunkEmbeddings() {
		return false
	}

	// A provider can mark malformed or over-limit inputs as a permanent failure.
	// Content mutations clear EmbedMeta, making the node eligible again.
	if failed, _ := node.EmbedMeta["embedding_failed"].(bool); failed {
		return false
	}

	// Skip if already processed (marked as skipped due to no embeddable content)
	if _, skipped := node.Properties["embedding_skipped"]; skipped {
		return false
	}

	return true
}

// CountNodesWithLabel counts nodes with a specific label, using metadata when
// available and streaming otherwise. ctx must be nonnil and owns both paths.
func CountNodesWithLabel(ctx context.Context, engine Engine, label string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if stats, ok := engine.(LabelStatsEngine); ok {
		return stats.NodeCountByLabel(ctx, label)
	}

	var count int64
	var cancel bulkReadCancellation

	err := StreamNodesWithFallback(ctx, engine, 1000, func(node *Node) error {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		for _, l := range node.Labels {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			if l == label {
				count++
				break
			}
		}
		return nil
	})

	if err != nil {
		return 0, err
	}
	return count, nil
}

// CollectLabels collects all unique labels using streaming.
func CollectLabels(ctx context.Context, engine Engine) ([]string, error) {
	labelSet := make(map[string]struct{})

	err := StreamNodesWithFallback(ctx, engine, 1000, func(node *Node) error {
		for _, l := range node.Labels {
			labelSet[l] = struct{}{}
		}
		return nil
	})

	if err != nil {
		return nil, err
	}

	labels := make([]string, 0, len(labelSet))
	for l := range labelSet {
		labels = append(labels, l)
	}
	return labels, nil
}

// CollectEdgeTypes collects all unique edge types using streaming.
func CollectEdgeTypes(ctx context.Context, engine Engine) ([]string, error) {
	typeSet := make(map[string]struct{})

	err := StreamEdgesWithFallback(ctx, engine, 1000, func(edge *Edge) error {
		typeSet[edge.Type] = struct{}{}
		return nil
	})

	if err != nil {
		return nil, err
	}

	types := make([]string, 0, len(typeSet))
	for t := range typeSet {
		types = append(types, t)
	}
	return types, nil
}

// ExtractInternalProperties consumes graph-import metadata using the shared
// numeric reader. Both combined and JSON-lines imports use this contract.
func (edge *Edge) ExtractInternalProperties() {
	if confidence, ok := valueconvert.NumericFloat64(edge.Properties["_confidence"]); ok {
		edge.Confidence = confidence
		delete(edge.Properties, "_confidence")
	}
	if created, ok := valueconvert.Int64(edge.Properties["_createdAt"], valueconvert.IntegerFloat); ok {
		edge.CreatedAt = time.Unix(created, 0)
		delete(edge.Properties, "_createdAt")
	}
	if automatic, ok := edge.Properties["_autoGenerated"].(bool); ok {
		edge.AutoGenerated = automatic
		delete(edge.Properties, "_autoGenerated")
	}
}
