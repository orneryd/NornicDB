// Storage capability contracts for the production wrapper stack.
//
// The storage chain (BadgerEngine → WALEngine → AsyncEngine → NamespacedEngine,
// with MemoryEngine embedding BadgerEngine) must expose the same optional
// capabilities at every layer so callers that type-assert for a capability
// never silently fall back to a slower or incorrect path depending on which
// wrapper they hold (DIVERGENCE_REPORT.md §2: the pattern behind #420, #424,
// #473).
//
// The var-block below turns every missing forward into a compile error.
// NamespaceLister, NamespaceSchemaProvider, PrefixStatsEngine,
// NamespaceLabelStatsProvider, PropertyKeyRegistry, StartupMaintenanceStateEngine,
// MVCCMaintenanceEngine, TemporalMaintenanceEngine and StorageEventNotifier
// are declared in types.go; the four interfaces below complete the set of
// capabilities the report found forwarded unevenly.
package storage

import "context"

// NodeIterator streams every node in the engine view.
type NodeIterator interface {
	IterateNodes(fn func(*Node) bool) error
}

// EmbeddingCountProvider reports the pending embedding work-item count.
type EmbeddingCountProvider interface {
	PendingEmbeddingsCount() int
}

// Error-reporting capability contracts.
//
// CompositeEngine spans several constituent databases and can fail to open one
// of them. That failure needs an error channel the no-error capabilities above
// do not have, so the composite satisfies these forms instead. A caller that
// holds an arbitrary Engine must probe both forms rather than assume a single
// signature (see ReadGraphMutationVersion); treating the no-error assertion as
// the only capability test would silently drop the composite's capability.
type EmbeddingCountProviderWithError interface {
	PendingEmbeddingsCount() (int, error)
}

// NamespaceListerWithError reports the known namespaces, or the participant
// access failure that prevented a complete list.
type NamespaceListerWithError interface {
	ListNamespaces() ([]string, error)
}

// NamespaceSchemaProviderWithError resolves a namespace's schema, or reports
// the access failure of the constituent configured for that namespace.
type NamespaceSchemaProviderWithError interface {
	GetSchemaForNamespace(namespace string) (*SchemaManager, error)
}

// GraphMutationVersionProviderWithError reports a graph revision, or the
// participant access failure that prevented a complete revision.
type GraphMutationVersionProviderWithError interface {
	GraphMutationVersion() (uint64, bool, error)
}

// EmbeddingUpdater is removed: the worker's only writeback is the embedding
// sidecar (EmbeddingSidecarUpdater below, declared in
// badger_embedding_sidecar.go). Engines without it cannot write embeddings.

// Compile-time capability assertions: every production wrapper must expose the
// same optional capabilities as the inner engine. MemoryEngine satisfies these
// through its embedded *BadgerEngine, which is intentional.
var (
	_ ProjectedNodeReader            = (*BadgerEngine)(nil)
	_ ProjectedNodeReader            = (*WALEngine)(nil)
	_ ProjectedNodeReader            = (*NamespacedEngine)(nil)
	_ ProjectedNodeReader            = (*MemoryEngine)(nil)
	_ RelationshipEndpointChecker    = (*BadgerEngine)(nil)
	_ RelationshipEndpointChecker    = (*WALEngine)(nil)
	_ RelationshipEndpointChecker    = (*NamespacedEngine)(nil)
	_ RelationshipEndpointChecker    = (*MemoryEngine)(nil)
	_ NodeIterator                   = (*BadgerEngine)(nil)
	_ NodeIterator                   = (*WALEngine)(nil)
	_ NodeIterator                   = (*NamespacedEngine)(nil)
	_ NodeIterator                   = (*MemoryEngine)(nil)
	_ ReadSnapshotter                = (*BadgerEngine)(nil)
	_ ReadSnapshotter                = (*WALEngine)(nil)
	_ ReadSnapshotter                = (*NamespacedEngine)(nil)
	_ ReadSnapshotter                = (*MemoryEngine)(nil)
	_ ReadSnapshotter                = (*TracedEngine)(nil)
	_ EmbeddingCountProvider         = (*BadgerEngine)(nil)
	_ EmbeddingCountProvider         = (*WALEngine)(nil)
	_ EmbeddingCountProvider         = (*NamespacedEngine)(nil)
	_ EmbeddingCountProvider         = (*MemoryEngine)(nil)
	_ EmbeddingSidecarUpdater        = (*BadgerEngine)(nil)
	_ EmbeddingSidecarUpdater        = (*WALEngine)(nil)
	_ EmbeddingSidecarUpdater        = (*NamespacedEngine)(nil)
	_ EmbeddingSidecarUpdater        = (*MemoryEngine)(nil)
	_ EmbeddingFailureStreamer       = (*BadgerEngine)(nil)
	_ EmbeddingFailureStreamer       = (*WALEngine)(nil)
	_ EmbeddingFailureStreamer       = (*NamespacedEngine)(nil)
	_ EmbeddingFailureStreamer       = (*MemoryEngine)(nil)
	_ NamespaceLister                = (*BadgerEngine)(nil)
	_ NamespaceLister                = (*WALEngine)(nil)
	_ NamespaceLister                = (*NamespacedEngine)(nil)
	_ NamespaceLister                = (*MemoryEngine)(nil)
	_ NamespaceSchemaProvider        = (*BadgerEngine)(nil)
	_ NamespaceSchemaProvider        = (*WALEngine)(nil)
	_ NamespaceSchemaProvider        = (*NamespacedEngine)(nil)
	_ NamespaceSchemaProvider        = (*MemoryEngine)(nil)
	_ PrefixStatsEngine              = (*BadgerEngine)(nil)
	_ PrefixStatsEngine              = (*WALEngine)(nil)
	_ PrefixStatsEngine              = (*NamespacedEngine)(nil)
	_ PrefixStatsEngine              = (*MemoryEngine)(nil)
	_ PropertyKeyRegistry            = (*BadgerEngine)(nil)
	_ PropertyKeyRegistry            = (*WALEngine)(nil)
	_ PropertyKeyRegistry            = (*MemoryEngine)(nil)
	_ PropertyKeyLookup              = (*NamespacedEngine)(nil)
	_ NamespaceEdgeTypeStatsProvider = (*BadgerEngine)(nil)
	_ NamespaceEdgeTypeStatsProvider = (*WALEngine)(nil)
	_ NamespaceEdgeTypeStatsProvider = (*NamespacedEngine)(nil)
	_ NamespaceEdgeTypeStatsProvider = (*MemoryEngine)(nil)
	_ NamespaceEdgeTypeStatsProvider = (*TracedEngine)(nil)
	_ NamespaceLabelStatsProvider    = (*BadgerEngine)(nil)
	_ NamespaceLabelStatsProvider    = (*WALEngine)(nil)
	_ NamespaceLabelStatsProvider    = (*NamespacedEngine)(nil)
	_ NamespaceLabelStatsProvider    = (*MemoryEngine)(nil)
	_ CountStoreReadEngine           = (*BadgerEngine)(nil)
	_ CountStoreReadEngine           = (*WALEngine)(nil)
	_ CountStoreReadEngine           = (*NamespacedEngine)(nil)
	_ CountStoreReadEngine           = (*MemoryEngine)(nil)
	_ StartupMaintenanceStateEngine  = (*BadgerEngine)(nil)
	_ StartupMaintenanceStateEngine  = (*WALEngine)(nil)
	_ StartupMaintenanceStateEngine  = (*NamespacedEngine)(nil)
	_ StartupMaintenanceStateEngine  = (*MemoryEngine)(nil)
	_ MVCCMaintenanceEngine          = (*BadgerEngine)(nil)
	_ MVCCMaintenanceEngine          = (*WALEngine)(nil)
	_ MVCCMaintenanceEngine          = (*NamespacedEngine)(nil)
	_ MVCCMaintenanceEngine          = (*MemoryEngine)(nil)
	_ TemporalMaintenanceEngine      = (*BadgerEngine)(nil)
	_ TemporalMaintenanceEngine      = (*WALEngine)(nil)
	_ TemporalMaintenanceEngine      = (*NamespacedEngine)(nil)
	_ TemporalMaintenanceEngine      = (*MemoryEngine)(nil)
	_ StorageEventNotifier           = (*BadgerEngine)(nil)
	_ StorageEventNotifier           = (*WALEngine)(nil)
	_ StorageEventNotifier           = (*NamespacedEngine)(nil)
	_ StorageEventNotifier           = (*MemoryEngine)(nil)
	_ StoredEntityReader             = (*BadgerEngine)(nil)
	_ StoredEntityReader             = (*WALEngine)(nil)
	_ StoredEntityReader             = (*NamespacedEngine)(nil)
	_ StoredEntityReader             = (*MemoryEngine)(nil)
	_ ScopedStoredEntityReader       = (*BadgerEngine)(nil)
	_ ScopedStoredEntityReader       = (*WALEngine)(nil)
	_ ScopedStoredEntityReader       = (*MemoryEngine)(nil)
	_ EventSubscriber                = (*BadgerEngine)(nil)
	_ EventSubscriber                = (*WALEngine)(nil)
	_ EventSubscriber                = (*NamespacedEngine)(nil)
	_ EventSubscriber                = (*MemoryEngine)(nil)
	_ EventSubscriber                = (*TracedEngine)(nil)
	_ EventSubscriber                = (*CompositeEngine)(nil)
	_ ProjectedNodeReader            = (*CompositeEngine)(nil)
	_ NodeIterator                   = (*CompositeEngine)(nil)
	_ EmbeddingSidecarUpdater        = (*CompositeEngine)(nil)
	_ StartupMaintenanceStateEngine  = (*CompositeEngine)(nil)
	_ MVCCMaintenanceEngine          = (*CompositeEngine)(nil)
	_ TemporalMaintenanceEngine      = (*CompositeEngine)(nil)
	_ StorageEventNotifier           = (*CompositeEngine)(nil)
	_ MVCCVisibilityEngine           = (*CompositeEngine)(nil)
	_ MVCCIndexedVisibilityEngine    = (*CompositeEngine)(nil)
	_ MVCCHeadEngine                 = (*CompositeEngine)(nil)
	_ MVCCLifecycleEngineWithError   = (*CompositeEngine)(nil)
	_ MVCCLifecycleScheduleEngine    = (*CompositeEngine)(nil)
	_ LabelNodeIDLookupEngine        = (*CompositeEngine)(nil)
	_ MVCCLatestEffectiveEngine      = (*WALEngine)(nil)
	_ MVCCLatestEffectiveEngine      = (*NamespacedEngine)(nil)
	_ MVCCLatestEffectiveEngine      = (*CompositeEngine)(nil)
)

// CompositeEngine reports the participant it cannot open instead of partial
// data for these four capabilities, so it asserts their error-reporting forms
// here and is deliberately absent from their no-error assertions above.
var (
	_ EmbeddingCountProviderWithError       = (*CompositeEngine)(nil)
	_ NamespaceListerWithError              = (*CompositeEngine)(nil)
	_ NamespaceSchemaProviderWithError      = (*CompositeEngine)(nil)
	_ GraphMutationVersionProviderWithError = (*CompositeEngine)(nil)
)

// Wrapper contract: every production engine type must satisfy the full Engine
// contract and, when it decorates another engine, expose the canonical
// EngineUnwrapper accessor. A type that drops a method fails the build instead
// of surfacing a runtime ErrNotImplemented from a wrapper layer.
var (
	_ Engine          = (*BadgerEngine)(nil)
	_ Engine          = (*WALEngine)(nil)
	_ Engine          = (*NamespacedEngine)(nil)
	_ Engine          = (*MemoryEngine)(nil)
	_ Engine          = (*CompositeEngine)(nil)
	_ Engine          = (*RemoteEngine)(nil)
	_ EngineUnwrapper = (*WALEngine)(nil)
	_ EngineUnwrapper = (*NamespacedEngine)(nil)
	_ EngineUnwrapper = (*CompositeEngine)(nil)
	_ EngineUnwrapper = (*TracedEngine)(nil)
)

// RelationshipEndpointVisible forwards to the underlying engine; WAL adds no
// overlay.
func (w *WALEngine) RelationshipEndpointVisible(id NodeID) (visible, answered bool) {
	return relationshipEndpointVisibility(w.engine, id)
}

// GetNodeProjected forwards the projected read to the underlying engine. WAL
// adds no overlay, so a plain forward preserves parity with GetNode.
func (w *WALEngine) GetNodeProjected(ctx context.Context, id NodeID, properties []string) (*Node, error) {
	return GetNodeProjectedThrough(ctx, w.engine, id, properties)
}

// GetNodeProjectedThrough reads a projected node through a single engine: a
// projection-capable reader serves the read directly, and any other engine
// serves a full read that is projected on the way out. Async, WAL and the
// composite constituent scan share this tail, so reader preference and error
// propagation cannot drift between wrappers.
func GetNodeProjectedThrough(ctx context.Context, engine Engine, id NodeID, properties []string) (*Node, error) {
	if reader, ok := engine.(ProjectedNodeReader); ok {
		return reader.GetNodeProjected(ctx, id, properties)
	}
	node, err := engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	return projectCachedNodeForRead(node, properties, false), nil
}

// Event-callback registration forwards. WAL does not translate IDs, so the
// callback receives exactly what the inner engine emits.
func (w *WALEngine) OnNodeCreated(callback NodeEventCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnNodeCreated(callback)
	}
}

func (w *WALEngine) OnNodeUpdated(callback NodeEventCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnNodeUpdated(callback)
	}
}

func (w *WALEngine) OnNodeDeleted(callback NodeDeleteCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnNodeDeleted(callback)
	}
}

func (w *WALEngine) OnEdgeCreated(callback EdgeEventCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnEdgeCreated(callback)
	}
}

func (w *WALEngine) OnEdgeUpdated(callback EdgeEventCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnEdgeUpdated(callback)
	}
}

func (w *WALEngine) OnEdgeDeleted(callback EdgeDeleteCallback) {
	if notifier, ok := w.engine.(StorageEventNotifier); ok {
		notifier.OnEdgeDeleted(callback)
	}
}

var _ = context.Background // keep context import for parity with types.go declarations
