package cypher

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// profileKindNodeIndexSeek names a property-index read a PROFILE statement
// actually performed: the plan operator that claims an index seek.
const profileKindNodeIndexSeek = "NodeIndexSeek"

// The mutation-request kinds name the native staging request a statement
// actually issued: one create, update or delete of a node or a relationship.
// A request is not a physical write - the transaction stages the entity and
// the commit decides what reaches storage - so each call is one request (one
// hit), and it contributed one acknowledged row only when the transaction
// returned no error. A cascade stays one node-deletion request: the
// relationships the transaction deletes with their node are not requests of
// their own.
const (
	profileKindNodeCreateRequest              = "NodeCreateRequest"
	profileKindNodeUpdateRequest              = "NodeUpdateRequest"
	profileKindNodeDeleteRequest              = "NodeDeleteRequest"
	profileKindRelationshipCreateRequest      = "RelationshipCreateRequest"
	profileKindRelationshipCreateBatchRequest = "RelationshipCreateBatchRequest"
	profileKindRelationshipUpdateRequest      = "RelationshipUpdateRequest"
	profileKindRelationshipDeleteRequest      = "RelationshipDeleteRequest"
)

// profileKindRelationshipBetweenSeek names the relationships-between-two-nodes
// read a relationship MERGE performs to decide whether its pattern already
// exists: the between-endpoints read of its identity lookup, not a traversal
// expansion. One record holds every relationship the read returned.
const profileKindRelationshipBetweenSeek = "RelationshipBetweenSeek"

// profileRelationshipBetweenRead records the relationships one
// between-endpoints read returned: each relationship the read handed over is
// one entity read and one row, and a read that failed returned none. The read
// is the acquisition itself, so a MERGE row the identity cache answers from
// memory reports nothing for it - it performed no read.
func profileRelationshipBetweenRead(ctx context.Context, edges []*storage.Edge, err error) {
	if err != nil {
		return
	}
	queryprofile.EntityPopulation(ctx, profileKindRelationshipBetweenSeek, "", edges)
}

// propertyIndexLookup is the one lookup of label's property = value. In an
// explicit transaction it takes the entries of its pinned cut, then merges that
// transaction's own writes. When storage cannot give them, for example for an
// index filled after BEGIN, the pinned label scan decides.
func propertyIndexLookup(ctx context.Context, engine storage.Engine, schema *storage.SchemaManager, label, property string, value interface{}) ([]storage.NodeID, error) {
	return readPropertyIndex(ctx, engine, schema, label, property, value, true)
}

// scanUnavailable lets point seeks use the graph view immediately. The batch
// prefetch combines unavailable keys into its existing single label scan.
func readPropertyIndex(ctx context.Context, engine storage.Engine, schema *storage.SchemaManager, label, property string, value interface{}, scanUnavailable bool) ([]storage.NodeID, error) {
	wrapper, transactional := engine.(*transactionStorageWrapper)
	pinnedSnapshot := transactional && wrapper.owner != nil
	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, label, property, value)
	if err != nil {
		return nil, err
	}
	if !available {
		if scanUnavailable {
			return scanPropertyMatches(ctx, engine, label, []string{property}, []interface{}{value})
		}
		return nil, nil
	}
	if pinnedSnapshot {
		var complete bool
		ids, complete, err = wrapper.tx.ReconcileNodeIndexCandidates(ctx, ids, label, []string{property}, []interface{}{value})
		if err != nil {
			return nil, err
		}
		if !complete {
			return scanPropertyMatches(ctx, wrapper, label, []string{property}, []interface{}{value})
		}
	}
	if transactional {
		ids, err = wrapper.tx.MergePendingPropertyMatches(ctx, ids, label, property, value)
		if err != nil {
			return nil, err
		}
	}
	// A PROFILE statement counts the entries this lookup returned and the one
	// lookup that returned them, after the transaction's own pending writes are
	// merged in. The nodes those entries name are read afterwards by the point
	// reader, which counts them itself; a seek the planner rejected or only
	// estimated reaches no lookup and counts nothing.
	if profileRuntimeFromContext(ctx) != nil {
		queryprofile.Access(ctx, profileKindNodeIndexSeek, label+"("+property+")").Add(int64(len(ids)), 1+int64(len(ids)))
	}
	return ids, nil
}

// compositeIndexLookup is the composite-index counterpart of
// propertyIndexLookup: a full or prefix lookup against committed state, with
// the transaction's own pending node writes merged in. full selects LookupFull
// (all index properties equal) over LookupPrefix (leading properties equal).
func compositeIndexLookup(ctx context.Context, engine storage.Engine, schema *storage.SchemaManager, idx *storage.CompositeIndex, values []interface{}, full bool) ([]storage.NodeID, error) {
	wrapper, transactional := engine.(*transactionStorageWrapper)
	pinnedSnapshot := transactional && wrapper.owner != nil && idx != nil && len(values) > 0 && len(values) <= len(idx.Properties) && (!full || len(values) == len(idx.Properties))
	ids, err := schema.CompositeIndexLookup(ctx, idx, values, full)
	if err != nil {
		return nil, err
	}
	if pinnedSnapshot {
		var complete bool
		ids, complete, err = wrapper.tx.ReconcileNodeIndexCandidates(ctx, ids, idx.Label, idx.Properties[:len(values)], values)
		if err != nil {
			return nil, err
		}
		if !complete {
			return scanPropertyMatches(ctx, wrapper, idx.Label, idx.Properties[:len(values)], values)
		}
	}
	if transactional {
		ids, err = wrapper.tx.MergePendingCompositeMatches(ctx, ids, idx.Label, idx.Properties, values)
		if err != nil {
			return nil, err
		}
	}
	// The composite counterpart of propertyIndexLookup's count: the entries the
	// index returned and the one lookup, named by the index that answered it.
	if profileRuntimeFromContext(ctx) != nil {
		queryprofile.Access(ctx, profileKindNodeIndexSeek, idx.Label+"("+strings.Join(idx.Properties, ",")+")").Add(int64(len(ids)), 1+int64(len(ids)))
	}
	return ids, nil
}

// scanPropertyMatches uses the request's graph view when a posting cannot
// describe it. A transaction view includes its snapshot and staged writes.
func scanPropertyMatches(ctx context.Context, engine storage.Engine, label string, properties []string, values []interface{}) ([]storage.NodeID, error) {
	nodes, err := engine.GetNodesByLabel(ctx, label)
	if err != nil {
		return nil, err
	}
	var ids []storage.NodeID
	for _, node := range nodes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		match := true
		for i, property := range properties {
			if !compareValues(node.Properties[property], values[i]) {
				match = false
				break
			}
		}
		if match {
			ids = append(ids, storage.NodeID(storage.QualifiedEntityID(engine, string(node.ID))))
		}
	}
	return ids, nil
}

// propertyIndexValueCount is the length of the posting propertyIndexLookup
// reads for value, counted without copying it: the committed and pending
// entries (SchemaManager.PropertyIndexValueCount) plus, inside a
// transaction, the transaction's own pending nodes with the value. It is an
// upper bound on propertyIndexLookup's result, and the estimate a planner
// compares index seeks by. indexed is false when the lookup cannot use the
// index for value.
func propertyIndexValueCount(ctx context.Context, engine storage.Engine, schema *storage.SchemaManager, label, property string, value interface{}) (int, bool, error) {
	count, indexed, err := schema.PropertyIndexValueCount(ctx, label, property, value)
	if err != nil || !indexed {
		return 0, indexed, err
	}
	if wrapper, transactional := engine.(*transactionStorageWrapper); transactional {
		pending, err := wrapper.tx.PendingPropertyMatchCount(ctx, label, property, value)
		if err != nil {
			return 0, false, err
		}
		count += pending
	}
	return count, true, nil
}

// compositeIndexValueCount is propertyIndexValueCount for a compositeIndexLookup
// read.
func compositeIndexValueCount(ctx context.Context, engine storage.Engine, schema *storage.SchemaManager, idx *storage.CompositeIndex, values []interface{}, full bool) (int, bool, error) {
	count, indexed, err := schema.CompositeIndexValueCount(ctx, idx, values, full)
	if err != nil || !indexed {
		return 0, indexed, err
	}
	if wrapper, transactional := engine.(*transactionStorageWrapper); transactional {
		pending, err := wrapper.tx.PendingCompositeMatchCount(ctx, idx.Label, idx.Properties, values)
		if err != nil {
			return 0, false, err
		}
		count += pending
	}
	return count, true, nil
}

// labellessPropertyIndexUsable reports whether a pattern without a label may
// take its candidates from the property indexes read through engine. The
// indexes are per label, so their union for a property lists only the nodes
// that carry an indexed label. A committed lookup is complete only when an
// indexed label covers the namespace. Transaction counts use their pinned
// snapshot and staged delta; if a peer commit invalidates the count proof,
// the transaction counts its visible rows instead.
func labellessPropertyIndexUsable(ctx context.Context, engine storage.Engine, labels ...string) bool {
	if ctx.Err() != nil {
		return false
	}
	stats, supported := engine.(storage.LabelStatsEngine)
	if !supported || len(labels) == 0 {
		return false
	}
	total, err := engine.NodeCount(ctx)
	if err != nil {
		return false
	}
	for _, label := range labels {
		count, err := stats.NodeCountByLabel(ctx, label)
		if err == nil && count == total {
			return true
		}
	}
	return false
}

// orderedPropertyIndexSchema returns the schema whose property indexes can
// answer an ordered or not-null index scan through engine, or nil when they
// can't: inside a transaction that has written nodes, the order of the
// committed index isn't the transaction's order, so those scans read the
// transaction's merged label scan instead. A transaction that has written no
// nodes reads the index, as an auto-commit statement does.
func orderedPropertyIndexSchema(engine storage.Engine) *storage.SchemaManager {
	if wrapper, transactional := engine.(*transactionStorageWrapper); transactional && wrapper.tx.HasPendingNodeMutations() {
		return nil
	}
	return engine.GetSchema()
}

// transactionStorageWrapper wraps a BadgerTransaction to implement storage.Engine
// for use in implicit transaction execution. It routes writes through the transaction
// (for atomicity/rollback) and reads through the underlying engine (for performance).
type transactionStorageWrapper struct {
	statement           atomic.Pointer[compositeStatement]
	resolvedMode        atomic.Pointer[resolvedStatementMode]
	readScope           atomic.Pointer[executionReadScope]
	owner               *TransactionContext
	tx                  *storage.BadgerTransaction
	underlying          storage.Engine // For read operations not supported by transaction
	schema              *storage.SchemaManager
	commitActions       []func(context.Context) error
	namespace           string
	separator           string
	namespacePrefix     string
	namespacePrefixOnce sync.Once
	mutatedNodeIDs      map[string]struct{}
	mutatedNodeIDsMu    sync.Mutex
	nodeNotifications   []nodeNotification

	// vectorPublications are the vector indexes this transaction creates; their
	// populations begin at its commit (vector_index_publication.go).
	vectorPublications []*vectorIndexPublication

	// searchNodeRefreshes and searchEdgeRefreshes are what the transaction
	// changed for search. Search reads them back once the commit makes them
	// visible (refreshSearchAfterCommit), and never after a rollback.
	searchRefreshMu     sync.Mutex
	searchNodeRefreshes map[storage.NodeID]struct{}
	searchEdgeRefreshes map[storage.EdgeID]struct{}

	// txNodeLookupCache scopes the executor's MERGE/MATCH lookup cache to
	// this single transaction. Concurrent transactions get distinct
	// wrappers — and therefore distinct caches — so a peer's uncommitted
	// node-ID mapping cannot leak into this transaction's read set via
	// store.GetNode(...) inside tx.badgerTx (which would otherwise put
	// the peer's node key into Badger's SSI read set and convert a
	// constraint violation into a generic Transaction Conflict). Within
	// a single transaction the cache is shared across re-entries that
	// reuse the same wrapper, so multi-clause queries still benefit
	// from the cross-clause speedup.
	txNodeLookupCache   map[string]*storage.Node
	txNodeLookupCacheMu *sync.RWMutex
}

// PropertyKeyKnown reports whether a write in the transaction's database has
// stored a value under name (storage.PropertyKeyLookup), from the engine the
// transaction reads through.
func (w *transactionStorageWrapper) PropertyKeyKnown(name string) bool {
	if lookup, ok := w.underlying.(storage.PropertyKeyLookup); ok {
		return lookup.PropertyKeyKnown(name)
	}
	registry, ok := w.underlying.(storage.PropertyKeyRegistry)
	return ok && registry.PropertyKeyKnownInNamespace(w.namespace, name)
}

func (w *transactionStorageWrapper) Namespace() string {
	if w == nil {
		return ""
	}
	return w.namespace
}

func (w *transactionStorageWrapper) initNamespacePrefix() {
	w.namespacePrefixOnce.Do(func() {
		if w.namespace != "" {
			w.namespacePrefix = w.namespace + w.separator
		}
	})
}

// ensureNodeLookupCacheLocked lazily initializes the wrapper's MERGE/MATCH
// lookup cache, seeding it once from the parent executor's committed
// entries. The cache exists for the lifetime of the transaction; on
// commit, executor code drains it back into the parent executor via
// promoteNodeLookupCacheTo, on rollback the wrapper is discarded and the
// cache with it. Subsequent calls (e.g. recursive Execute re-entry on
// the same wrapper) are no-ops, so the in-tx state survives across
// multi-clause queries.
func (w *transactionStorageWrapper) ensureNodeLookupCacheLocked(seedFrom *StorageExecutor) {
	if w.txNodeLookupCacheMu != nil && w.txNodeLookupCache != nil {
		return
	}
	w.txNodeLookupCacheMu = &sync.RWMutex{}
	// Lazy-sized map: autocommit transactions rarely touch more than a
	// handful of nodes, and an eager 1000-bucket table was ~5% of TCK
	// allocation space per statement (#48).
	w.txNodeLookupCache = make(map[string]*storage.Node)
	if seedFrom == nil {
		return
	}
	srcMu := seedFrom.nodeLookupCacheLock()
	srcMu.RLock()
	for k, v := range seedFrom.nodeLookupCache {
		w.txNodeLookupCache[k] = v
	}
	srcMu.RUnlock()
}

func (w *transactionStorageWrapper) GetInnerEngine() storage.Engine {
	if w == nil {
		return nil
	}
	return w.underlying
}

func (w *transactionStorageWrapper) markMutatedNodeID(id storage.NodeID) {
	if id == "" || w.mutatedNodeIDs == nil {
		return
	}
	w.mutatedNodeIDsMu.Lock()
	w.mutatedNodeIDs[string(id)] = struct{}{}
	w.mutatedNodeIDsMu.Unlock()
}

func (w *transactionStorageWrapper) deferSearchRefresh(node storage.NodeID, edge storage.EdgeID) {
	w.searchRefreshMu.Lock()
	defer w.searchRefreshMu.Unlock()
	if node != "" {
		if w.searchNodeRefreshes == nil {
			w.searchNodeRefreshes = make(map[storage.NodeID]struct{})
		}
		w.searchNodeRefreshes[node] = struct{}{}
	}
	if edge != "" {
		if w.searchEdgeRefreshes == nil {
			w.searchEdgeRefreshes = make(map[storage.EdgeID]struct{})
		}
		w.searchEdgeRefreshes[edge] = struct{}{}
	}
}

func (w *transactionStorageWrapper) takeSearchRefreshes() (map[storage.NodeID]struct{}, map[storage.EdgeID]struct{}) {
	w.searchRefreshMu.Lock()
	defer w.searchRefreshMu.Unlock()
	nodes, edges := w.searchNodeRefreshes, w.searchEdgeRefreshes
	w.searchNodeRefreshes, w.searchEdgeRefreshes = nil, nil
	return nodes, edges
}

func (w *transactionStorageWrapper) snapshotMutatedNodeIDs() map[string]struct{} {
	if len(w.mutatedNodeIDs) == 0 {
		return nil
	}
	w.mutatedNodeIDsMu.Lock()
	defer w.mutatedNodeIDsMu.Unlock()
	out := make(map[string]struct{}, len(w.mutatedNodeIDs))
	for id := range w.mutatedNodeIDs {
		out[id] = struct{}{}
	}
	return out
}

func (w *transactionStorageWrapper) clearMutatedNodeIDs(processed map[string]struct{}) {
	if len(processed) == 0 || len(w.mutatedNodeIDs) == 0 {
		return
	}
	w.mutatedNodeIDsMu.Lock()
	for id := range processed {
		delete(w.mutatedNodeIDs, id)
	}
	w.mutatedNodeIDsMu.Unlock()
}

// Write operations - go through transaction for atomicity
func (w *transactionStorageWrapper) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	return w.createNodes(ctx, []*storage.Node{node}, false)
}

// CreateMintedNode is CreateNode for a node whose ID the executor minted
// (generateID); see storage.BadgerTransaction.CreateMintedNode.
func (w *transactionStorageWrapper) CreateMintedNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	return w.createNodes(ctx, []*storage.Node{node}, true)
}

func (w *transactionStorageWrapper) UpdateNode(ctx context.Context, updateRequest storage.NodeUpdateRequest) error {
	node := updateRequest.After
	if node == nil {
		return storage.ErrInvalidData
	}
	if err := w.GetSchema().RegisterTokens(ctx, node.Labels, nil); err != nil {
		return err
	}
	w.initNamespacePrefix()
	// The one native node-update request this statement made, acknowledged by
	// the transaction's own return. A SET route that skips persistence reaches
	// no request here, so it reports none.
	counter := queryprofile.Access(ctx, profileKindNodeUpdateRequest, "")
	w.wroteNode(ctx, node.ID)
	err := w.tx.UpdateGraphNodeInScope(ctx, w.namespacePrefix, updateRequest)
	queryprofile.RequestResult(counter, err)
	if err == nil {
		w.markMutatedNodeID(node.ID)
	}
	return err
}

func (w *transactionStorageWrapper) DeleteNode(ctx context.Context, id storage.NodeID) error {
	return w.DeleteGraphNode(ctx, id, storage.CascadeEdges)
}

// DeleteGraphNode applies a transactional deletion policy in this namespace.
// It is the one owner of the node-deletion request: the relationships a
// cascade deletes with their node stay part of that one request.
func (w *transactionStorageWrapper) DeleteGraphNode(ctx context.Context, id storage.NodeID, mode storage.NodeDeletionMode) error {
	counter := queryprofile.Access(ctx, profileKindNodeDeleteRequest, "")
	w.wroteNode(ctx, id)
	err := w.tx.DeleteGraphNode(ctx, w.prefixNodeID(id), mode)
	queryprofile.RequestResult(counter, err)
	return err
}

// IncidentEdges is BadgerTransaction.IncidentEdges for this wrapper's
// namespace (storage.IncidentEdgeLister). It is a bulk read, so ctx is the
// caller's: it reaches the native incidence read and this wrapper's projection,
// and a canceled request returns its own error with no partial list.
func (w *transactionStorageWrapper) IncidentEdges(ctx context.Context, nodeID storage.NodeID) ([]*storage.Edge, error) {
	edges, err := w.tx.IncidentEdges(ctx, w.prefixNodeID(nodeID))
	return projectTransactionRead(ctx, w, edges, err, readOwnAdjacency)
}

func (w *transactionStorageWrapper) CreateEdge(ctx context.Context, edge *storage.Edge) error {
	return w.createEdges(ctx, []*storage.Edge{edge}, false)
}

// CreateMintedEdge is CreateEdge for a relationship whose ID the executor
// minted (generateID).
func (w *transactionStorageWrapper) CreateMintedEdge(ctx context.Context, edge *storage.Edge) error {
	return w.createEdges(ctx, []*storage.Edge{edge}, true)
}

// EdgeCreateWasNoOp exposes the transaction's read-only hidden-ID candidate
// disposition in user-ID space. It does not unwrap or route a mutation around
// any engine layer; the Badger commit remains the sole identity owner.
func (w *transactionStorageWrapper) EdgeCreateWasNoOp(id storage.EdgeID) bool {
	if w == nil || w.tx == nil {
		return false
	}
	return w.tx.EdgeCreateWasNoOp(w.prefixEdgeID(id))
}

// DeleteEdge is the one owner of the relationship-deletion request.
func (w *transactionStorageWrapper) DeleteEdge(ctx context.Context, id storage.EdgeID) error {
	counter := queryprofile.Access(ctx, profileKindRelationshipDeleteRequest, "")
	w.wroteEdge(ctx, id)
	err := w.tx.DeleteEdge(ctx, w.prefixEdgeID(id))
	queryprofile.RequestResult(counter, err)
	return err
}

// Read operations - transaction supports GetNode, forward others to underlying
func (w *transactionStorageWrapper) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := w.tx.GetNode(ctx, w.prefixNodeID(id))
	if err != nil {
		return nil, err
	}
	if w.namespace == "" {
		return node, nil
	}
	return w.toUserNode(node), nil
}

// GetQueryNode implements storage.QueryNodeReader in the wrapper's
// namespace. Metadata rows exclude resident pending vectors as well as
// separately stored vectors; full-image consumers use GetNode.
func (w *transactionStorageWrapper) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	node, err := w.tx.GetQueryNodeForMetadataRows(ctx, w.prefixNodeID(id))
	if err != nil {
		return nil, err
	}
	if w.namespace == "" {
		return node, nil
	}
	return w.toUserNode(node), nil
}

// GetNodeProjected implements storage.ProjectedNodeReader in the wrapper's
// namespace, decoding only the requested properties (see
// BadgerTransaction.GetNodeProjected). Traversals use it with an empty
// property list to read an endpoint's labels without its properties (#1110).
func (w *transactionStorageWrapper) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	node, err := w.tx.GetNodeProjected(ctx, w.prefixNodeID(id), properties)
	if err != nil {
		return nil, err
	}
	if w.namespace == "" {
		return node, nil
	}
	return w.toUserNode(node), nil
}

// RelationshipEndpointVisible answers for the transaction, in its namespace.
func (w *transactionStorageWrapper) RelationshipEndpointVisible(id storage.NodeID) (visible, answered bool) {
	return w.tx.RelationshipEndpointVisible(w.prefixNodeID(id))
}

func (w *transactionStorageWrapper) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if w.namespace == "" {
		return w.tx.GetEdge(ctx, id)
	}
	edge, err := w.tx.GetEdge(ctx, w.prefixEdgeID(id))
	if err != nil {
		return nil, err
	}
	return w.toUserEdge(edge), nil
}

func (w *transactionStorageWrapper) UpdateEdge(ctx context.Context, updateRequest storage.EdgeUpdateRequest) error {
	edge := updateRequest.After
	if edge == nil {
		return storage.ErrInvalidData
	}
	if err := w.GetSchema().RegisterTokens(ctx, nil, []string{edge.Type}); err != nil {
		return err
	}
	request := updateRequest
	if w.namespace != "" {
		w.initNamespacePrefix()
		request = updateRequest.InScope(w.namespacePrefix)
	}
	// The one native relationship-update request this statement made; a SET
	// route that skips persistence reaches no request and reports none.
	counter := queryprofile.Access(ctx, profileKindRelationshipUpdateRequest, "")
	w.wroteEdge(ctx, edge.ID)
	err := w.tx.UpdateEdge(ctx, request)
	queryprofile.RequestResult(counter, err)
	return err
}

func (w *transactionStorageWrapper) GetNodesByLabel(ctx context.Context, label string) ([]*storage.Node, error) {
	nodes, err := w.tx.GetNodesByLabel(ctx, label)
	return projectTransactionRead(ctx, w, nodes, err, readScanned)
}

// StreamNodesByLabelProjected keeps labelled MATCH reads on the transaction's
// pinned snapshot while preserving the storage iterator's early-stop signal.
// Namespace conversion happens per visited node, so unconsumed nodes are never
// copied into a transaction-local result slice.
func (w *transactionStorageWrapper) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	return w.streamNodesByLabelProjected(ctx, label, properties, false, visit)
}

func (w *transactionStorageWrapper) streamNodesByLabelProjected(ctx context.Context, label string, properties []string, stored bool, visit func(*storage.Node) error) error {
	if visit == nil {
		return storage.ErrInvalidData
	}
	stream := w.tx.StreamNodesByLabelProjected
	if stored {
		stream = w.tx.StreamStoredNodesByLabelProjected
	}
	return stream(ctx, label, properties, func(node *storage.Node) error {
		if node == nil {
			return nil
		}
		if w.namespace == "" {
			return visit(node)
		}
		if !strings.HasPrefix(string(node.ID), w.namespace+w.separator) {
			return nil
		}
		// Streaming readers treat nodes as immutable, matching
		// NamespacedEngine.StreamNodesByLabelProjected. Strip only the ID
		// prefix here; a second deep property copy would make every explicit
		// transaction scan allocate once more per visited node.
		out := *node
		out.ID = w.unprefixNodeID(out.ID)
		{
			metadata := out.RuntimeMetadata()
			metadata.Database = w.namespace
			out.SetRuntimeMetadata(metadata)
		}
		return visit(&out)
	})
}

// StreamNodesWithOptions satisfies the storage.Engine streaming contract on the
// transaction view: the transaction's snapshot overlaid with its pending
// writes, streamed by BadgerTransaction.StreamNodesWithOptions with the
// caller's projection, PropertyFilter and prefix (within this wrapper's
// namespace). Materialising AllNodes here decoded every node in full for a
// label-less match inside a transaction (#824).
func (w *transactionStorageWrapper) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, fn func(*storage.Node) error) error {
	if fn == nil {
		return storage.ErrInvalidData
	}
	if w.tx != nil {
		physical := opts
		if w.namespace != "" {
			w.initNamespacePrefix()
			physical.Prefix = w.namespacePrefix
			if opts.Prefix != "" {
				physical.Prefix += opts.Prefix
			}
		}
		return w.tx.StreamNodesWithOptions(ctx, physical, func(node *storage.Node) error {
			if w.namespace == "" {
				return fn(node)
			}
			// Streamed nodes are read-only for the caller, as in
			// StreamNodesByLabelProjected: strip the ID prefix on a shallow copy.
			out := *node
			out.ID = w.unprefixNodeID(out.ID)
			{
				metadata := out.RuntimeMetadata()
				metadata.Database = w.namespace
				out.SetRuntimeMetadata(metadata)
			}
			return fn(&out)
		})
	}
	nodes, err := w.AllNodes(ctx)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if node == nil {
			continue
		}
		if opts.Prefix != "" && !strings.HasPrefix(string(node.ID), opts.Prefix) {
			continue
		}
		out := node
		switch {
		case opts.Projection != nil:
			out = copyNodeProjected(node, opts.Projection)
		case opts.StripEmbeddings || (!opts.WithEmbeddings && !opts.ApplyDecayFilter):
			out = copyNodeWithoutEmbeddingVectors(node)
		}
		if err := fn(out); err != nil {
			if err == storage.ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// copyNodeProjected returns a node carrying only the requested user properties.
func copyNodeProjected(node *storage.Node, properties []string) *storage.Node {
	out := *node
	out.Properties = make(map[string]interface{}, len(properties))
	for _, property := range properties {
		if value, ok := node.Properties[property]; ok {
			out.Properties[property] = value
		}
	}
	return &out
}

// copyNodeWithoutEmbeddingVectors returns a node with embedding vector payloads
// removed while retaining metadata and user properties.
func copyNodeWithoutEmbeddingVectors(node *storage.Node) *storage.Node {
	out := *node
	out.ChunkEmbeddings = nil
	out.NamedEmbeddings = nil
	return &out
}

func (w *transactionStorageWrapper) GetFirstNodeByLabel(ctx context.Context, label string) (*storage.Node, error) {
	return storage.FirstNodeResult(w.GetNodesByLabel(ctx, label))
}

func (w *transactionStorageWrapper) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(storage.NodeID) bool) error {
	if visit == nil {
		return nil
	}
	if !w.tx.HasPendingNodeMutations() {
		if lookup, ok := w.underlying.(storage.LabelNodeIDLookupEngine); ok {
			return lookup.ForEachNodeIDByLabel(ctx, label, visit)
		}
	}

	nodes, err := w.GetNodesByLabel(ctx, label)
	if err != nil {
		return err
	}
	for _, node := range nodes {
		if node == nil {
			continue
		}
		if !visit(node.ID) {
			return nil
		}
	}
	return nil
}

// ReadAdjacentEdges answers one adjacent-edge request from the transaction's
// live, pending-inclusive view in its namespace.
func (w *transactionStorageWrapper) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	return w.adjacentEdges(ctx, request, false)
}

// ReadStoredAdjacentEdges answers the same request over the transaction's
// physically stored relationships.
func (w *transactionStorageWrapper) ReadStoredAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	return w.adjacentEdges(ctx, request, true)
}

// MatchEdgesBetween matches the transaction's edges of one type between two
// nodes, reading only the listed properties to match
// (storage.EdgesBetweenMatcher).
func (w *transactionStorageWrapper) MatchEdgesBetween(ctx context.Context, startID, endID storage.NodeID, edgeType string, properties []string, match func(*storage.Edge) bool, policy storage.EdgeMatchReadPolicy) ([]*storage.Edge, error) {
	return w.matchEdgesBetween(ctx, startID, endID, edgeType, properties, match, policy, nil)
}

func (w *transactionStorageWrapper) matchEdgesBetween(ctx context.Context, startID, endID storage.NodeID, edgeType string, properties []string, match func(*storage.Edge) bool, policy storage.EdgeMatchReadPolicy, seek *storage.EdgePairEquality) ([]*storage.Edge, error) {
	if w.namespace == "" {
		edges, err := seek.Match(ctx, w.tx, startID, endID, edgeType, properties, match, policy)
		profileRelationshipBetweenRead(ctx, edges, err)
		return edges, err
	}
	var candidate storage.Edge
	edges, err := seek.Match(ctx, w.tx, w.prefixNodeID(startID), w.prefixNodeID(endID), edgeType, properties, func(edge *storage.Edge) bool {
		candidate = *edge
		candidate.ID = w.unprefixEdgeID(edge.ID)
		candidate.StartNode, candidate.EndNode = startID, endID
		return match(&candidate)
	}, policy)
	// Matching and projection share the caller lifetime.
	edges, err = projectTransactionRead(ctx, w, edges, err, readOwnAdjacency)
	profileRelationshipBetweenRead(ctx, edges, err)
	return edges, err
}

func (w *transactionStorageWrapper) GetEdgeBetween(ctx context.Context, startID, endID storage.NodeID, edgeType string) (*storage.Edge, error) {
	if w.namespace == "" {
		return w.tx.GetEdgeBetween(ctx, startID, endID, edgeType)
	}
	edge, err := w.tx.GetEdgeBetween(ctx, w.prefixNodeID(startID), w.prefixNodeID(endID), edgeType)
	if err != nil || edge == nil {
		return nil, err
	}
	return w.toUserEdge(edge), nil
}

func (w *transactionStorageWrapper) GetEdgesByType(ctx context.Context, edgeType string) ([]*storage.Edge, error) {
	edges, err := w.tx.GetEdgesByType(ctx, edgeType)
	return projectTransactionRead(ctx, w, edges, err, readScanned)
}

// LookupEdgesByPropertyEquality answers a relationship-property equality match
// from the relationship equality index, with this transaction's own pending
// relationship writes merged in (BadgerTransaction.LookupEdgesByPropertyEquality).
// handled is false when the index cannot answer it, and the caller scans instead.
func (w *transactionStorageWrapper) LookupEdgesByPropertyEquality(ctx context.Context, relationshipType string, properties []string, values []interface{}) ([]*storage.Edge, bool, error) {
	edges, handled, err := w.tx.LookupEdgesByPropertyEquality(ctx, relationshipType, properties, values)
	if err != nil || !handled {
		return nil, handled, err
	}
	// The index answers with the engine's namespaced IDs, so the transaction
	// read projection that filters and converts a scanned read applies here.
	converted, err := projectTransactionRead(ctx, w, edges, nil, readScanned)
	if err != nil {
		return nil, false, err
	}
	return converted, true, nil
}

// ReadAdjacentEdgesVisibleAt answers one snapshot-visible adjacent-edge request
// in the transaction's namespace.
func (w *transactionStorageWrapper) ReadAdjacentEdgesVisibleAt(ctx context.Context, request storage.AdjacentEdgeRead, version storage.MVCCVersion) ([]*storage.Edge, error) {
	return w.visibleAtEdges(ctx, request, version)
}

// GetEdgesByTypeVisibleAt answers the snapshot-visible relationship-type
// population read.
func (w *transactionStorageWrapper) GetEdgesByTypeVisibleAt(ctx context.Context, edgeType string, version storage.MVCCVersion) ([]*storage.Edge, error) {
	return w.visibleAtTypeEdges(ctx, edgeType, version)
}

func (w *transactionStorageWrapper) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	nodes, err := w.tx.AllNodes(ctx)
	return projectTransactionRead(ctx, w, nodes, err, readScanned)
}

func (w *transactionStorageWrapper) AllEdges(ctx context.Context) ([]*storage.Edge, error) {
	edges, err := w.tx.AllEdges(ctx)
	return projectTransactionRead(ctx, w, edges, err, readScanned)
}

func (w *transactionStorageWrapper) GetInDegree(ctx context.Context, nodeID storage.NodeID) (int, error) {
	if w.tx.MutationReadsTracked() {
		edges, err := w.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentIncoming, Node: nodeID, Headers: true})
		return len(edges), err
	}
	return w.underlying.GetInDegree(ctx, nodeID)
}

func (w *transactionStorageWrapper) GetOutDegree(ctx context.Context, nodeID storage.NodeID) (int, error) {
	if w.tx.MutationReadsTracked() {
		edges, err := w.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: storage.AdjacentOutgoing, Node: nodeID, Headers: true})
		return len(edges), err
	}
	return w.underlying.GetOutDegree(ctx, nodeID)
}

// NativeSchemaTransaction is the native transaction this statement's view wraps,
// so the storage owner can stage a schema change's derived work (a new temporal
// constraint's history and current-version entries) in the transaction that
// publishes the change. It grants nothing by itself: storage validates that the
// transaction's engine, isolated schema and pinned database are this view's
// before it stages a key.
func (w *transactionStorageWrapper) NativeSchemaTransaction() *storage.BadgerTransaction {
	if w == nil {
		return nil
	}
	return w.tx
}

func (w *transactionStorageWrapper) GetSchema() *storage.SchemaManager {
	if w.schema != nil {
		return w.schema
	}
	return w.underlying.GetSchema()
}

// BulkCreateNodes shares node admission, namespace conversion and mutation
// tracking with single creates.
func (w *transactionStorageWrapper) BulkCreateNodes(ctx context.Context, nodes []*storage.Node) error {
	_, err := w.createNodes(ctx, nodes, false)
	return err
}

// BulkCreateMintedNodes is BulkCreateNodes for nodes whose IDs the executor
// minted (CreateMintedNode).
func (w *transactionStorageWrapper) BulkCreateMintedNodes(ctx context.Context, nodes []*storage.Node) error {
	_, err := w.createNodes(ctx, nodes, true)
	return err
}

func (w *transactionStorageWrapper) createNodes(ctx context.Context, nodes []*storage.Node, minted bool) (storage.NodeID, error) {
	var logicalID storage.NodeID
	// This batch's create requests: the transaction stages one node per call,
	// so a batch is one request per node and the counter is resolved once here
	// for every call of the loop.
	counter := queryprofile.Access(ctx, profileKindNodeCreateRequest, "")
	create := w.tx.CreateNode
	if minted {
		create = w.tx.CreateMintedNode
	}
	for _, node := range nodes {
		if node == nil {
			return "", storage.ErrInvalidData
		}
		schema := w.GetSchema()
		if err := schema.RegisterTokens(ctx, node.Labels, nil); err != nil {
			return "", err
		}
		// An explicit CREATE can return to its client long before commit.
		// Reserve its complete keys before staging so a peer MERGE waits
		// for this transaction. Implicit batches still admit keys at commit.
		if w.owner != nil && len(node.Properties) != 0 && schema.NodeWriteChecked(node.Labels) {
			if err := w.tx.PrepareCreateNode(ctx, node.Labels, node.Properties); err != nil {
				return "", err
			}
		}
		body := node
		if w.namespace != "" {
			body = storage.CopyNode(node)
			body.ID = w.prefixNodeID(node.ID)
		}
		id, err := create(ctx, body)
		queryprofile.RequestResult(counter, err)
		if err != nil {
			return "", err
		}
		// The transaction stamps creation times on the image it stages. Every
		// later edit in this transaction sends the caller's image back as the
		// complete image, so it must carry the same times (NOR-295).
		node.CreatedAt, node.UpdatedAt = body.CreatedAt, body.UpdatedAt
		logicalID = w.unprefixNodeID(id)
		w.markMutatedNodeID(logicalID)
	}
	return logicalID, nil
}

func (w *transactionStorageWrapper) BulkCreateEdges(ctx context.Context, edges []*storage.Edge) error {
	return w.createEdges(ctx, edges, false)
}

// BulkCreateMintedEdges is BulkCreateEdges for relationships whose IDs the
// executor minted (CreateMintedEdge).
func (w *transactionStorageWrapper) BulkCreateMintedEdges(ctx context.Context, edges []*storage.Edge) error {
	return w.createEdges(ctx, edges, true)
}

func (w *transactionStorageWrapper) createEdges(ctx context.Context, edges []*storage.Edge, minted bool) error {
	if err := w.GetSchema().RegisterEdgeTokens(ctx, edges); err != nil {
		return err
	}
	var singleEdge [1]*storage.Edge
	namespaced := edges
	if w.namespace != "" {
		if len(edges) == 1 {
			namespaced = singleEdge[:]
		} else {
			namespaced = make([]*storage.Edge, len(edges))
		}
	}
	if w.namespace != "" {
		for i, edge := range edges {
			cp := storage.CopyEdge(edge)
			cp.ID = w.prefixEdgeID(edge.ID)
			cp.StartNode = w.prefixNodeID(edge.StartNode)
			cp.EndNode = w.prefixNodeID(edge.EndNode)
			namespaced[i] = cp
		}
	}
	// One native staging call carries this call's batch, whether it is a
	// single relationship or a batch the transaction stages in one pass.
	kind := profileKindRelationshipCreateRequest
	if len(namespaced) != 1 {
		kind = profileKindRelationshipCreateBatchRequest
	}
	counter := queryprofile.Access(ctx, kind, "")
	var err error
	switch {
	case len(namespaced) == 1 && minted:
		err = w.tx.CreateMintedEdge(ctx, namespaced[0])
	case len(namespaced) == 1:
		err = w.tx.CreateEdge(ctx, namespaced[0])
	case minted:
		err = w.tx.BulkCreateMintedEdges(ctx, namespaced)
	default:
		err = w.tx.BulkCreateEdges(ctx, namespaced)
	}
	queryprofile.RequestResult(counter, err)
	if err != nil || w.namespace == "" {
		return err
	}
	// The caller's images carry the times stamped on their namespaced copies,
	// as createNodes keeps them for nodes.
	for i, edge := range edges {
		edge.CreatedAt, edge.UpdatedAt = namespaced[i].CreatedAt, namespaced[i].UpdatedAt
	}
	return nil
}

func (w *transactionStorageWrapper) BulkDeleteNodes(ctx context.Context, ids []storage.NodeID) error {
	for _, id := range ids {
		// Each deletion is its own node-deletion request.
		if err := w.DeleteGraphNode(ctx, id, storage.CascadeEdges); err != nil {
			return err
		}
	}
	return nil
}

// BulkDeleteEdges deletes ids in the transaction. Like the engines'
// BulkDeleteEdges, it skips IDs that do not exist, those the transaction
// already deleted included (#827).
func (w *transactionStorageWrapper) BulkDeleteEdges(ctx context.Context, ids []storage.EdgeID) error {
	for _, id := range ids {
		// Each deletion is its own relationship-deletion request; an ID the
		// transaction already deleted reports its own failed request and is
		// skipped, as before.
		if err := w.DeleteEdge(ctx, id); err != nil && !errors.Is(err, storage.ErrNotFound) {
			return err
		}
	}
	return nil
}

func (w *transactionStorageWrapper) prefixNodeID(id storage.NodeID) storage.NodeID {
	if w.namespace == "" {
		return id
	}
	prefix := w.namespace + w.separator
	if strings.HasPrefix(string(id), prefix) {
		return id
	}
	return storage.NodeID(w.namespace + w.separator + string(id))
}

func (w *transactionStorageWrapper) unprefixNodeID(id storage.NodeID) storage.NodeID {
	if w.namespace == "" {
		return id
	}
	prefix := w.namespace + w.separator
	s := string(id)
	if strings.HasPrefix(s, prefix) {
		return storage.NodeID(s[len(prefix):])
	}
	return id
}

func (w *transactionStorageWrapper) prefixEdgeID(id storage.EdgeID) storage.EdgeID {
	if w.namespace == "" {
		return id
	}
	prefix := w.namespace + w.separator
	if strings.HasPrefix(string(id), prefix) {
		return id
	}
	return storage.EdgeID(w.namespace + w.separator + string(id))
}

func (w *transactionStorageWrapper) unprefixEdgeID(id storage.EdgeID) storage.EdgeID {
	if w.namespace == "" {
		return id
	}
	prefix := w.namespace + w.separator
	s := string(id)
	if strings.HasPrefix(s, prefix) {
		return storage.EdgeID(s[len(prefix):])
	}
	return id
}

func (w *transactionStorageWrapper) toUserNode(node *storage.Node) *storage.Node {
	if node == nil {
		return nil
	}
	// The storage layer already returned a private copy (copyNode / a freshly
	// decoded node), so the Properties map and Labels slice are owned by this
	// caller. A shallow struct copy that rewrites the ID prefix is enough; the
	// previous storage.CopyNode deep-copied every property a second time just
	// to change the ID (#1110).
	out := *node
	out.ID = w.unprefixNodeID(node.ID)
	{
		metadata := out.RuntimeMetadata()
		metadata.Database = w.namespace
		out.SetRuntimeMetadata(metadata)
	}
	return &out
}

func (w *transactionStorageWrapper) toUserEdge(edge *storage.Edge) *storage.Edge {
	if edge == nil {
		return nil
	}
	// Every source is a native transaction read: freshly decoded or detached
	// from its retained/pending image before delivery. As with toUserNode,
	// namespace projection needs only a private header, not a second deep
	// copy of the already-owned properties.
	out := *edge
	out.ID = w.unprefixEdgeID(out.ID)
	out.Database = w.namespace
	out.StartNode = w.unprefixNodeID(out.StartNode)
	out.EndNode = w.unprefixNodeID(out.EndNode)
	return &out
}

func (w *transactionStorageWrapper) underlyingIsNamespaced() bool {
	scoped, ok := w.underlying.(interface{ Namespace() string })
	return ok && w.namespace != "" && scoped.Namespace() == w.namespace
}

// BatchGetNodes reads the nodes as the transaction does one: at its snapshot,
// with what it has written. A node that is not there is left out.
func (w *transactionStorageWrapper) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	if w.tx == nil {
		return w.underlying.BatchGetNodes(ctx, ids)
	}
	nodes := make(map[storage.NodeID]*storage.Node, len(ids))
	for _, id := range ids {
		node, err := w.GetNode(ctx, id)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		nodes[id] = node
	}
	return nodes, nil
}

func (w *transactionStorageWrapper) Close() error {
	// Don't close underlying engine
	return nil
}

// NodeCount is the transaction-visible number of nodes: the certified
// committed count plus this transaction's staged total-node delta, or a
// count of the nodes it sees when the counter no longer describes its cut.
func (w *transactionStorageWrapper) NodeCount(ctx context.Context) (int64, error) {
	if _, described := w.nodeCountDelta(); w.countersDescribeTransaction() && described {
		count, err := w.underlying.NodeCount(ctx)
		if err != nil {
			return 0, err
		}
		// The committed total is a live counter, so it counts a commit that
		// landed while it was read. Certify again: once a commit of the
		// transaction's namespace moved past its read version the count holds
		// rows the transaction does not read, and those rows answer it.
		if delta, described := w.nodeCountDelta(); described {
			return count + delta, nil
		}
	}
	return countOfRead(w.AllNodes(ctx))
}

// nodeCountDelta is the total-node counterpart of nodeLabelCountDelta.
func (w *transactionStorageWrapper) nodeCountDelta() (int64, bool) {
	if delta, described := w.tx.PendingNodeCountDelta(w.namespace); described {
		return delta, true
	}
	if w.namespace == "" && !w.tx.HasPendingNodeMutations() {
		return 0, true
	}
	return 0, false
}

// nodeLabelCountersCertified reports whether storage certifies that the
// committed label and type counters, read now, count the rows this transaction
// reads.
//
// Storage owns that decision: its derived-counter accessors answer it beside
// the staged delta they report, and decline once a commit of the transaction's
// namespace has moved past the transaction's read version
// (storage.BadgerTransaction.committedCountersDescribeRowsLocked). The total
// counts have no staged delta of their own, so only that certification is
// taken here; it is namespace-wide, and the empty name it is asked about
// stages nothing. A wrapper whose reads span the whole engine keeps the
// committed counters, which span it too.
func (w *transactionStorageWrapper) nodeLabelCountersCertified() bool {
	if w.namespace == "" {
		return true
	}
	_, described := w.tx.PendingNodeLabelCountDelta(w.namespace, "")
	return described
}

// edgeTypeCountersCertified is nodeLabelCountersCertified for the committed
// relationship counters.
func (w *transactionStorageWrapper) edgeTypeCountersCertified() bool {
	if w.namespace == "" {
		return true
	}
	_, described := w.tx.PendingEdgeTypeCountDelta(w.namespace, "")
	return described
}

// The derived counters (node label counts; relationship type and positional
// (label, type) counts, issue #638) keep the count-only fast paths available
// inside an explicit transaction. What the transaction sees is the committed
// counter plus the delta its own staged writes will apply at commit
// (storage.BadgerTransaction.Pending*CountDelta), so a count stays O(1) after
// the transaction writes (#683). Storage owns whether that counter still counts
// the rows the transaction reads: once a commit of the transaction's namespace
// moves past its begin boundary the committed counter holds rows the
// transaction's snapshot does not (a peer creation) or no longer holds rows it
// does (a peer deletion), and the count is answered from the rows the
// transaction reads instead (the *Scan methods, which the fast paths are
// tested against). A wrapper whose reads span the whole engine keeps the
// committed counter, which spans it too, while the transaction has staged no
// change.
//
// A committed counter is read live, so storage can only certify it before and
// after that read: every fast path asks twice and takes the second answer's
// delta. A peer commit that lands between the two answers is in the counter and
// not in the transaction's snapshot, so the answer stays unproven and the rows
// decide it.

// countersDescribeTransaction reports whether the underlying counters count
// the transaction's namespace.
func (w *transactionStorageWrapper) countersDescribeTransaction() bool {
	return w.namespace == "" || w.underlyingIsNamespaced()
}

// NodeCountByLabel is the transaction-visible count of nodes with label.
func (w *transactionStorageWrapper) NodeCountByLabel(ctx context.Context, label string) (int64, error) {
	if w.countersDescribeTransaction() {
		if counter, ok := w.underlying.(storage.LabelStatsEngine); ok {
			if _, described := w.nodeLabelCountDelta(label); described {
				count, err := counter.NodeCountByLabel(ctx, label)
				if err != nil {
					return 0, err
				}
				if delta, described := w.nodeLabelCountDelta(label); described {
					return count + delta, nil
				}
			}
		}
	}
	return w.nodeCountByLabelScan(ctx, label)
}

// nodeLabelCountDelta reports what the transaction's staged writes add to the
// committed label counter, and whether that counter plus the delta counts the
// rows the transaction reads. Storage answers both
// (storage.BadgerTransaction.PendingNodeLabelCountDelta). A wrapper whose
// reads span the whole engine keeps the committed counter, as its read does,
// while the transaction has staged no node change.
func (w *transactionStorageWrapper) nodeLabelCountDelta(label string) (int64, bool) {
	if delta, described := w.tx.PendingNodeLabelCountDelta(w.namespace, label); described {
		return delta, true
	}
	if w.namespace == "" && !w.tx.HasPendingNodeMutations() {
		return 0, true
	}
	return 0, false
}

func (w *transactionStorageWrapper) nodeCountByLabelScan(ctx context.Context, label string) (int64, error) {
	return countOfRead(w.GetNodesByLabel(ctx, label))
}

// ReadCountStore answers the label-presence probe for the transaction's
// scope, which is the one its counts describe: the counter at the transaction's
// own snapshot plus what its staged writes add, the same two halves its
// NodeCountByLabel adds. Unproven is left to the caller as unproven, never as an
// empty scope.
//
// The snapshot read is what keeps the count in the counter keyspace after a
// peer commits into the transaction's namespace: the committed counter then
// holds rows this transaction's reads do not return, so only a counter read at
// the transaction's own snapshot describes them (snapshotCountStoreRead). It is
// the read this method tries first, and where storage can plan it there it is
// the answer: that counter cannot move, and storage composes it with the
// transaction's staged contribution under the transaction's lock. A reader that
// does not consume the snapshot capability leaves its answer unproven, which is
// the caller's to answer from the rows.
func (w *transactionStorageWrapper) ReadCountStore(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, error) {
	if !w.countersDescribeTransaction() || !request.Estimate && w.tx.MutationReadsTracked() {
		return storage.CountStoreRead{}, nil
	}
	reader, ok := w.underlying.(storage.CountStoreReadEngine)
	if !ok {
		return storage.CountStoreRead{}, nil
	}
	request.Namespace = w.namespace
	if answer, planned, err := w.snapshotCountStoreRead(ctx, reader, request); planned || err != nil {
		return answer, err
	}
	// Storage could not plan the read at the transaction's own snapshot, so
	// the committed counter answers it - and only where that counter is
	// certified to count the rows this transaction reads. The certification is
	// asked before the read and again after it, as the other fast paths ask it:
	// the counter is live, so only the delta staged by the time it was read
	// describes it, and a commit that landed while it was read leaves the
	// answer unproven.
	if _, described, err := w.countStoreDelta(ctx, request); err != nil {
		return storage.CountStoreRead{}, err
	} else if !described {
		return storage.CountStoreRead{}, nil
	}
	answer, err := reader.ReadCountStore(ctx, request)
	if err != nil || !answer.DescribesRows {
		return answer, err
	}
	// The committed counter is live, so it counts a commit that landed while it
	// was read. Certify again, and take the staged delta from this second
	// answer: an unproven count is the caller's to answer from the rows.
	after, described, err := w.countStoreDelta(ctx, request)
	if err != nil {
		return storage.CountStoreRead{}, err
	}
	if !described || !after.DescribesRows {
		return storage.CountStoreRead{}, nil
	}
	answer.Count += after.Count
	return answer, nil
}

// countStoreDelta reports the transaction's staged contribution to request and
// whether the committed counter plus that contribution counts the rows the
// transaction reads. Storage owns both answers
// (storage.BadgerTransaction.PendingCountStoreDelta): it declines once a commit
// of the transaction's namespace has moved past that transaction's begin
// boundary, so the count is answered from the rows the transaction reads. A
// wrapper whose reads span the whole engine keeps the committed counter, which
// spans it too, while the transaction has staged no change. It is asked again
// after the counter read: the delta that describes the counter is the one
// staged by then.
func (w *transactionStorageWrapper) countStoreDelta(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, bool, error) {
	answer, described, err := w.tx.PendingCountStoreDelta(ctx, request)
	if err != nil || described {
		return answer, described, err
	}
	if w.namespace != "" || w.tx.HasPendingNodeMutations() || w.tx.HasPendingEdgeMutations() {
		return storage.CountStoreRead{}, false, nil
	}
	return storage.CountStoreRead{DescribesRows: true}, true, nil
}

// EdgeCount is the transaction-visible number of relationships, as
// NodeCount is (#1076).
func (w *transactionStorageWrapper) EdgeCount(ctx context.Context) (int64, error) {
	if w.edgeCountCountersCertified() {
		count, err := w.underlying.EdgeCount(ctx)
		if err != nil {
			return 0, err
		}
		if w.edgeCountCountersCertified() {
			return count, nil
		}
	}
	return countOfRead(w.AllEdges(ctx))
}

// edgeCountCountersCertified is nodeCountCountersCertified for the committed
// total relationship counter.
func (w *transactionStorageWrapper) edgeCountCountersCertified() bool {
	return w.countersDescribeTransaction() && !w.tx.HasPendingEdgeMutations() && w.edgeTypeCountersCertified()
}

// EdgeCountByType is the transaction-visible count of relationships of
// edgeType.
func (w *transactionStorageWrapper) EdgeCountByType(ctx context.Context, edgeType string) (int64, error) {
	if w.countersDescribeTransaction() {
		if _, described := w.edgeTypeCountDelta(edgeType); described {
			count, err := w.underlying.EdgeCountByType(ctx, edgeType)
			if err != nil {
				return 0, err
			}
			if delta, described := w.edgeTypeCountDelta(edgeType); described {
				return count + delta, nil
			}
		}
	}
	return w.edgeCountByTypeScan(ctx, edgeType)
}

// edgeTypeCountDelta is nodeLabelCountDelta for relationship type counters.
func (w *transactionStorageWrapper) edgeTypeCountDelta(edgeType string) (int64, bool) {
	if delta, described := w.tx.PendingEdgeTypeCountDelta(w.namespace, edgeType); described {
		return delta, true
	}
	if w.namespace == "" && !w.tx.HasPendingEdgeMutations() {
		return 0, true
	}
	return 0, false
}

func (w *transactionStorageWrapper) edgeCountByTypeScan(ctx context.Context, edgeType string) (int64, error) {
	return countOfRead(w.GetEdgesByType(ctx, edgeType))
}

// EdgeCountByStartLabel / EdgeCountByEndLabel are the transaction-visible
// counts of relationships of edgeType whose start / end node has label (the
// one-labeled-endpoint count shapes). Relabelling a node changes them too,
// so without the staged deltas they need a transaction with no staged node
// or relationship changes.
func (w *transactionStorageWrapper) EdgeCountByStartLabel(ctx context.Context, label, edgeType string) (int64, error) {
	return w.edgeCountByEndpointLabel(ctx, label, edgeType, true)
}

func (w *transactionStorageWrapper) EdgeCountByEndLabel(ctx context.Context, label, edgeType string) (int64, error) {
	return w.edgeCountByEndpointLabel(ctx, label, edgeType, false)
}

func (w *transactionStorageWrapper) edgeCountByEndpointLabel(ctx context.Context, label, edgeType string, start bool) (int64, error) {
	// The staged positional deltas are not used: DETACH DELETE of a node whose
	// relationship the same transaction created stages them wrong (#741).
	if w.countersDescribeTransaction() && !w.tx.HasPendingEdgeMutations() && !w.tx.HasPendingNodeMutations() {
		described, err := w.positionalCountDescribed(ctx, label, edgeType, start)
		if err != nil {
			return 0, err
		}
		if described {
			count, err := w.edgeCountByEndpointLabelCounter(ctx, label, edgeType, start)
			if err != nil {
				return 0, err
			}
			described, err = w.positionalCountDescribed(ctx, label, edgeType, start)
			if err != nil {
				return 0, err
			}
			if described {
				return count, nil
			}
		}
	}
	return w.edgeCountByEndpointLabelScan(ctx, label, edgeType, start)
}

// edgeCountByEndpointLabelCounter reads the committed positional counter one
// endpoint-label count asks for.
func (w *transactionStorageWrapper) edgeCountByEndpointLabelCounter(ctx context.Context, label, edgeType string, start bool) (int64, error) {
	if start {
		return w.underlying.EdgeCountByStartLabel(ctx, label, edgeType)
	}
	return w.underlying.EdgeCountByEndLabel(ctx, label, edgeType)
}

// positionalCountDescribed reports whether the committed positional counter
// counts the rows the transaction reads. Storage owns that answer
// (storage.BadgerTransaction.PendingCountStoreDelta), the same decision its
// label and type counters use; only the described or unproven answer is taken
// here, never the staged positional delta (#741). A wrapper whose reads span
// the whole engine keeps the committed counter, which spans it too.
func (w *transactionStorageWrapper) positionalCountDescribed(ctx context.Context, label, edgeType string, start bool) (bool, error) {
	kind := storage.CountStoreRelationshipsByEndLabel
	if start {
		kind = storage.CountStoreRelationshipsByStartLabel
	}
	_, described, err := w.tx.PendingCountStoreDelta(ctx, storage.CountStoreReadRequest{
		Kind: kind, Namespace: w.namespace, Name: label, Types: []string{edgeType},
	})
	if err != nil {
		return false, err
	}
	return described || w.namespace == "", nil
}

func (w *transactionStorageWrapper) edgeCountByEndpointLabelScan(ctx context.Context, label, edgeType string, start bool) (int64, error) {
	edges, err := w.GetEdgesByType(ctx, edgeType)
	if err != nil {
		return 0, err
	}
	var count int64
	for _, edge := range edges {
		if edge == nil {
			continue
		}
		nodeID := edge.EndNode
		if start {
			nodeID = edge.StartNode
		}
		node, err := w.GetNode(ctx, nodeID)
		if err != nil || node == nil {
			continue
		}
		for _, nodeLabel := range node.Labels {
			if nodeLabel == label {
				count++
				break
			}
		}
	}
	return count, nil
}

func (w *transactionStorageWrapper) DeleteByPrefix(prefix string) (nodesDeleted int64, edgesDeleted int64, err error) {
	// DeleteByPrefix is not supported within a transaction context.
	// This operation should be performed outside of a transaction.
	return 0, 0, localizedError(localization.CypherInvariantsDeleteByPrefixTransactionUnsupported(), nil)
}

// WithStoreTransaction joins system-store mutations to this existing transaction.
func (w *transactionStorageWrapper) WithStoreTransaction(ctx context.Context, mutate func(storage.Engine) error) error {
	return mutate(w)
}

type nodeNotification struct {
	id       string
	callback NodeMutatedCallback
}

// A wakeup during staging can consume the only signal before the pending
// marker is visible. Queue one commit action per transaction, preserving
// callback order and repeated IDs without a closure per write.
func (w *transactionStorageWrapper) deferNodeNotification(id string, callback NodeMutatedCallback) {
	w.mutatedNodeIDsMu.Lock()
	defer w.mutatedNodeIDsMu.Unlock()
	if len(w.nodeNotifications) == 0 {
		w.commitActions = append(w.commitActions, w.publishNodeNotifications)
	}
	w.nodeNotifications = append(w.nodeNotifications, nodeNotification{id, callback})
}

func (w *transactionStorageWrapper) publishNodeNotifications(context.Context) error {
	notifications := w.nodeNotifications
	w.nodeNotifications = nil
	for _, notification := range notifications {
		notification.callback(notification.id)
	}
	return nil
}

// completeCommitActions is the sole completion owner for work admitted with the
// native transaction. Clear the queue first: a terminal path cannot replay it.
// ctx is the admitted commit's lifetime; it is the executing lifetime of every
// queued side effect, never the statement that queued it.
func (w *transactionStorageWrapper) completeCommitActions(ctx context.Context) error {
	actions := w.commitActions
	w.commitActions = nil
	failures := make([]error, len(actions))
	for i, action := range actions {
		failures[i] = action(ctx)
	}
	return nornicerrors.CombineTerminalOutcomes(nil, failures...)
}

// completeInlineEmbedding consumes this native owner's recorded mutations once.
// It does not end the transaction; its caller retains commit and rollback.
func (e *StorageExecutor) completeInlineEmbedding(ctx context.Context, wrapper *transactionStorageWrapper) error {
	mutated := wrapper.snapshotMutatedNodeIDs()
	if err := e.applyInlineEmbeddingMutations(ctx, mutated); err != nil {
		return err
	}
	wrapper.clearMutatedNodeIDs(mutated)
	return nil
}

// RecordMaterializedAccess preserves the underlying read-side access recorder.
// Access observations are not mutations owned by the entity transaction.
func (w *transactionStorageWrapper) RecordMaterializedAccess(entityID string) {
	if recorder, ok := w.underlying.(materializedAccessRecorder); ok {
		recorder.RecordMaterializedAccess(entityID)
	}
}

// hasPendingCommitEffects retains the original four-way implicit decision:
// entity operations, knowledge-policy schema changes, deferred validation, or
// completion actions. Ordinary schema DDL registers its onSchemaCommit action;
// no new schema heuristic changes when a transaction must commit.
func (w *transactionStorageWrapper) hasPendingCommitEffects() bool {
	return w.tx.OperationCount() != 0 || w.tx.HasKnowledgePolicyChanges() || w.tx.RequiresCommitValidation() || len(w.commitActions) != 0
}
