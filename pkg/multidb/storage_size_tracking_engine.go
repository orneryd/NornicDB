package multidb

import (
	"context"

	"strings"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// sizeTrackingEngine wraps a database-scoped engine and maintains cached storage-size
// bytes in DatabaseManager metadata for O(1) reads.
type sizeTrackingEngine struct {
	storage.Engine
	manager    *DatabaseManager
	dbName     string
	checker    *databaseLimitChecker
	writeMu    *writeAdmission
	runtime    *managedDatabaseRuntime
	runtimeErr error
	info       *DatabaseInfo
}

// ReadEdgeForEmbedding delegates the read to this database's namespaced engine.
func (t *sizeTrackingEngine) ReadEdgeForEmbedding(ctx context.Context, id storage.EdgeID, selection storage.EmbeddingTextPolicy) (*storage.Edge, error) {
	return storage.ReadEdgeForEmbedding(ctx, t.Engine, id, selection)
}

var _ storage.Engine = (*sizeTrackingEngine)(nil)

// Preserve optional streaming capabilities of wrapped engines so query execution
// can keep LIMIT short-circuit behavior on hot paths.
var _ storage.StreamingEngine = (*sizeTrackingEngine)(nil)
var _ storage.LabelNodeIDLookupEngine = (*sizeTrackingEngine)(nil)
var _ storage.MVCCVisibilityEngine = (*sizeTrackingEngine)(nil)
var _ storage.MVCCIndexedVisibilityEngine = (*sizeTrackingEngine)(nil)
var _ storage.MVCCHeadEngine = (*sizeTrackingEngine)(nil)
var _ storage.MVCCLifecycleEngine = (*sizeTrackingEngine)(nil)
var _ storage.ProjectedNodeReader = (*sizeTrackingEngine)(nil)
var _ storage.ProjectedLabelNodeReader = (*sizeTrackingEngine)(nil)
var _ storage.NodeSelectionReader = (*sizeTrackingEngine)(nil)
var _ storage.PropertyKeyLookup = (*sizeTrackingEngine)(nil)
var _ storage.RelationshipPropertyEqualityLookup = (*sizeTrackingEngine)(nil)

func newSizeTrackingEngine(engine storage.Engine, manager *DatabaseManager, dbName string, checkers ...*databaseLimitChecker) storage.Engine {
	wrapped := &sizeTrackingEngine{
		Engine:  engine,
		manager: manager,
		dbName:  dbName,
	}
	if len(checkers) > 0 {
		wrapped.checker = checkers[0]
	}
	if manager == nil {
		return wrapped
	}
	// Constructor callers hold manager metadata ownership (or have not yet
	// published their test fixture). Binding and registration never scan or wait.
	wrapped.info = manager.databases[dbName]
	if wrapped.info != nil {
		owner := managedEntityOwnerFor(engine)
		wrapped.runtime, wrapped.runtimeErr = bindManagedRuntime(wrapped.info, wrapped.info.limitsSnapshot(), dbName, owner)
		if wrapped.runtime != nil {
			wrapped.writeMu = &wrapped.runtime.writeMu
		}
		if wrapped.checker != nil {
			wrapped.checker.info.Store(wrapped.info)
		}
		// Catalog writes retain their existing internal native journal owner.
		if dbName != manager.configSystemDatabase() {
			if registrar, ok := owner.observer.(interface {
				RegisterManagedEntityPreparer(string, storage.ManagedEntityPrepare, storage.ManagedEntityInitialize)
			}); ok {
				registrar.RegisterManagedEntityPreparer(dbName, wrapped.prepareManagedDirect, wrapped.initializeManagedUsage)
			}
		}
	}

	return wrapped
}

func (t *sizeTrackingEngine) GetQueryLimitChecker() interface {
	CheckQueryRate() error
	CheckQueryLimits(context.Context) (context.Context, context.CancelFunc, error)
	GetQueryLimits() interface{}
} {
	return t.checker
}

func (t *sizeTrackingEngine) GetInnerEngine() storage.Engine {
	return t.Engine
}

// LookupEdgesByPropertyEquality preserves the database's declared
// relationship equality index for auto-commit statements. The namespaced
// engine remains the visibility and ID conversion owner; engines without the
// capability let the caller use its complete relationship scan.
func (t *sizeTrackingEngine) LookupEdgesByPropertyEquality(ctx context.Context, relationshipType string, properties []string, values []interface{}) ([]*storage.Edge, bool, error) {
	lookup, ok := t.Engine.(storage.RelationshipPropertyEqualityLookup)
	if !ok {
		return nil, false, nil
	}
	return lookup.LookupEdgesByPropertyEquality(ctx, relationshipType, properties, values)
}

// SearchNodeReadOwner identifies the size-tracking wrapper as the forwarding owner.
func (t *sizeTrackingEngine) SearchNodeReadOwner() storage.Engine { return t }

// ReadSearchNode preserves the wrapped engine's revision-bound vector observation.
func (t *sizeTrackingEngine) ReadSearchNode(ctx context.Context, id storage.NodeID) (*storage.Node, storage.ChunkVectorObservation, error) {
	return storage.ReadSearchNodeThrough(ctx, t.Engine, id)
}

// GetQueryNode forwards the query-row node read (storage.QueryNodeReader),
// else reads the full node.
func (t *sizeTrackingEngine) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if reader, ok := t.Engine.(storage.QueryNodeReader); ok {
		return reader.GetQueryNode(ctx, id)
	}
	return t.Engine.GetNode(ctx, id)
}

// GetNodeProjected preserves the wrapped database's point projection capability.
// Use storage's canonical delegation so engines without it retain the same
// full-read projection and error semantics as the other engine wrappers.
func (t *sizeTrackingEngine) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	return storage.GetNodeProjectedThrough(ctx, t.Engine, id, properties)
}

// ReadNodeSelection preserves the wrapped database's read of many known nodes.
func (t *sizeTrackingEngine) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(position int, node *storage.Node) error) error {
	return storage.ReadNodeSelectionThrough(ctx, t.Engine, selection, visit)
}

// RecordMaterializedAccess preserves result-access accounting across the
// database size-tracking wrapper.
func (t *sizeTrackingEngine) RecordMaterializedAccess(entityID string) {
	if recorder, ok := t.Engine.(interface{ RecordMaterializedAccess(string) }); ok {
		recorder.RecordMaterializedAccess(entityID)
	}
}

// RegisterSnapshotReader preserves MVCC lifecycle admission and tracking across
// size-tracking wrapper boundaries.
func (t *sizeTrackingEngine) RegisterSnapshotReader(info storage.SnapshotReaderInfo) func() {
	if provider, ok := t.Engine.(storage.MVCCLifecycleEngine); ok {
		return provider.RegisterSnapshotReader(info)
	}
	return func() {}
}

func (t *sizeTrackingEngine) RegisterSnapshotReaderChecked(info storage.SnapshotReaderInfo) (func(), error) {
	return storage.RegisterSnapshotReaderChecked(t.Engine, info)
}

// LifecycleStatus delegates lifecycle status when supported by the wrapped engine.
func (t *sizeTrackingEngine) LifecycleStatus() map[string]interface{} {
	if provider, ok := t.Engine.(storage.MVCCLifecycleEngine); ok {
		return provider.LifecycleStatus()
	}
	return map[string]interface{}{"enabled": false}
}

func (t *sizeTrackingEngine) ReadLifecycleStatus() (map[string]interface{}, error) {
	return storage.ReadLifecycleStatus(t.Engine)
}

// TriggerPruneNow delegates lifecycle prune-now when supported by the wrapped engine.
func (t *sizeTrackingEngine) TriggerPruneNow(ctx context.Context) error {
	if provider, ok := t.Engine.(interface{ TriggerPruneNow(context.Context) error }); ok {
		return provider.TriggerPruneNow(ctx)
	}
	return nil
}

func (t *sizeTrackingEngine) PauseLifecycleChecked() error {
	return storage.PauseLifecycleChecked(t.Engine)
}

// PauseLifecycle delegates lifecycle pause when supported by the wrapped engine.
func (t *sizeTrackingEngine) PauseLifecycle() {
	if provider, ok := t.Engine.(storage.MVCCLifecycleEngine); ok {
		provider.PauseLifecycle()
	}
}

// ResumeLifecycle delegates lifecycle resume when supported by the wrapped engine.
func (t *sizeTrackingEngine) ResumeLifecycle() {
	if provider, ok := t.Engine.(storage.MVCCLifecycleEngine); ok {
		provider.ResumeLifecycle()
	}
}

func (t *sizeTrackingEngine) ResumeLifecycleChecked() error {
	return storage.ResumeLifecycleChecked(t.Engine)
}

// SetLifecycleSchedule delegates lifecycle cadence updates when supported by the wrapped engine.
func (t *sizeTrackingEngine) SetLifecycleSchedule(interval time.Duration) error {
	if provider, ok := t.Engine.(storage.MVCCLifecycleScheduleEngine); ok {
		return provider.SetLifecycleSchedule(interval)
	}
	return nil
}

// TopLifecycleDebtKeys delegates lifecycle debt inspection when supported by the wrapped engine.
func (t *sizeTrackingEngine) TopLifecycleDebtKeys(limit int) []storage.MVCCLifecycleDebtKey {
	if provider, ok := t.Engine.(storage.MVCCLifecycleDebtEngine); ok {
		return provider.TopLifecycleDebtKeys(limit)
	}
	return nil
}

// StreamNodes delegates streaming iteration to the wrapped engine when available.
func (t *sizeTrackingEngine) StreamNodes(ctx context.Context, fn func(node *storage.Node) error) error {
	if streamer, ok := storage.ResolveStreamingEngine(t.Engine); ok {
		return streamer.StreamNodes(ctx, fn)
	}
	// Fallback to engine-agnostic helper.
	return storage.StreamNodesWithFallback(ctx, t.Engine, 1000, fn)
}

// StreamEdges delegates streaming iteration to the wrapped engine when available.
func (t *sizeTrackingEngine) StreamEdges(ctx context.Context, fn func(edge *storage.Edge) error) error {
	if streamer, ok := storage.ResolveStreamingEngine(t.Engine); ok {
		return streamer.StreamEdges(ctx, fn)
	}
	edges, err := t.Engine.AllEdges(ctx)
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
			if err == storage.ErrIterationStopped {
				return nil
			}
			return err
		}
	}
	return nil
}

// StreamNodeChunks delegates chunked streaming to wrapped engine when available.
func (t *sizeTrackingEngine) StreamNodeChunks(ctx context.Context, chunkSize int, fn func(nodes []*storage.Node) error) error {
	if streamer, ok := storage.ResolveStreamingEngine(t.Engine); ok {
		return streamer.StreamNodeChunks(ctx, chunkSize, fn)
	}
	if chunkSize <= 0 {
		chunkSize = 1
	}
	chunk := make([]*storage.Node, 0, chunkSize)
	err := t.StreamNodes(ctx, func(node *storage.Node) error {
		chunk = append(chunk, node)
		if len(chunk) >= chunkSize {
			if err := fn(chunk); err != nil {
				return err
			}
			chunk = make([]*storage.Node, 0, chunkSize)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(chunk) > 0 {
		return fn(chunk)
	}
	return nil
}

// StreamNodesByPrefix preserves prefix-scoped streaming when supported by wrapped engine.
func (t *sizeTrackingEngine) StreamNodesByPrefix(ctx context.Context, prefix string, fn func(node *storage.Node) error) error {
	if prefixStreamer, ok := t.Engine.(storage.PrefixStreamingEngine); ok {
		return prefixStreamer.StreamNodesByPrefix(ctx, prefix, fn)
	}
	// Fallback to full stream + prefix filter.
	return t.StreamNodes(ctx, func(node *storage.Node) error {
		if prefix == "" || strings.HasPrefix(string(node.ID), prefix) {
			return fn(node)
		}
		return nil
	})
}

// StreamNodesWithOptions delegates the unified options-driven scan to the
// wrapped engine. Size tracking only concerns writes, so the scan passes
// through untouched.
func (t *sizeTrackingEngine) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, fn func(node *storage.Node) error) error {
	return t.Engine.StreamNodesWithOptions(ctx, opts, fn)
}

// StreamNodesByLabelProjected preserves label-indexed candidate streaming
// across this wrapper boundary. Embedding storage.Engine only promotes the
// methods declared on that interface, not every method the wrapped engine's
// dynamic type happens to implement, so a label-scoped MATCH would otherwise
// fail this type assertion and fall back to a whole-namespace StreamNodes
// scan (O(store) instead of O(label); see #561).
func (t *sizeTrackingEngine) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	if reader, ok := t.Engine.(storage.ProjectedLabelNodeReader); ok {
		return reader.StreamNodesByLabelProjected(ctx, label, properties, visit)
	}
	return storage.ErrNotImplemented
}

// ForEachNodeIDByLabel preserves label->ID lookup capabilities across wrapper
// boundaries so LIMIT + label paths can avoid full node decode.
func (t *sizeTrackingEngine) ForEachNodeIDByLabel(ctx context.Context, label string, visit func(storage.NodeID) bool) error {
	if lookup, ok := t.Engine.(storage.LabelNodeIDLookupEngine); ok {
		return lookup.ForEachNodeIDByLabel(ctx, label, visit)
	}
	ids, err := storage.NodeIDsByLabel(ctx, t.Engine, label, 0)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if visit != nil && !visit(id) {
			return nil
		}
	}
	return nil
}

func (t *sizeTrackingEngine) GetNodeLatestVisible(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if provider, ok := t.Engine.(storage.MVCCVisibilityEngine); ok {
		return provider.GetNodeLatestVisible(ctx, id)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetNodeVisibleAt(ctx context.Context, id storage.NodeID, version storage.MVCCVersion) (*storage.Node, error) {
	if provider, ok := t.Engine.(storage.MVCCVisibilityEngine); ok {
		return provider.GetNodeVisibleAt(ctx, id, version)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetEdgeLatestVisible(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if provider, ok := t.Engine.(storage.MVCCVisibilityEngine); ok {
		return provider.GetEdgeLatestVisible(ctx, id)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetEdgeVisibleAt(ctx context.Context, id storage.EdgeID, version storage.MVCCVersion) (*storage.Edge, error) {
	if provider, ok := t.Engine.(storage.MVCCVisibilityEngine); ok {
		return provider.GetEdgeVisibleAt(ctx, id, version)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetNodesByLabelVisibleAt(ctx context.Context, label string, version storage.MVCCVersion) ([]*storage.Node, error) {
	if provider, ok := t.Engine.(storage.MVCCIndexedVisibilityEngine); ok {
		return provider.GetNodesByLabelVisibleAt(ctx, label, version)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) ReadAdjacentEdgesVisibleAt(ctx context.Context, request storage.AdjacentEdgeRead, version storage.MVCCVersion) ([]*storage.Edge, error) {
	if provider, ok := t.Engine.(storage.MVCCIndexedVisibilityEngine); ok {
		return provider.ReadAdjacentEdgesVisibleAt(ctx, request, version)
	}
	return nil, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetEdgesByTypeVisibleAt(ctx context.Context, edgeType string, version storage.MVCCVersion) ([]*storage.Edge, error) {
	if provider, ok := t.Engine.(storage.MVCCIndexedVisibilityEngine); ok {
		return provider.GetEdgesByTypeVisibleAt(ctx, edgeType, version)
	}
	return nil, storage.ErrNotImplemented
}

// MatchEdgesBetween keeps projected edge-between matching on the wrapped
// engine (storage.EdgesBetweenMatcher).
func (t *sizeTrackingEngine) MatchEdgesBetween(ctx context.Context, startID, endID storage.NodeID, edgeType string, properties []string, match func(*storage.Edge) bool, policy storage.EdgeMatchReadPolicy) ([]*storage.Edge, error) {
	return storage.MatchEdgesBetween(ctx, t.Engine, startID, endID, edgeType, properties, match, policy)
}

func (t *sizeTrackingEngine) GetNodeCurrentHead(ctx context.Context, id storage.NodeID) (storage.MVCCHead, error) {
	if provider, ok := t.Engine.(storage.MVCCHeadEngine); ok {
		return provider.GetNodeCurrentHead(ctx, id)
	}
	return storage.MVCCHead{}, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) GetEdgeCurrentHead(ctx context.Context, id storage.EdgeID) (storage.MVCCHead, error) {
	if provider, ok := t.Engine.(storage.MVCCHeadEngine); ok {
		return provider.GetEdgeCurrentHead(ctx, id)
	}
	return storage.MVCCHead{}, storage.ErrNotImplemented
}

func (t *sizeTrackingEngine) CreateNode(ctx context.Context, node *storage.Node) (storage.NodeID, error) {
	var id storage.NodeID
	err := t.applyEntityOperations(ctx, []storage.Operation{{Type: storage.OpCreateNode, Node: node}}, &id, storage.CommitModeDirect)
	return id, err
}
func (t *sizeTrackingEngine) UpdateNode(ctx context.Context, updateRequest storage.NodeUpdateRequest) error {
	return t.applyEntityOperations(ctx, []storage.Operation{updateRequest.Operation()}, nil, storage.CommitModeDirect)
}
func (t *sizeTrackingEngine) DeleteNode(ctx context.Context, id storage.NodeID) error {
	return t.applyEntityOperations(ctx, []storage.Operation{{Type: storage.OpDeleteNode, NodeID: id}}, nil, storage.CommitModeDirect)
}
func (t *sizeTrackingEngine) CreateEdge(ctx context.Context, edge *storage.Edge) error {
	return t.applyEntityOperations(ctx, []storage.Operation{{Type: storage.OpCreateEdge, Edge: edge}}, nil, storage.CommitModeDirect)
}
func (t *sizeTrackingEngine) UpdateEdge(ctx context.Context, updateRequest storage.EdgeUpdateRequest) error {
	return t.applyEntityOperations(ctx, []storage.Operation{updateRequest.Operation()}, nil, storage.CommitModeDirect)
}
func (t *sizeTrackingEngine) DeleteEdge(ctx context.Context, id storage.EdgeID) error {
	return t.applyEntityOperations(ctx, []storage.Operation{{Type: storage.OpDeleteEdge, EdgeID: id}}, nil, storage.CommitModeDirect)
}

// Bulk entity operations stage one native transaction and share the ordinary
// managed coordinator. Rejection leaves no partially committed prefix.
func (t *sizeTrackingEngine) BulkCreateNodes(ctx context.Context, nodes []*storage.Node) error {
	ops := make([]storage.Operation, len(nodes))
	for i, node := range nodes {
		ops[i] = storage.Operation{Type: storage.OpCreateNode, Node: node}
	}
	return t.applyEntityOperations(ctx, ops, nil, storage.CommitModeImplicit)
}
func (t *sizeTrackingEngine) BulkCreateEdges(ctx context.Context, edges []*storage.Edge) error {
	ops := make([]storage.Operation, len(edges))
	for i, edge := range edges {
		ops[i] = storage.Operation{Type: storage.OpCreateEdge, Edge: edge}
	}
	return t.applyEntityOperations(ctx, ops, nil, storage.CommitModeImplicit)
}
func (t *sizeTrackingEngine) BulkDeleteNodes(ctx context.Context, ids []storage.NodeID) error {
	ops := make([]storage.Operation, len(ids))
	for i, id := range ids {
		ops[i] = storage.Operation{Type: storage.OpDeleteNode, NodeID: id}
	}
	return t.applyEntityOperations(ctx, ops, nil, storage.CommitModeImplicit)
}
func (t *sizeTrackingEngine) BulkDeleteEdges(ctx context.Context, ids []storage.EdgeID) error {
	ops := make([]storage.Operation, len(ids))
	for i, id := range ids {
		ops[i] = storage.Operation{Type: storage.OpDeleteEdge, EdgeID: id}
	}
	return t.applyEntityOperations(ctx, ops, nil, storage.CommitModeImplicit)
}

func (t *sizeTrackingEngine) applyEntityOperations(ctx context.Context, ops []storage.Operation, createResult *storage.NodeID, mode storage.EntityCommitMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ops) == 0 {
		return nil
	}
	_, limits, err := t.managedUsageState()
	if err != nil {
		return err
	}
	owner := managedEntityOwnerFor(t.Engine)
	if owner.route.CheckAdmission != nil {
		if admissionErr := owner.route.CheckAdmission(); admissionErr != nil {
			if owner.route.ForwardDirect == nil {
				return admissionErr
			}
			qualified, err := t.qualifyEntityOperations(ctx, ops, owner)
			if err != nil {
				return err
			}
			if err := owner.route.ForwardDirect(ctx, qualified, mode); err != nil {
				return err
			}
			if createResult != nil {
				*createResult = qualified[0].Node.ID
				if owner.namespace != nil {
					*createResult = storage.NodeID(storage.StripDatabasePrefix(t.dbName, string(*createResult)))
				}
			}
			return nil
		}
	}
	if !t.runtime.requiresManaged(limits) && (!owner.found || !owner.route.RequiresSubmission) && (len(owner.writeBoundaries) == 0 || mode == storage.CommitModeDirect) && (mode == storage.CommitModeDirect || (ops[0].Type != storage.OpDeleteNode && ops[0].Type != storage.OpDeleteEdge)) {
		if mode == storage.CommitModeDirect {
			if createResult != nil {
				id, err := t.Engine.CreateNode(ctx, ops[0].Node)
				*createResult = id
				return err
			}
			return storage.ApplyEntityChange(ctx, t.Engine, ops[0], t.Engine.UpdateNode, t.Engine.DeleteNode)
		}
		switch ops[0].Type {
		case storage.OpCreateNode:
			nodes := make([]*storage.Node, len(ops))
			for i, op := range ops {
				nodes[i] = op.Node
			}
			return t.Engine.BulkCreateNodes(ctx, nodes)
		case storage.OpCreateEdge:
			edges := make([]*storage.Edge, len(ops))
			for i, op := range ops {
				edges[i] = op.Edge
			}
			return t.Engine.BulkCreateEdges(ctx, edges)
		case storage.OpDeleteNode:
			ids := make([]storage.NodeID, len(ops))
			for i, op := range ops {
				ids[i] = op.NodeID
			}
			return t.Engine.BulkDeleteNodes(ctx, ids)
		case storage.OpDeleteEdge:
			ids := make([]storage.EdgeID, len(ops))
			for i, op := range ops {
				ids[i] = op.EdgeID
			}
			return t.Engine.BulkDeleteEdges(ctx, ids)
		}
	}

	prepared, settle, err := t.prepareManagedDirect(ctx, ops, mode)
	if err != nil {
		return err
	}
	if prepared != nil {
		receipt, err := owner.route.Submitter.SubmitEntityCommit(ctx, prepared, settle)
		if err != nil {
			prepared.Abort()
			settle(storage.CommitOutcome{State: storage.CommitDiscarded, Err: err})
			return nornicerrors.MarkCommitRolledBack(err)
		}
		outcome := receipt.WaitOutcome(context.WithoutCancel(ctx))
		if outcome.State == storage.CommitDiscarded {
			return nornicerrors.MarkCommitRolledBack(outcome.Err)
		}
		if outcome.Err != nil {
			return outcome.Err
		}
	}
	if createResult != nil {
		*createResult = ops[0].Node.ID
		if owner.namespace != nil {
			*createResult = storage.NodeID(storage.StripDatabasePrefix(t.dbName, string(*createResult)))
		}
	}
	return nil
}

// qualifyEntityOperations uses the same namespace/token input owner as direct
// Engine methods (NamespacedEngine.QualifyOperation), including a
// relationship update's observation. It never materializes a final stored
// image prematurely.
func (t *sizeTrackingEngine) qualifyEntityOperations(ctx context.Context, ops []storage.Operation, owner managedEntityOwner) ([]storage.Operation, error) {
	if owner.namespace == nil {
		return ops, nil
	}
	qualified := append([]storage.Operation(nil), ops...)
	for i := range qualified {
		if err := owner.namespace.QualifyOperation(ctx, &qualified[i]); err != nil {
			return nil, err
		}
	}
	return qualified, nil
}

// prepareManagedDirect is also registered for leader raw-command admission.
// It stages and admits once; its caller owns submission and terminal settlement.
// The caller's required context owns admission. Accepted work transfers to
// its existing receipt/lifetime owner after submission.
func (t *sizeTrackingEngine) prepareManagedDirect(ctx context.Context, ops []storage.Operation, mode storage.EntityCommitMode) (prepared *storage.PreparedEntityCommit, settle func(storage.CommitOutcome), prepareErr error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nornicerrors.MarkCommitRolledBack(err)
	}
	owner := managedEntityOwnerFor(t.Engine)
	if owner.route.CheckAdmission != nil {
		if err := owner.route.CheckAdmission(); err != nil {
			return nil, nil, nornicerrors.MarkCommitRolledBack(err)
		}
	}
	if !owner.found || owner.begin == nil || owner.observer == nil || owner.registry == nil {
		return nil, nil, nornicerrors.MarkCommitRolledBack(t.managedCapabilityError())
	}
	qualified, err := t.qualifyEntityOperations(ctx, ops, owner)
	if err != nil {
		return nil, nil, nornicerrors.MarkCommitRolledBack(err)
	}
	tx, err := storage.BeginEntityTransaction(ctx, t.Engine, mode)
	if err != nil {
		return nil, nil, nornicerrors.MarkCommitRolledBack(err)
	}
	defer func() {
		if prepared == nil {
			_ = tx.Rollback()
		}
		if prepareErr != nil {
			prepareErr = nornicerrors.MarkCommitRolledBack(prepareErr)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if err := tx.SetNamespace(t.dbName); err != nil {
		return nil, nil, err
	}
	for _, op := range qualified {
		apply := func() error {
			return storage.ApplyEntityChange(ctx, tx, op, func(updateCtx context.Context, updateRequest storage.NodeUpdateRequest) error {
				return storage.ApplyNodeUpdate(updateCtx, tx, updateRequest)
			}, func(deleteCtx context.Context, id storage.NodeID) error {
				return tx.DeleteGraphNode(deleteCtx, id, storage.CascadeEdges)
			})
		}
		for i := len(owner.writeBoundaries) - 1; i >= 0; i-- {
			policy, next := owner.writeBoundaries[i], apply
			apply = func() error { return policy.WithEntityChange(op, next) }
		}
		if err := apply(); err != nil {
			return nil, nil, err
		}
	}
	return t.admitPrepared(ctx, tx, owner)
}

// NodeCountByLabel preserves the label counter across this wrapper, so the
// count-only MATCH fast path (and its transaction-visible form, #683) reads
// it instead of scanning the label. An engine without one counts its label's
// nodes.
func (t *sizeTrackingEngine) NodeCountByLabel(ctx context.Context, label string) (int64, error) {
	if counter, ok := t.Engine.(storage.LabelStatsEngine); ok {
		return counter.NodeCountByLabel(ctx, label)
	}
	nodes, err := t.Engine.GetNodesByLabel(ctx, label)
	if err != nil {
		return 0, err
	}
	return int64(len(nodes)), nil
}

// ReadCountStore preserves the count-store read across this wrapper, so the
// count owners keep answering from the counters instead of the rows here.
func (t *sizeTrackingEngine) ReadCountStore(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, error) {
	if reader, ok := t.Engine.(storage.CountStoreReadEngine); ok {
		return reader.ReadCountStore(ctx, request)
	}
	return storage.CountStoreRead{}, nil
}

// Namespace preserves the wrapped engine's namespace (its database name), so
// what a caller reads through this wrapper is the database it tracks; it is
// "" when the wrapped engine has none, which every caller treats as unknown.
func (t *sizeTrackingEngine) Namespace() string {
	if scoped, ok := t.Engine.(interface{ Namespace() string }); ok {
		return scoped.Namespace()
	}
	return ""
}

// GraphMutationVersion preserves query-cache invalidation through this wrapper.
func (t *sizeTrackingEngine) GraphMutationVersion() (uint64, bool) {
	version, supported, err := t.ReadGraphMutationVersion()
	return version, supported && err == nil
}

// ReadGraphMutationVersion preserves a composite participant failure through
// the size-tracking wrapper for consumers with an error channel.
func (t *sizeTrackingEngine) ReadGraphMutationVersion() (uint64, bool, error) {
	return storage.ReadGraphMutationVersion(t.Engine)
}

func (t *sizeTrackingEngine) ReadEmbeddingCount() (int, error) {
	return storage.ReadEmbeddingCount(t.Engine)
}

func (t *sizeTrackingEngine) ReadNamespaces() ([]string, error) {
	return storage.ReadNamespaces(t.Engine)
}

func (t *sizeTrackingEngine) ReadNamespaceSchema(namespace string) (*storage.SchemaManager, error) {
	return storage.ReadNamespaceSchema(t.Engine, namespace)
}

// PropertyKeyKnown forwards the database's property-key lookup
// (storage.PropertyKeyLookup), so Cypher's SET counter sees the key names
// through the server's wrapper as it does on the namespaced engine (#907).
func (t *sizeTrackingEngine) PropertyKeyKnown(name string) bool {
	lookup, ok := t.Engine.(storage.PropertyKeyLookup)
	return ok && lookup.PropertyKeyKnown(name)
}

// OpenReadSnapshot forwards to the tracked engine; reads are not charged.
func (t *sizeTrackingEngine) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	return storage.OpenReadSnapshot(ctx, t.Engine)
}

var _ storage.ReadSnapshotter = (*sizeTrackingEngine)(nil)
var _ storage.EventSubscriber = (*sizeTrackingEngine)(nil)

// SubscribeEvents forwards to the tracked engine.
func (t *sizeTrackingEngine) SubscribeEvents(handlers storage.EventHandlers) error {
	return storage.SubscribeEvents(t.Engine, handlers)
}

// EventNotificationsSettled forwards the tracked engine's report.
func (t *sizeTrackingEngine) EventNotificationsSettled() bool {
	return storage.EventNotificationsSettled(t.Engine)
}

// PreservesEventView declares that accounting changes no event, ID or committed read.
func (t *sizeTrackingEngine) PreservesEventView() {}

var _ storage.EventViewForwarder = (*sizeTrackingEngine)(nil)

func (t *sizeTrackingEngine) initializeManagedUsage(ctx context.Context) error {
	if t.runtimeErr != nil {
		return t.runtimeErr
	}
	if t.runtime == nil {
		return ErrDatabaseNotFound
	}
	return t.runtime.initializeManagedUsage(ctx, managedEntityOwnerFor(t.Engine).boundary)
}

// IndexSourceStamp forwards through the declared read-preserving wrapper.
func (e *sizeTrackingEngine) IndexSourceStamp(ctx context.Context) (string, error) {
	return storage.ReadIndexSourceStamp(ctx, e.Engine)
}

// SearchNodeProjectionOwner delegates eligibility to the wrapped engine.
func (t *sizeTrackingEngine) SearchNodeProjectionOwner() (storage.Engine, bool) {
	return t, storage.SearchNodeProjectionSafe(t.Engine)
}
