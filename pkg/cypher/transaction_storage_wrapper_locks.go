package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

var _ storage.MergeNodePreparer = (*transactionStorageWrapper)(nil)

// PrepareMergeNode admits a MERGE node's unique keys in the statement's
// transaction (storage.MergeNodePreparer); a view without one admits nothing.
func (w *transactionStorageWrapper) PrepareMergeNode(ctx context.Context, labels []string, props map[string]interface{}) error {
	if w.tx == nil {
		return nil
	}
	return w.tx.PrepareMergeNode(ctx, labels, props)
}

// PrepareMergeNodeForWrite admits a MERGE node its statement writes
// (storage.MergeNodePreparer): its keys are held even when the node exists.
func (w *transactionStorageWrapper) PrepareMergeNodeForWrite(ctx context.Context, labels []string, props map[string]interface{}) error {
	if w.tx == nil {
		return nil
	}
	return w.tx.PrepareMergeNodeForWrite(ctx, labels, props)
}

var _ storage.EntityWriteLocker = (*transactionStorageWrapper)(nil)

// nativeTransactionView is the view of the statement's transaction itself: store, or
// what the view for fine-grained rights stands on. It sees everything. Only what tells
// the user nothing may ask it: which snapshot it has, to wait for another writer, and
// the IDs that an index lists, whose nodes are then read through store.
func nativeTransactionView(store storage.Engine) (*transactionStorageWrapper, bool) {
	wrapper, ok := auth.GraphSource(store).(*transactionStorageWrapper)
	return wrapper, ok
}

// certifiesNativeReadCut is the existing explicit-transaction index admission
// contract, also required by a comparison reader's independently captured cut.
// A comparison reader has no user transaction controller; inventing one merely
// to enter these read checks would give it unrelated lifecycle authority.
func (w *transactionStorageWrapper) certifiesNativeReadCut() bool {
	return w.owner != nil || w.tx.UsesMutationReadComparisonCut()
}

// LockNodeForWrite takes a node's write lock in the statement's transaction
// (storage.EntityWriteLocker) and returns its latest committed image, in the
// wrapper's namespace, when the transaction's snapshot predates it.
func (w *transactionStorageWrapper) LockNodeForWrite(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if w.tx == nil {
		return nil, nil
	}
	node, err := w.tx.LockNodeForWrite(ctx, w.prefixNodeID(id))
	if err != nil || node == nil || w.namespace == "" {
		return node, err
	}
	return w.toUserNode(node), nil
}

// LockEdgeForWrite takes a relationship's write lock in the statement's
// transaction, as LockNodeForWrite does for a node.
func (w *transactionStorageWrapper) LockEdgeForWrite(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if w.tx == nil {
		return nil, nil
	}
	edge, err := w.tx.LockEdgeForWrite(ctx, w.prefixEdgeID(id))
	if err != nil || edge == nil || w.namespace == "" {
		return edge, err
	}
	return w.toUserEdge(edge), nil
}

// entitySnapshotStaleness is the capability of a transactional storage view
// that reports whether an entity was committed after the view's snapshot.
// entityWriteLockState asks it before a write lock, so a commit a waiting
// writer publishes afterwards stays distinguishable from one the statement's
// read already predates.
type entitySnapshotStaleness interface {
	NodeCommittedAfterSnapshot(ctx context.Context, id storage.NodeID) (bool, error)
	EdgeCommittedAfterSnapshot(ctx context.Context, id storage.EdgeID) (bool, error)
}

var _ storage.MutationSourceRecorder = (*transactionStorageWrapper)(nil)

// BeginMutationReads makes what the statement reads through the transaction a
// dependency of its commit (storage.MutationSourceRecorder).
func (w *transactionStorageWrapper) BeginMutationReads(charge func(bytes int64)) (end func(ctx context.Context) error) {
	if w.tx == nil {
		return func(context.Context) error { return nil }
	}
	return w.tx.BeginMutationReads(charge)
}

// beginMutationReads does so for the statement of ctx, whose memory it counts for.
func beginMutationReads(ctx context.Context, recorder storage.MutationSourceRecorder) (end func(ctx context.Context) error) {
	var charge func(bytes int64)
	if memory := memoryScopeFromContext(ctx); memory != nil {
		// A limit that this exceeds ends the statement by itself.
		charge = func(bytes int64) { _ = memory.grow(bytes) }
	}
	recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	store, engine := recorder.(storage.Engine)
	if recorded == nil || !engine {
		return recorder.BeginMutationReads(charge)
	}
	wrapper, native := nativeTransactionView(store)
	if !native || wrapper.tx == nil {
		return recorder.BeginMutationReads(charge)
	}
	outer := !wrapper.tx.MutationReadsTracked()
	nativeEnd := recorder.BeginMutationReads(charge)
	if !outer {
		return nativeEnd
	}
	return func(inner context.Context) error {
		var certification error
		for run := recorded.derived; run != nil; run = run.next {
			if run.finishContext != nil {
				if certification = run.finish(run.finishContext, true); certification != nil {
					break
				}
			}
		}
		err := nativeEnd(inner)
		if recorded.derived != nil && !wrapper.tx.MutationReadsTracked() {
			// This is the actual outer native End (or native rollback), not
			// a nested no-op. Native publication precedes query lease close;
			// the caller's ordinary staged-memory handoff follows both.
			for recorded.derived != nil {
				run := recorded.derived
				recorded.derived = run.next
				run.recorded, run.next = nil, nil
				run.close()
			}
		}
		if certification != nil {
			return certification
		}
		return err
	}
}

// MutationReadOwner tells which transaction owns the reads of this view.
func (w *transactionStorageWrapper) MutationReadOwner() storage.MutationReadOwner {
	return w.tx.MutationReadOwner()
}

// HideMutationRead takes back an image that a view on this one has hidden.
func (w *transactionStorageWrapper) HideMutationRead(node *storage.Node, edge *storage.Edge) {
	if w.tx != nil {
		w.tx.HideMutationRead(node, edge)
	}
}

// NarrowMutationReads tells that a view on this one sees all reads of the statement.
func (w *transactionStorageWrapper) NarrowMutationReads() {
	if w.tx != nil {
		w.tx.NarrowMutationReads()
	}
}

// NarrowMutationRead tells what a view left out of an image that it handed on.
func (w *transactionStorageWrapper) NarrowMutationRead(node *storage.Node, edge *storage.Edge, hidden []string, view storage.MutationReadView) {
	if w.tx != nil {
		w.tx.NarrowMutationRead(node, edge, hidden, view)
	}
}

// BindMutationRead counts an image for what is read through a name.
func (w *transactionStorageWrapper) BindMutationRead(node *storage.Node, edge *storage.Edge, scope, reader *storage.MutationReadScope) {
	if w.tx != nil {
		w.tx.BindMutationRead(node, edge, scope, reader)
	}
}

// JoinMutationRead counts the image of held for what is read through a name, too.
func (w *transactionStorageWrapper) JoinMutationRead(node *storage.Node, edge *storage.Edge, held *storage.MutationRead, scope *storage.MutationReadScope, keep bool) {
	if w.tx != nil {
		w.tx.JoinMutationRead(node, edge, held, scope, keep)
	}
}

// HoldMutationRead notes that a value of the statement holds an image.
func (w *transactionStorageWrapper) HoldMutationRead(node *storage.Node, edge *storage.Edge) {
	if w.tx != nil {
		w.tx.HoldMutationRead(node, edge)
	}
}

// TakeMutationCandidate counts an image that a search has found for scope.
func (w *transactionStorageWrapper) TakeMutationCandidate(node *storage.Node, edge *storage.Edge, scope *storage.MutationReadScope) {
	if w.tx != nil {
		w.tx.TakeMutationCandidate(node, edge, scope)
	}
}

// RejectMutationCandidate notes whether an image is a match of a pattern.
func (w *transactionStorageWrapper) RejectMutationCandidate(node *storage.Node, edge *storage.Edge, rejected bool) {
	if w.tx != nil {
		w.tx.RejectMutationCandidate(node, edge, rejected)
	}
}

// DropMutationCandidates takes back what a clause was handed and did not take.
func (w *transactionStorageWrapper) DropMutationCandidates(scope *storage.MutationReadScope) {
	if w.tx != nil {
		w.tx.DropMutationCandidates(scope)
	}
}

// DropMutationRead takes back an image of a row that was turned away.
func (w *transactionStorageWrapper) DropMutationRead(read *storage.MutationRead) {
	if w.tx != nil {
		w.tx.DropMutationRead(read)
	}
}

// KeepMutationRead makes an image of a row that was taken stay.
func (w *transactionStorageWrapper) KeepMutationRead(read *storage.MutationRead) {
	if w.tx != nil {
		w.tx.KeepMutationRead(read)
	}
}

// SettleMutationRead decides what an entity was read for until now.
func (w *transactionStorageWrapper) SettleMutationRead(ctx context.Context, node storage.NodeID, edge storage.EdgeID, split func(scopes []*storage.MutationReadScope, held bool) storage.MutationReadSplit) error {
	if w.tx == nil {
		return nil
	}
	if edge != "" {
		return w.tx.SettleMutationRead(ctx, "", w.prefixEdgeID(edge), split)
	}
	return w.tx.SettleMutationRead(ctx, w.prefixNodeID(node), "", split)
}

var _ entitySnapshotStaleness = (*transactionStorageWrapper)(nil)

// NodeCommittedAfterSnapshot reports whether a node was committed after the
// statement's transaction snapshot.
func (w *transactionStorageWrapper) NodeCommittedAfterSnapshot(ctx context.Context, id storage.NodeID) (bool, error) {
	if w.tx == nil {
		return false, nil
	}
	return w.tx.NodeCommittedAfterSnapshot(ctx, w.prefixNodeID(id))
}

// EdgeCommittedAfterSnapshot reports the same for a relationship.
func (w *transactionStorageWrapper) EdgeCommittedAfterSnapshot(ctx context.Context, id storage.EdgeID) (bool, error) {
	if w.tx == nil {
		return false, nil
	}
	return w.tx.EdgeCommittedAfterSnapshot(ctx, w.prefixEdgeID(id))
}

// entityWriteLockState is one entity's write-lock outcome: whether the lock
// replaced the row's image with a peer's commit, and whether that commit was
// already published before the lock was requested.
type entityWriteLockState struct {
	// refreshed marks a row image replaced by the latest committed image.
	refreshed bool
	// staleBefore marks a commit published after the transaction's snapshot
	// before the lock was requested: the statement's read already predated
	// it, so the row's admission must be re-checked against that image. A
	// commit a waited-for writer publishes afterwards is not stale-before:
	// the row was current when the statement admitted it, and the change
	// applies on top of that commit, as Neo4j's lock wait does.
	staleBefore bool
}

// lockNodeForWrite takes node's write lock before a clause changes it, so a
// concurrent writer of the node waits for this transaction instead of
// failing at commit (NOR-213). When another transaction committed the node
// after this one's snapshot, the row's node becomes that committed image, so
// the clause's expressions read it and its change is applied on top of it.
// reportBefore reports whether the committed image the lock hands back was already
// published before the request, which is what decides whether the clause must
// re-check the admission that bound the row to the node (pipelineWriteGuards).
func lockNodeForWrite(ctx context.Context, store storage.Engine, node *storage.Node, reportBefore bool) (entityWriteLockState, error) {
	statementImagesOf(ctx).changingNode(node)
	locker, ok := store.(storage.EntityWriteLocker)
	if !ok || node == nil {
		return entityWriteLockState{}, nil
	}
	state := entityWriteLockState{}
	if reportBefore {
		// A locker without a snapshot probe must still take the write lock.
		// Rechecking its guard is the safe choice when it refreshes the row.
		state.staleBefore = true
		if staleness, ok := store.(entitySnapshotStaleness); ok {
			stale, err := staleness.NodeCommittedAfterSnapshot(ctx, node.ID)
			if err != nil {
				return state, err
			}
			state.staleBefore = stale
		}
	}
	latest, err := locker.LockNodeForWrite(ctx, node.ID)
	if err != nil || latest == nil {
		return state, err
	}
	*node = *latest
	statementImagesOf(ctx).changedNode(node)
	state.refreshed = true
	return state, nil
}

// lockEdgeForWrite takes relationship's write lock before a clause changes
// it, as lockNodeForWrite does for a node, and reports the same outcome.
func lockEdgeForWrite(ctx context.Context, store storage.Engine, relationship *storage.Edge, reportBefore bool) (entityWriteLockState, error) {
	statementImagesOf(ctx).changingEdge(relationship)
	locker, ok := store.(storage.EntityWriteLocker)
	if !ok || relationship == nil {
		return entityWriteLockState{}, nil
	}
	state := entityWriteLockState{}
	if reportBefore {
		state.staleBefore = true
		if staleness, ok := store.(entitySnapshotStaleness); ok {
			stale, err := staleness.EdgeCommittedAfterSnapshot(ctx, relationship.ID)
			if err != nil {
				return state, err
			}
			state.staleBefore = stale
		}
	}
	latest, err := locker.LockEdgeForWrite(ctx, relationship.ID)
	if err != nil || latest == nil {
		return state, err
	}
	*relationship = *latest
	statementImagesOf(ctx).changedEdge(relationship)
	state.refreshed = true
	return state, nil
}
