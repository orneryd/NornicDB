package cypher

import (
	"context"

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

// LockNodeForWrite takes a node's write lock in the statement's transaction
// (storage.EntityWriteLocker) and returns its latest committed image, in the
// wrapper's namespace, when the transaction's snapshot predates it.
func (w *transactionStorageWrapper) LockNodeForWrite(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if w.tx == nil {
		return nil, nil
	}
	w.wroteNode(ctx, id)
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
	w.wroteEdge(ctx, id)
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

// wroteNode notes for the statement that it writes a node its transaction may
// have read before (pipelineRecordedSources.wrote). Every request of this view
// that locks, changes or deletes one makes the note.
func (w *transactionStorageWrapper) wroteNode(ctx context.Context, id storage.NodeID) {
	w.wrote(ctx, pipelineEntitySourceKey{id: string(w.unprefixNodeID(id))})
}

// wroteEdge does so for a relationship.
func (w *transactionStorageWrapper) wroteEdge(ctx context.Context, id storage.EdgeID) {
	w.wrote(ctx, pipelineEntitySourceKey{isEdge: true, id: string(w.unprefixEdgeID(id))})
}

func (w *transactionStorageWrapper) wrote(ctx context.Context, entity pipelineEntitySourceKey) {
	if recorded, _ := ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources); recorded != nil && recorded.owner == w.tx {
		recorded.wrote(ctx, entity)
	}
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
	return recorder.BeginMutationReads(charge)
}

// BindMutationRead counts an image for what is read through a name.
func (w *transactionStorageWrapper) BindMutationRead(node *storage.Node, edge *storage.Edge, scope, reader *storage.MutationReadScope) {
	if w.tx != nil {
		w.tx.BindMutationRead(node, edge, scope, reader)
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
func (w *transactionStorageWrapper) SettleMutationRead(ctx context.Context, node storage.NodeID, edge storage.EdgeID, read *storage.MutationRead, image any, split func(scopes []*storage.MutationReadScope, alone bool) storage.MutationReadSplit) error {
	if w.tx == nil {
		return nil
	}
	if edge != "" {
		return w.tx.SettleMutationRead(ctx, "", w.prefixEdgeID(edge), read, image, split)
	}
	return w.tx.SettleMutationRead(ctx, w.prefixNodeID(node), "", read, image, split)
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
	state.refreshed = true
	return state, nil
}

// lockEdgeForWrite takes relationship's write lock before a clause changes
// it, as lockNodeForWrite does for a node, and reports the same outcome.
func lockEdgeForWrite(ctx context.Context, store storage.Engine, relationship *storage.Edge, reportBefore bool) (entityWriteLockState, error) {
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
	state.refreshed = true
	return state, nil
}
