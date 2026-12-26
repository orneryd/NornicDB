package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/dgraph-io/badger/v4"
)

// onlineNodeIndexBuild records the private index's physical population cut
// and whether its transaction owns short-lived token publication admission.
type onlineNodeIndexBuild struct {
	name           string
	populationCut  uint64
	tokenAdmission bool
}

// The pre-publication catch-up runs outside the engine-wide gate. Limit
// the identity table examined at the final cut so a racing bulk write cannot
// turn publication into another full-table pause. The declaration is still
// private on exhaustion, so clients can retry from a fresh snapshot.
const maxOnlineNodeIndexPublicationChanges = 1024

// BuildOnlineNodeIndex fills a new ordinary node equality index from the
// transaction's pinned physical snapshot while concurrent data writes proceed.
// The boolean reports that this transaction owns an autocommit schema
// admission. Explicit transactions continue to build in their original view.
func (tx *BadgerTransaction) BuildOnlineNodeIndex(ctx context.Context, name string) (bool, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return false, err
	}
	if tx.schemaAdmission == nil {
		tx.mu.Unlock()
		return false, nil
	}
	view := tx.knowledgeSchema
	if err := tx.ensureOperationAllowedLocked(transactionSchemaWrite); err != nil {
		tx.mu.Unlock()
		return true, err
	}
	if view == nil || !tx.knowledgeSchemaDirty || tx.onlineNodeIndex != nil || tx.commitLease == nil || tx.snapshotTx == nil {
		tx.mu.Unlock()
		return true, ErrInvalidData
	}
	tx.onlineNodeIndex = &onlineNodeIndexBuild{name: name, populationCut: tx.badgerReadTs}
	// Keep the compound DDL admission, but do not block data commits,
	// new tokens or WAL maintenance while walking the immutable view.
	tx.releaseWriteBarrierLocked()
	tx.schemaAdmission.tokenAdmission.Unlock()
	if admission := tx.walMutationAdmission; admission != nil {
		tx.walMutationAdmission = nil
		tx.walCommitOwner = admission.owner
		admission.releaseHeld()
	}
	tx.mu.Unlock()
	if err := view.backfillCompositeIndex(ctx, name, func(idx *CompositeIndex, visit func(NodeID, map[string]interface{}) error) error {
		if err := tx.mu.LockContext(ctx); err != nil {
			return err
		}
		defer tx.mu.Unlock()
		if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
			return err
		}
		return tx.engine.streamNodesByLabelFromPhysicalSnapshotAfterRead(ctx,
			tx.labelScanScopeLocked(), idx.Label, tx.withSnapshotViewLocked, idx.Properties,
			"", storedRead, func(node *Node) error { return visit(node.ID, node.Properties) })
	}); err != nil {
		return true, err
	}
	return true, nil
}

// PrepareOnlineSchemaCommit drains acknowledged data writes and catches up
// the private index before exclusive publication. Call it after staging the
// schema, before passing the transaction to its durable commit owner.
func (tx *BadgerTransaction) PrepareOnlineSchemaCommit(ctx context.Context) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	online := tx.onlineNodeIndex != nil
	tx.mu.Unlock()
	if !online {
		return nil
	}
	if err := tx.engine.FlushWriteBehind(ctx); err != nil {
		return err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return err
	}
	if tx.schemaRuntime == nil {
		return ErrInvalidData
	}
	idx, found := tx.schemaRuntime.GetCompositeIndex(tx.onlineNodeIndex.name)
	if !found {
		return ErrInvalidData
	}
	return tx.engine.withView(func(after *badger.Txn) error {
		if err := tx.catchUpOnlineNodeIndexLocked(ctx, idx, after, false); err != nil {
			return err
		}
		tx.onlineNodeIndex.populationCut = after.ReadTs()
		return nil
	})
}

// reconcileOnlineNodeIndexLocked updates the unpublished postings against
// the final physical cut. Caller holds the exclusive write barrier and tx.mu.
// Any lost change history, namespace reset or competing schema edit rejects
// the statement before the definition can reach the journal.
func (tx *BadgerTransaction) reconcileOnlineNodeIndexLocked(ctx context.Context) error {
	if tx.engine.prefixDroppedSince(tx.lifecycleSeq, tx.namespace) {
		return fmt.Errorf("namespace changed during the index build: %w", ErrConflict)
	}
	if !tx.schemaAdmission.tokenAdmission.TryLock() {
		return fmt.Errorf("schema tokens changed during the index build: %w", ErrConflict)
	}
	tx.onlineNodeIndex.tokenAdmission = true
	if buf := tx.engine.writeBehind; buf != nil && buf.PendingOps() != 0 {
		return fmt.Errorf("buffered write overlapped index publication: %w", ErrConflict)
	}

	idx, found := tx.schemaRuntime.GetCompositeIndex(tx.onlineNodeIndex.name)
	if !found {
		return ErrInvalidData
	}
	version := func(view *badger.Txn) (uint64, error) {
		item, err := view.Get(schemaKey(tx.namespace))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		return item.Version(), nil
	}
	return tx.withSnapshotViewLocked(func(before *badger.Txn) error {
		beforeVersion, err := version(before)
		if err != nil {
			return err
		}
		return tx.engine.withView(func(after *badger.Txn) error {
			afterVersion, err := version(after)
			if err != nil {
				return err
			}
			if beforeVersion != afterVersion {
				return fmt.Errorf("schema definition changed during the index build: %w", ErrConflict)
			}
			if err := tx.catchUpOnlineNodeIndexLocked(ctx, idx, after, true); err != nil {
				return err
			}
			idx.markFilled()
			return ctx.Err()
		})
	})
}

// catchUpOnlineNodeIndexLocked moves the private population from its most
// recent cut to after. The original begin retains physical versions and the
// complete node-change scope throughout, including between catch-up passes.
func (tx *BadgerTransaction) catchUpOnlineNodeIndexLocked(ctx context.Context, idx *CompositeIndex, after *badger.Txn, final bool) error {
	cut := tx.onlineNodeIndex.populationCut
	if cut == after.ReadTs() {
		return ctx.Err()
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	if state.semanticLabelVersion(tx.namespace, idx.Label).floor <= cut {
		state.mu.Unlock()
		return ctx.Err()
	}
	if cut < max(state.indexPrunedThrough, state.indexUncertainThrough) {
		state.mu.Unlock()
		return fmt.Errorf("index build change history was invalidated: %w", ErrConflict)
	}
	if final && len(state.indexNodes) > maxOnlineNodeIndexPublicationChanges {
		state.mu.Unlock()
		return fmt.Errorf("too many writes overlapped index publication; retry index creation: %w", ErrConflict)
	}
	nodes, _ := state.collectIndexChangesLocked(cut, tx.namespace, false, true, false)
	state.mu.Unlock()

	// The old physical read is covered by the original BEGIN's read
	// registration, whose cut is at or before every catch-up cut.
	before := tx.badgerDB.newTxnAt(cut, false)
	defer before.Discard()
	include := propertyProjectionSet(idx.Properties)
	project := func(view *badger.Txn, item *badger.Item, id NodeID) (map[string]interface{}, error) {
		if item == nil {
			return nil, nil
		}
		node, err := tx.engine.readProjectedNodeItemInTxn(view, item, id, idx.Properties, include, nodeBodyDetached)
		if err != nil || !hasLabel(node.Labels, idx.Label) {
			return nil, err
		}
		return node.Properties, nil
	}
	body := func(view *badger.Txn, id NodeID) (*badger.Item, error) {
		item, err := view.Get(nodeKey(id))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, nil
		}
		return item, err
	}
	for _, id := range nodes {
		if err := ctx.Err(); err != nil {
			return err
		}
		previous, err := body(before, id)
		if err != nil {
			return err
		}
		current, err := body(after, id)
		if err != nil {
			return err
		}
		if previous == nil && current == nil ||
			previous != nil && current != nil && previous.Version() == current.Version() {
			continue
		}
		oldProperties, err := project(before, previous, id)
		if err != nil {
			return err
		}
		newProperties, err := project(after, current, id)
		if err != nil {
			return err
		}
		if oldProperties != nil || newProperties != nil {
			if err := idx.ReplaceNode(ctx, id, oldProperties, newProperties); err != nil {
				return err
			}
		}
	}
	return nil
}
