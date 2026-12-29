package storage

import (
	"context"
	"errors"
	"slices"
	"unsafe"

	"github.com/dgraph-io/badger/v4"
)

// MutationNodePopulationEquality is an optional already-resolved single-string
// equality that bounds candidate membership. The caller must guarantee that
// matches can only admit nodes carrying this property/value; the canonical
// query owner supplies its already-resolved required-property map. It never replaces native direct
// guards. Reserve/Release own only call-local scratch, and must be supplied as
// a pair; a failed Reserve may retain a partial charge in its caller's lease.
// Callers close that lease after this operation, including refusal.
type MutationNodePopulationEquality struct {
	Property string
	Value    string
	Reserve  func(int64) error
	Release  func(int64)
}

// mutationEqualityScratch retains successful reservations until all candidate
// slices/repair maps and the captured view have left the native callback.
type mutationEqualityScratch struct {
	request *MutationNodePopulationEquality
	bytes   int64
}

func (scratch *mutationEqualityScratch) reserve(bytes int64) error {
	if bytes == 0 {
		return nil
	}
	if err := scratch.request.Reserve(bytes); err != nil {
		return err
	}
	scratch.bytes += bytes
	return nil
}

func (scratch *mutationEqualityScratch) close() {
	scratch.request.Release(scratch.bytes)
	scratch.bytes = 0
}

func (tx *BadgerTransaction) populationEqualityIndex(ctx context.Context, labels []string, request *MutationNodePopulationEquality) (*CompositeIndex, error) {
	if request == nil || request.Property == "" || request.Reserve == nil || request.Release == nil || len(labels) != 1 ||
		tx.namespace == "" || !tx.indexReadVersionAtPinnedCut() || !tx.badgerReadHeld || !tx.indexHold.active() ||
		tx.engine.visibilityFiltered() || tx.cutExcludesReservationLocked() || !tx.indexScopeKnownLocked() {
		return nil, nil
	}
	index, err := tx.engine.GetSchemaForNamespace(tx.namespace).equalityIndexFilledBefore(ctx, labels[0], []string{request.Property}, tx.indexFills)
	if err != nil || index == nil {
		return nil, err
	}
	if len(index.Properties) != 1 || index.OwningConstraint == "" {
		return nil, nil
	}
	complete, err := populationEqualityIndexComplete(ctx, index, request.Value, tx.indexFills)
	if err != nil || !complete {
		return nil, err
	}
	return index, nil
}

func populationEqualityIndexComplete(ctx context.Context, index *CompositeIndex, value string, fills uint64) (bool, error) {
	if err := index.mu.RLockContext(ctx); err != nil {
		return false, err
	}
	defer index.mu.RUnlock()
	_, incomplete := index.incompleteValues[value]
	filled := index.filledAt.Load()
	return !index.dropped.Load() && !index.unfilled.Load() && index.uniqueValuesComplete.Load() &&
		filled != 0 && filled <= fills && !incomplete, ctx.Err()
}

// withPopulationEqualityView holds index history BEFORE taking the same
// physical current view used by body admission. The existing managed admission
// owns DB lifetime; a generation mismatch declines only the narrowing proof.
func (tx *BadgerTransaction) withPopulationEqualityView(ctx context.Context, scratch *mutationEqualityScratch, read func(*badger.Txn, bool) error) error {
	if err := scratch.reserve(int64(unsafe.Sizeof(nodeIndexHold{})) + 128); err != nil {
		return err
	}
	db, err := tx.engine.beginHelperTxn()
	if err != nil {
		return err
	}
	defer tx.engine.work.Leave()
	hold := tx.engine.holdNodeIndexEntries(db)
	defer hold.release()
	view, err := tx.engine.captureReadView(ctx, nil, readViewOptions{scope: tx.namespace})
	if err != nil {
		return err
	}
	known := view.db == db && db == tx.badgerDB && hold.active()
	if known {
		hold.moveTo(view.readTs)
	}
	return view.readAndClose(ctx, func(current *badger.Txn) error { return read(current, known) })
}

// populationEqualityCandidates supplies a complete two-cut union, never a
// substitute delta. The caller intersects it with the original complete delta.
func (tx *BadgerTransaction) populationEqualityCandidates(ctx context.Context, current *badger.Txn, index *CompositeIndex, scratch *mutationEqualityScratch) (before, after []NodeID, complete bool, err error) {
	request := scratch.request
	// Keep the original transaction's latest-owned corrections on that side.
	// The canonical stage helper may build one temporary identity map for them.
	if tx.entityLocks.latest != 0 || len(tx.entityLocks.endpoints) != 0 {
		if err := scratch.reserve(mutationPhaseMapBytes[struct{}](len(tx.entityLocks.held) + len(tx.entityLocks.endpoints))); err != nil {
			return nil, nil, false, err
		}
	}
	ahead := tx.nodesAheadOfIndexesLocked()
	oldUnpublished, err := tx.populationEqualityRepair(ctx, tx.badgerReadTs, index, tx.getNodeFromBadgerSnapshotProjectedLocked, scratch)
	if err != nil {
		return nil, nil, false, err
	}
	// The original population validator separately skips latest-owned identities.
	before, err = tx.indexHold.history.entriesAtCut(ctx, nodeIndexReadCut{version: tx.badgerReadTs, owner: tx}, index, 0, request.Value, oldUnpublished, ahead, scratch.reserve)
	if err != nil {
		return nil, nil, false, err
	}
	unpublished, err := tx.populationEqualityRepair(ctx, current.ReadTs(), index, func(id NodeID, properties []string) (*Node, error) {
		item, err := current.Get(nodeKey(id))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		return tx.engine.readProjectedNodeItemInTxn(current, item, id, properties, propertyProjectionSet(properties), nodeBodyDetached)
	}, scratch)
	if err != nil {
		return nil, nil, false, err
	}
	after, err = tx.indexHold.history.entriesAtCut(ctx, nodeIndexReadCut{version: current.ReadTs()}, index, 0, request.Value, unpublished, nil, scratch.reserve)
	if err != nil {
		return nil, nil, false, err
	}
	complete, err = populationEqualityIndexComplete(ctx, index, request.Value, tx.indexFills)
	complete = complete && tx.indexScopeKnownLocked()
	return before, after, complete, err
}

// Both repairs are ephemeral: this operation must not install a newly retained
// original-cut cache outside its scratch lease. The canonical builder and
// physical original reader remain shared with ordinary index reconciliation.
func (tx *BadgerTransaction) populationEqualityRepair(ctx context.Context, cut uint64, index *CompositeIndex, read func(NodeID, []string) (*Node, error), scratch *mutationEqualityScratch) (*unpublishedNodeKeys, error) {
	commits, err := tx.badgerDB.oracle.stage.unfinishedThroughReserved(cut, scratch.reserve)
	if err != nil || len(commits) == 0 {
		return nil, err
	}
	return buildUnpublishedNodeKeys(ctx, tx.namespace, commits, index, read, scratch.reserve)
}

func populationEqualityContains(before, after []NodeID, id NodeID) bool {
	return slices.Contains(before, id) || slices.Contains(after, id)
}
