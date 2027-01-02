package storage

import (
	"context"
	"errors"
)

// PropertyIndexView reads the arity-1 property indexes of a schema in value
// order, by range and for not-null values: as last committed, or as one
// transaction sees them. It is the one owner of these reads and of the decision
// whether an index may answer them.
//
// An explicit transaction reads as of its BEGIN. Until a node is written, by it
// or by a commit since, the committed entries are what it sees. After that they
// are corrected key by key (transactionIndexEntries), unless something rests on
// the read of the label that an index does not give (mayCorrectLocked): then
// the view does not answer, and the caller reads the label.
type PropertyIndexView struct {
	schema *SchemaManager
	tx     *BadgerTransaction
	// atSnapshot is whether the transaction reads as of its BEGIN. Others read
	// the committed entries until they have written a node.
	atSnapshot bool
	// single is whether the read is all that its MATCH asks for.
	single bool
}

// PropertyIndexes returns the view of sm's property indexes as last committed.
func (sm *SchemaManager) PropertyIndexes() PropertyIndexView {
	return PropertyIndexView{schema: sm}
}

// PropertyIndexesIn returns the view that tx has of sm's property indexes.
// atSnapshot is whether it reads as of its BEGIN, and single whether the read is
// that of a MATCH of one node, no end of a relationship pattern.
func (sm *SchemaManager) PropertyIndexesIn(tx *BadgerTransaction, atSnapshot, single bool) PropertyIndexView {
	return PropertyIndexView{schema: sm, tx: tx, atSnapshot: atSnapshot, single: single}
}

// Schema returns the schema whose indexes the view reads.
func (v PropertyIndexView) Schema() *SchemaManager { return v.schema }

// Available reports whether the view answers reads, ordered ones or not, after
// what the transaction has written.
func (v PropertyIndexView) Available(ctx context.Context, ordered bool) bool {
	if v.tx == nil {
		return true
	}
	v.tx.mu.Lock()
	defer v.tx.mu.Unlock()
	return !v.tx.wroteNodesLocked() || v.atSnapshot && !v.tx.readsLiveWriteBehindLocked() && v.mayCorrectLocked(ctx, ordered)
}

func (tx *BadgerTransaction) wroteNodesLocked() bool {
	return len(tx.pendingNodes) > 0 || len(tx.deletedNodes) > 0
}

// mayCorrectLocked reports whether the corrected entries may answer a read. They
// are exactly the nodes that the transaction sees now, but some reads need more
// of what a read of the label does. The caller holds tx.mu.
func (v PropertyIndexView) mayCorrectLocked(ctx context.Context, ordered bool) bool {
	tx := v.tx
	if tx.mutationSources.tracking {
		// The answer rests on nodes that the condition turned away, too: they
		// are dependencies of the commit, and an index does not hand them out.
		scope := MutationReadScopeOf(ctx)
		if scope == nil || !scope.After && (!scope.Candidates || scope.Weighs) {
			return false
		}
	}
	if tx.mixedReadCut.Load() {
		return false // the population of the label is compared
	}
	// Other ends of a locked node are read as last committed: a commit can move
	// one between the read of the index and that of the node.
	if ordered && len(tx.entityLocks.endpoints) > 0 {
		return false
	}
	// A walk from a locked node finds its other ends as last committed, which no
	// index as of BEGIN can list before the walk.
	return v.single || tx.namespaceSnapshotCurrentLocked() || !tx.locksCommittedNodeLocked()
}

// locksCommittedNodeLocked reports whether the transaction holds the write lock
// of a node that it has not created. It looks at each lock once. The caller holds
// tx.mu.
func (tx *BadgerTransaction) locksCommittedNodeLocked() bool {
	locks := &tx.entityLocks
	for ; !locks.committed && locks.asked < len(locks.held); locks.asked++ {
		key := locks.held[locks.asked].request.key
		locks.committed = key.entityKind == nodeWriteLockKind && tx.pendingCreateNodeOperationIndexLocked(NodeID(key.entityID)) < 0
	}
	return locks.committed
}

// read takes one membership snapshot of an index for the view. exists is false
// when there is no such filled index and when the view does not answer.
func (v PropertyIndexView) read(ctx context.Context, label, property string, request propertyIndexRead) (snapshot propertyIndexSnapshot, exists bool, err error) {
	if v.tx == nil {
		return v.schema.readPropertyIndexSnapshot(ctx, label, property, request)
	}
	if err := v.tx.clientOwnershipError(transactionRead); err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	if err := v.tx.mu.LockContext(ctx); err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	defer v.tx.mu.Unlock()
	if err := v.tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	if err := v.tx.engine.pendingNamespaceConflict(""); err != nil {
		return propertyIndexSnapshot{}, false, err
	}
	if !v.atSnapshot || v.tx.readsLiveWriteBehindLocked() {
		if v.tx.wroteNodesLocked() {
			return propertyIndexSnapshot{}, false, nil
		}
		return v.schema.readPropertyIndexSnapshot(ctx, label, property, request)
	}
	if !v.tx.readsIndexesAtSnapshotLocked() {
		return propertyIndexSnapshot{}, false, nil
	}
	request.tx = &transactionIndexEntries{tx: v.tx, mayCorrect: v.mayCorrectLocked(ctx, !request.unordered), limit: request.limit, listed: request.listed}
	snapshot, exists, err = v.schema.readPropertyIndexSnapshot(ctx, label, property, request)
	if errors.Is(err, errTransactionIndexEntriesUnknown) {
		return propertyIndexSnapshot{}, false, nil
	}
	if err == nil && exists {
		// It has read as of its snapshot, whether or not a node is read now.
		v.tx.observed = true
	}
	return snapshot, exists, err
}

// readsIndexesAtSnapshotLocked reports whether the indexes and their history
// can describe the transaction's snapshot. The caller holds tx.mu.
func (tx *BadgerTransaction) readsIndexesAtSnapshotLocked() bool {
	return tx.namespace != "" && !tx.readTS.IsZero() && tx.indexReadVersionAtPinnedCut() && tx.readTS.CommitSequence < maxMVCCCommitSequence &&
		tx.badgerReadHeld && tx.indexHold.active() && !tx.engine.visibilityFiltered() && !tx.cutExcludesReservationLocked()
}

// errTransactionIndexEntriesUnknown ends an index read that does not answer for
// the transaction. It does not leave PropertyIndexView.
var errTransactionIndexEntriesUnknown = errors.New("index entries of the transaction are not known")

// transactionIndexEntries is what separates the entries a transaction sees in
// one arity-1 index from those the index lists now. keep drops a listed node
// that it has written, that a later commit moved, or that the index describes
// too early or too late; addTo adds by key the nodes that belong there. They
// come from the index's past (nodeIndexHistory) and the transaction's own
// writes: what others changed elsewhere makes no difference to them.
type transactionIndexEntries struct {
	tx *BadgerTransaction
	// mayCorrect is mayCorrectLocked's answer, and corrected whether there was
	// something to correct.
	mayCorrect, corrected bool
	// limit is the read's own, listed the number of entries that its windows
	// before this one have captured, and budget the number from which on reading
	// the label is cheaper, negative without one.
	limit, listed int
	budget        int64

	// past is what the index no longer says of the snapshot.
	past        *transactionIndexPast
	unpublished *unpublishedNodeKeys
	// ahead are nodes read as last committed that the index does not describe
	// yet, and aheadKeys their entries.
	ahead     map[NodeID]struct{}
	aheadKeys map[NodeID]interface{}
}

// prepare finds the nodes that index does not describe yet. It is called
// before the index is read: a commit that finishes meanwhile is in both.
func (t *transactionIndexEntries) prepare(ctx context.Context, index *PropertyIndex) error {
	t.past, t.unpublished, t.ahead, t.aheadKeys, t.corrected, t.budget = nil, nil, nil, nil, false, -1
	if t.tx.wroteNodesLocked() || t.tx.indexesChangedSinceCutLocked() {
		if !t.mayCorrect {
			return errTransactionIndexEntriesUnknown
		}
		if err := t.decide(ctx, index); err != nil {
			return err
		}
	}
	t.ahead = t.tx.nodesAheadOfIndexesLocked()
	for id := range t.ahead {
		if err := ctx.Err(); err != nil {
			return err
		}
		node, err := t.tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: index.Properties, visibility: visibleRead})
		if errors.Is(err, ErrNotFound) || err == nil && !hasLabel(node.Labels, index.Label) {
			continue
		}
		if err != nil {
			return err
		}
		key, listed, err := indexNonNilMembershipKey(ctx, node.Properties[index.Properties[0]])
		if err != nil {
			return err
		}
		if listed {
			if t.aheadKeys == nil {
				t.aheadKeys = make(map[NodeID]interface{})
			}
			t.aheadKeys[id] = key
		}
	}
	var err error
	t.unpublished, err = t.tx.unpublishedNodeKeysLocked(ctx, index)
	return err
}

// decide ends the read when the label is read for less. An ordered read goes on
// from window to window until its page is full: all of them count together, so
// that a condition which turns nearly every node away does not lead it through
// the whole index. The index still answers as long as nothing has been written:
// then it is the committed read.
func (t *transactionIndexEntries) decide(ctx context.Context, index *PropertyIndex) error {
	nodes, err := t.tx.labelNodesLocked(ctx, index.Label)
	if err != nil {
		return err
	}
	budget := propertyIndexBudget(t.tx.indexPastRecordsLocked(index), nodes)
	if budget < 0 || t.limit >= 0 && int64(t.listed)+int64(t.limit) > budget {
		return errTransactionIndexEntriesUnknown
	}
	if t.limit < 0 {
		t.budget = budget
	}
	return nil
}

// exceeds reports whether so many entries are more than reading the label costs.
func (t *transactionIndexEntries) exceeds(entries int) bool {
	return t != nil && t.budget >= 0 && int64(entries) > t.budget
}

// open takes what index's past says of the snapshot. The caller holds index.mu: a
// commit notes a change under it, so the listed entries and the past agree.
func (t *transactionIndexEntries) open(ctx context.Context, index *PropertyIndex) error {
	tx := t.tx
	if !tx.indexScopeKnownLocked() {
		return errTransactionIndexEntriesUnknown
	}
	moved := tx.indexesChangedSinceCutLocked()
	if !moved && t.unpublished == nil && len(t.ahead) == 0 && !tx.wroteNodesLocked() {
		return nil
	}
	if !t.mayCorrect {
		return errTransactionIndexEntriesUnknown
	}
	t.corrected = true
	if !moved && t.unpublished == nil && len(t.ahead) == 0 {
		return nil
	}
	if filled := index.filledAt.Load(); filled == 0 || filled > tx.indexFills || index.dropped.Load() {
		return errTransactionIndexEntriesUnknown
	}
	var err error
	t.past, err = tx.indexPastLocked(ctx, index)
	return err
}

func (t *transactionIndexEntries) written(id NodeID) bool {
	if _, rewritten := t.tx.pendingNodes[id]; rewritten {
		return true
	}
	_, deleted := t.tx.deletedNodes[id]
	return deleted
}

// keep reports whether the transaction sees a node under the key that the index
// lists it under now.
func (t *transactionIndexEntries) keep(id NodeID) bool {
	if t.written(id) {
		return false
	}
	if t.tx.readsNodeLastCommittedLocked(id) {
		_, ahead := t.ahead[id]
		return !ahead
	}
	if t.past != nil {
		if _, moved := t.past.moved[id]; moved {
			return false
		}
	}
	return !t.unpublished.has(id)
}

// addTo adds the entries that index does not list now to entries, by key, those
// outside bounds left out.
func (t *transactionIndexEntries) addTo(ctx context.Context, entries map[interface{}][]NodeID, index *PropertyIndex, bounds PropertyIndexBounds) (map[interface{}][]NodeID, error) {
	add := func(key interface{}, id NodeID) {
		if key == nil || !bounds.mayHold(key) {
			return
		}
		if entries == nil {
			entries = make(map[interface{}][]NodeID)
		}
		entries[key] = append(entries[key], id)
	}
	if err := t.tx.visitPendingIndexKeysLocked(ctx, index.Label, index.Properties[0], add); err != nil {
		return nil, err
	}
	for id, key := range t.aheadKeys {
		if !t.written(id) {
			add(key, id)
		}
	}
	atSnapshot := func(id NodeID) bool { return !t.written(id) && !t.tx.readsNodeLastCommittedLocked(id) }
	var cancellation bulkReadCancellation
	var removed map[interface{}][]NodeID
	if t.past != nil {
		removed = t.past.removed
	}
	for key, ids := range removed {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		if !bounds.mayHold(key) {
			continue
		}
		for _, id := range ids {
			if err := cancellation.check(ctx); err != nil {
				return nil, err
			}
			if !t.unpublished.has(id) && atSnapshot(id) {
				add(key, id)
			}
		}
	}
	if t.unpublished != nil {
		for at, ids := range t.unpublished.listed {
			for _, id := range ids {
				if err := cancellation.check(ctx); err != nil {
					return nil, err
				}
				if atSnapshot(id) {
					add(at.key, id)
				}
			}
		}
	}
	return entries, ctx.Err()
}

// certain reports whether the entries still are the transaction's after the
// index was read: a write whose effects are not known raises the floor before
// it changes an index, and a dropped index has lost its past.
func (t *transactionIndexEntries) certain(index *PropertyIndex) bool {
	return t == nil || t.tx.indexScopeKnownLocked() && !index.dropped.Load()
}

// visitPendingIndexKeysLocked visits the transaction's written nodes with label
// and a non-null property, with their index keys: from the pending index once
// there is one (pendingIndexLocked). The caller holds tx.mu.
func (tx *BadgerTransaction) visitPendingIndexKeysLocked(ctx context.Context, label, property string, visit func(key interface{}, id NodeID)) error {
	if len(tx.pendingNodes) == 0 {
		return ctx.Err()
	}
	index, err := tx.pendingIndexLocked(ctx)
	if err != nil {
		return err
	}
	var cancellation bulkReadCancellation
	if index != nil {
		if err := tx.trackPendingLocked(ctx, index, label, property); err != nil {
			return err
		}
		for id, key := range index.byProperty[nodePropertyKey{label: label, property: property}] {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			visit(key, id)
		}
		return ctx.Err()
	}
	for id, node := range tx.pendingNodes {
		if !hasLabel(node.Labels, label) {
			continue
		}
		key, listed, err := indexNonNilMembershipKey(ctx, node.Properties[property])
		if err != nil {
			return err
		}
		if listed {
			visit(key, id)
		}
	}
	return ctx.Err()
}

// mayHold reports whether a key can lie within bounds by its place in the
// order of the keys. Keys of another type than a bound can pass; the exact
// range (propertyIndexKeyRange) leaves them out.
func (bounds PropertyIndexBounds) mayHold(key interface{}) bool {
	return (!bounds.HasLower || compareSchemaIndexValues(key, bounds.Lower) >= 0) &&
		(!bounds.HasUpper || compareSchemaIndexValues(key, bounds.Upper) <= 0)
}
