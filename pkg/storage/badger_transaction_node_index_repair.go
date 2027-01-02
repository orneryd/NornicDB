package storage

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/util"
)

// ReconcileNodeIndexCandidates answers an equality lookup of an index for this
// transaction's snapshot: the nodes that carried label and these values of the
// first of one index's properties at its BEGIN, and as last committed the nodes
// it reads so (readsNodeLastCommittedLocked). The transaction's own writes are
// merged afterwards (MergePendingPropertyMatches, MergePendingCompositeMatches).
//
// The index's current entries and those of the past (nodeIndexHistory) give the
// answer, so a lookup looks at the entries of its own key only. The nodes that
// the index does not describe yet, because a commit is stored and still
// publishes its entries, are found by their own keys (unpublishedCommits,
// nodesAheadOfIndexesLocked). ids is the index's current answer, read by the
// caller, and stands if no commit overlapped BEGIN and none changed the indexes
// or such a node since. complete is false when the answer is not known, for
// example for an index filled after BEGIN beside later commits; the caller then
// scans the label.
func (tx *BadgerTransaction) ReconcileNodeIndexCandidates(ctx context.Context, ids []NodeID, label string, properties []string, values []interface{}) ([]NodeID, bool, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return nil, false, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, false, err
	}
	if err := tx.engine.pendingNamespaceConflict(""); err != nil {
		return nil, false, err
	}
	if tx.readsLiveWriteBehindLocked() {
		return ids, true, nil // its reads follow the current state
	}
	if tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() || tx.readTS.CommitSequence >= maxMVCCCommitSequence ||
		!tx.badgerReadHeld || !tx.indexHold.active() || tx.engine.visibilityFiltered() || tx.cutExcludesReservationLocked() {
		return nil, false, nil
	}
	if tx.inflightAtBegin == nil && len(tx.nodesAheadOfIndexesLocked()) == 0 && !tx.indexesChangedSinceCutLocked() && tx.indexScopeKnownLocked() {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		return ids, true, nil
	}
	entries, found, err := tx.nodeIndexEntriesLocked(ctx, label, properties, values)
	if err != nil {
		return nil, false, err
	}
	// Asked after the read: a write whose effects are not known raises the
	// floor before it changes an index.
	if err := ctx.Err(); err != nil || !found || !tx.indexScopeKnownLocked() {
		return nil, false, err
	}
	return entries, true, nil
}

// indexScopeKnownLocked reports whether the effects of every write since the
// transaction's snapshot are known. The caller holds tx.mu.
func (tx *BadgerTransaction) indexScopeKnownLocked() bool {
	state := &tx.engine.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	return tx.badgerReadTs >= max(state.indexPrunedThrough, state.indexUncertainThrough)
}

// unpublishedCommits are the commits in a transaction's snapshot that wrote
// nodes of its database and had not published their index entries when it first
// looked. A commit is in the snapshot of a transaction that begins from the
// moment it is stored, a little before that, so the indexes do not describe its
// nodes yet. Until all of them have published, the transaction finds these
// nodes by their own keys. It reads them once for each index it uses.
type unpublishedCommits struct {
	keys    map[uint64][]any // the publication keys of each commit, by version
	indexes map[*CompositeIndex]*unpublishedNodeKeys
}

// unpublishedNodeKeys are the entries that the nodes of unpublished commits
// have in one index as of the snapshot.
type unpublishedNodeKeys struct {
	nodes  map[NodeID]struct{}
	listed map[nodeIndexLevelKey][]NodeID
}

type nodeIndexLevelKey struct {
	level int
	key   interface{}
}

func (keys *unpublishedNodeKeys) has(id NodeID) bool {
	if keys == nil {
		return false
	}
	_, found := keys.nodes[id]
	return found
}

func (keys *unpublishedNodeKeys) under(level int, key interface{}) []NodeID {
	if keys == nil {
		return nil
	}
	return keys.listed[nodeIndexLevelKey{level: level, key: key}]
}

// unpublishedCommitsLocked returns the transaction's unpublished commits, nil
// once there are none. The caller asks before it reads an index, and holds
// tx.mu.
func (tx *BadgerTransaction) unpublishedCommitsLocked(ctx context.Context) (*unpublishedCommits, error) {
	if tx.indexesPublished {
		return nil, nil
	}
	unfinished := tx.badgerDB.oracle.stage.unfinishedThrough(tx.badgerReadTs)
	if tx.unpublished == nil {
		commits := &unpublishedCommits{keys: make(map[uint64][]any)}
		for version, keys := range unfinished {
			for _, key := range keys {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if id, node := publicationDependencyKey(key).(NodeID); node && namespaceForNodeID(id) == tx.namespace {
					commits.keys[version] = keys
					break
				}
			}
		}
		tx.unpublished = commits
	}
	for version := range tx.unpublished.keys {
		if _, waiting := unfinished[version]; waiting {
			return tx.unpublished, nil
		}
	}
	tx.indexesPublished, tx.unpublished = true, nil
	return nil, nil
}

// unpublishedNodeKeysLocked returns the entries in index of the nodes of the
// transaction's unpublished commits, nil once there are none. The caller holds
// tx.mu.
func (tx *BadgerTransaction) unpublishedNodeKeysLocked(ctx context.Context, index *CompositeIndex) (*unpublishedNodeKeys, error) {
	commits, err := tx.unpublishedCommitsLocked(ctx)
	if err != nil || commits == nil {
		return nil, err
	}
	if keys := commits.indexes[index]; keys != nil {
		return keys, nil
	}
	keys, err := buildUnpublishedNodeKeys(ctx, tx.namespace, commits.keys, index, tx.getNodeFromBadgerSnapshotProjectedLocked, nil)
	if err != nil {
		return nil, err
	}
	if commits.indexes == nil {
		commits.indexes = make(map[*CompositeIndex]*unpublishedNodeKeys)
	}
	commits.indexes[index] = keys
	return keys, nil
}

// buildUnpublishedNodeKeys is the common publication-gap repair. read must use
// the same physical cut used to capture commits; no query callback is accepted.
func buildUnpublishedNodeKeys(ctx context.Context, namespace string, commitKeys map[uint64][]any, index *CompositeIndex, read func(NodeID, []string) (*Node, error), reserve func(int64) error) (*unpublishedNodeKeys, error) {
	if reserve != nil {
		count := 0
		for _, keys := range commitKeys {
			count += len(keys)
		}
		// Current equality admission is arity one. Reserve map slots and
		// one posting per possible key before any repair state allocation.
		if err := reserve(128 + int64(count)*128); err != nil {
			return nil, err
		}
	}
	keys := &unpublishedNodeKeys{nodes: make(map[NodeID]struct{}), listed: make(map[nodeIndexLevelKey][]NodeID)}
	for _, commit := range commitKeys {
		for _, key := range commit {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			fact, ok := key.(AffectedFact)
			if !ok || fact.NodeID == "" || fact.Label != index.Label || keys.has(fact.NodeID) || namespaceForNodeID(fact.NodeID) != namespace {
				continue
			}
			keys.nodes[fact.NodeID] = struct{}{}
			node, err := read(fact.NodeID, index.Properties)
			if errors.Is(err, ErrNotFound) || err == nil && !hasLabel(node.Labels, index.Label) {
				continue // deleted, or without the label
			}
			if err != nil {
				return nil, err
			}
			var prepared preparedCompositeNodeKeys
			if err := index.prepareNodeKeys(ctx, node.Properties, &prepared); err != nil {
				return nil, err
			}
			for level := range max(1, prepared.prefixCount) {
				if key, listed := prepared.levelKey(level); listed {
					if reserve != nil {
						if err := reserve(util.EstimateCacheValueBytes(key)); err != nil {
							return nil, err
						}
					}
					at := nodeIndexLevelKey{level: level, key: key}
					keys.listed[at] = append(keys.listed[at], fact.NodeID)
				}
			}
		}
	}
	return keys, nil
}

// nodesAheadOfIndexesLocked returns the nodes that this transaction reads as
// last committed (readsNodeLastCommittedLocked) and that a stored commit has
// changed whose index entries are not published yet. A point read finds the new
// node already, so its lookups compare these nodes themselves; there are
// normally none. For the others the current entries are the last committed ones.
// The caller asks before it reads an index, and holds tx.mu.
func (tx *BadgerTransaction) nodesAheadOfIndexesLocked() map[NodeID]struct{} {
	locks := &tx.entityLocks
	if locks.latest == 0 && len(locks.endpoints) == 0 {
		return nil
	}
	return tx.badgerDB.oracle.stage.unfinishedNodes(len(locks.held)+len(locks.endpoints), tx.readsNodeLastCommittedLocked, func(visit func(NodeID)) {
		for i := range locks.held {
			if held := &locks.held[i]; held.latest && held.request.key.entityKind == nodeWriteLockKind {
				visit(NodeID(held.request.key.entityID))
			}
		}
		for id := range locks.endpoints {
			visit(id)
		}
	})
}

// cutExcludesReservationLocked reports whether a version reserved but not
// published at BEGIN is newer than the transaction's logical boundary. The
// physical snapshot might hold it all the same, and the indexes with it, so
// they do not describe what the transaction reads. BEGIN takes the boundary
// after the snapshot (mvccReservations.cutTaken), which rules this out for
// every commit it can see. Caller holds tx.mu.
func (tx *BadgerTransaction) cutExcludesReservationLocked() bool {
	if tx.inflightAtBegin == nil {
		return false
	}
	for _, entry := range tx.inflightAtBegin.entries {
		if entry.namespace == tx.namespace && (entry.sequence > tx.readTS.CommitSequence || tx.readTS.CommitSequence >= maxMVCCCommitSequence) {
			return true
		}
	}
	return false
}

// clearIndexRepairLabelProbesLocked drops label probe lower bounds when the
// transaction's snapshot changes or closes.
func (tx *BadgerTransaction) clearIndexRepairLabelProbesLocked() {
	tx.indexRepairCurrentLabel = ""
	tx.indexRepairCurrentLabelGen = 0
	tx.indexRepairCurrentLabelMin = 0
	tx.labelNodes, tx.indexPasts = nil, nil
}
