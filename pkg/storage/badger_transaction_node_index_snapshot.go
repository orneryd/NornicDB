package storage

import "context"

// CurrentNodeIndexMatchesSnapshot reports whether current node postings still
// describe this transaction's read view. Callers must check again after an
// index read: a peer may commit while the posting is being acquired. The
// write-behind read-committed view follows current state, like derived counts.
func (tx *BadgerTransaction) CurrentNodeIndexMatchesSnapshot(ctx context.Context) (bool, error) {
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return false, err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return false, err
	}
	if err := tx.engine.pendingNamespaceConflict(""); err != nil {
		return false, err
	}
	if tx.engine.writeBehind != nil {
		return tx.committedCountersDescribeRowsLocked(), nil
	}
	if tx.namespace == "" || tx.readTS.IsZero() || !tx.indexReadVersionAtPinnedCut() ||
		tx.inflightAtBegin != nil || !tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return false, nil
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.all > tx.badgerReadTs {
		return false, nil
	}
	// latest bounds every retained per-node scope. With no durable publication
	// beyond this snapshot, checking each node floor cannot change the answer.
	if state.latest <= tx.badgerReadTs {
		return true, nil
	}
	// Relationship-only commits do not change node postings. Preserve the
	// existing fallback after any node write; a later property-index repair
	// can narrow this decision to the queried key.
	for id, changedAt := range state.nodes {
		if changedAt > tx.badgerReadTs && namespaceForNodeID(id) == tx.namespace {
			return false, nil
		}
	}
	return true, nil
}

// CurrentNodeChangesSinceSnapshot returns the retained physical node IDs
// changed since this transaction's pinned read cut. An unchanged label needs
// no probes. When the durable change scope was coarsened, complete is false
// and callers must scan instead. IDs include the namespace prefix and may
// contain unrelated labels.
func (tx *BadgerTransaction) CurrentNodeChangesSinceSnapshot(ctx context.Context, label string) ([]NodeID, bool, error) {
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
	if tx.engine.writeBehind != nil || tx.namespace == "" || tx.readTS.IsZero() ||
		!tx.indexReadVersionAtPinnedCut() || !tx.badgerReadHeld || tx.engine.visibilityFiltered() {
		return nil, false, nil
	}
	if label != "" && tx.inflightAtBegin == nil {
		state := &tx.engine.durableCaches
		state.mu.Lock()
		unchanged := state.labelFloor(label) <= tx.badgerReadTs
		state.mu.Unlock()
		if unchanged {
			return nil, true, ctx.Err()
		}
	}
	nodes, _, complete, err := tx.snapshotIndexChanges(ctx)
	return nodes, complete, err
}
