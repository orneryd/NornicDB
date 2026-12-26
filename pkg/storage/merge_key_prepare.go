package storage

import "context"

// MergeNodePreparer is the capability of a transactional storage view that
// admits a MERGE node's unique keys before the MERGE looks the node up: the
// transaction itself, and the views that route a statement's writes to one.
// Callers discover it on the storage a statement runs against instead of
// asserting a concrete engine type, so every view that owns a transaction
// queues concurrent MERGEs of one key the same way.
type MergeNodePreparer interface {
	PrepareMergeNode(ctx context.Context, labels []string, props map[string]interface{}) error
	PrepareMergeNodeForWrite(ctx context.Context, labels []string, props map[string]interface{}) error
}

var _ MergeNodePreparer = (*BadgerTransaction)(nil)

type nodeKeyOperation uint8

const (
	mergeRead nodeKeyOperation = iota
	mergeWrite
	explicitCreate
)

// PrepareCreateNode reserves an explicit CREATE's complete unique keys
// until the transaction ends. For example, a concurrent MERGE of a new
// (:Item {id: 1}) must see the creator's outcome before looking up id.
func (tx *BadgerTransaction) PrepareCreateNode(ctx context.Context, labels []string, props map[string]interface{}) error {
	return tx.prepareKeyedNode(ctx, labels, props, explicitCreate)
}

// PrepareMergeNode admits every complete UNIQUE / NODE KEY tuple in a MERGE
// node's property map before its snapshot lookup. It uses commit's canonical
// key projection and registry, retaining acquired keys until transaction end.
// A peer committed after an unobserved snapshot is caught up; a snapshot that
// has already been read or written returns retryable ErrConflict instead, unless
// it shows the node with the same labels and props.
// A wait for a key another transaction holds ends as PrepareMergeKey says:
// with ErrDeadlock, ctx's error, or ErrLockWaitTimeout at the server's
// transaction timeout; a wait past the slow-query threshold is logged.
func (tx *BadgerTransaction) PrepareMergeNode(ctx context.Context, labels []string, props map[string]interface{}) error {
	return tx.prepareKeyedNode(ctx, labels, props, mergeRead)
}

// PrepareMergeNodeForWrite admits a MERGE node like PrepareMergeNode, for a
// statement that writes the node the MERGE matches (ON MATCH SET, or a later
// SET, REMOVE or DELETE of it). It takes each key's lock even when the key's
// node exists, so concurrent MERGE writers of one node serialize as in Neo4j:
// each waits for the one before it to end, then catches up to its commit and
// writes on top of it, instead of failing at commit because both wrote the
// node from the same snapshot (NOR-117). A commit of the node still in the
// write-behind buffer is landed first (settleBufferedNode). If a creator
// publishes a previously absent key during admission, a prior reader with no
// staged writes can lock that holder for update without moving its snapshot.
func (tx *BadgerTransaction) PrepareMergeNodeForWrite(ctx context.Context, labels []string, props map[string]interface{}) error {
	return tx.prepareKeyedNode(ctx, labels, props, mergeWrite)
}

func (tx *BadgerTransaction) prepareKeyedNode(ctx context.Context, labels []string, props map[string]interface{}, operation nodeKeyOperation) error {
	if err := tx.clientOwnershipError(transactionDataWrite); err != nil {
		return err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	if tx.Status != TxStatusActive || tx.namespace == "" || tx.snapshotTx == nil {
		tx.mu.Unlock()
		return nil
	}
	namespace, engine := tx.namespace, tx.engine
	holdsGate := tx.commitLease != nil
	tx.mu.Unlock()
	if err := engine.initializeManagedEntityNamespace(ctx, namespace); err != nil {
		return err
	}
	var waited map[uniqueConstraintLockKey]bool
	if operation != explicitCreate {
		var err error
		waited, err = tx.awaitNodeCreators(ctx, engine.GetSchemaForNamespace(namespace), namespace, labels, props, holdsGate)
		if err != nil {
			return err
		}
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	if err := tx.clientOwnershipError(transactionDataWrite); err != nil {
		tx.mu.Unlock()
		return err
	}
	if tx.Status != TxStatusActive {
		tx.mu.Unlock()
		return nil
	}
	// Reserve keys, not a store-wide publication lease. A transaction may
	// remain idle or need exclusive maintenance (such as initial quota
	// accounting) before commit. PublishCommit takes the gate and checks
	// namespace retirement and constraint values again under it.
	if err := engine.pendingNamespaceConflict(namespace); err != nil {
		tx.mu.Unlock()
		return err
	}
	if len(waited) > 0 && engine.prefixDroppedSince(tx.lifecycleSeq, namespace) {
		tx.mu.Unlock()
		return ErrConflict
	}
	// Recompute keys because DDL may have finished while
	// waiting for the creator.
	schema := engine.GetSchemaForNamespace(namespace)
	tx.mu.Unlock()

	keys, err := schema.uniqueMergeKeys(ctx, labels, props)
	if err != nil {
		return err
	}
	for _, key := range keys {
		key.waitedForCreator = waited[key.lock]
		if operation == explicitCreate {
			key.lock.creator, key.lock.shared = true, true
		}
		if err := tx.prepareMergeAdmissionKey(ctx, schema, namespace, key, props, operation == mergeWrite); err != nil {
			return err
		}
	}
	return nil
}

func (tx *BadgerTransaction) prepareMergeAdmissionKey(ctx context.Context, schema *SchemaManager, namespace string, key mergeAdmissionKey, props map[string]interface{}, write bool) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	_, held := tx.mergeKeyReleases[key.lock]
	if key.lock.creator && !held {
		// A MERGE creating the node already owns the publishing key.
		canonical := key.lock
		canonical.creator, canonical.shared = false, false
		_, held = tx.mergeKeyReleases[canonical]
	}
	active := tx.Status == TxStatusActive
	tx.mu.Unlock()
	if !active || held {
		return nil
	}
	wait := tx.mergeKeyWait(namespace)
	var nodeID NodeID
	var found bool
	wasAbsent := key.waitedForCreator
	if !key.lock.creator {
		var complete bool
		var err error
		nodeID, found, complete, err = tx.mergeAdmissionHolder(ctx, schema, namespace, key, props)
		if err != nil {
			return err
		}
		if found && !write {
			return tx.catchUpToNode(ctx, nodeID, func() *MutationReadNames { return key.found(props) })
		}
		if !found && !complete {
			return nil
		}
		wasAbsent = wasAbsent || !found
	}
	var release func()
	for {
		// Follow SET's lock order, including when a creator publishes a
		// previously missing holder while this writer waits for its key.
		holder := nodeID
		if found && write {
			if _, err := tx.lockEntityForWrite(ctx, bufferedNodeEntity, string(holder)); err != nil {
				return err
			}
		}
		var err error
		release, err = schema.acquireUniqueConstraintLocks(ctx, tx.ID, []uniqueConstraintLockKey{key.lock}, &wait)
		if err != nil {
			return err
		}
		if key.lock.creator {
			break
		}
		nodeID, found, _, err = tx.mergeAdmissionHolder(ctx, schema, namespace, key, props)
		if err != nil {
			release()
			return err
		}
		if holder != "" && (!found || nodeID != holder) {
			release()
			return ErrConflict
		}
		if !write || !found || holder != "" {
			break
		}
		// Newly published holder. Drop only this provisional key before
		// acquiring the entity. The second pass must verify that same
		// holder or return a conflict, never chase replacements.
		release()
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		release()
		return err
	}
	if _, held = tx.mergeKeyReleases[key.lock]; tx.Status != TxStatusActive || held {
		tx.mu.Unlock()
		release()
		return nil
	}
	if tx.mergeKeyReleases == nil {
		tx.mergeKeyReleases = make(map[uniqueConstraintLockKey]func(), 1)
	}
	tx.mergeKeyReleases[key.lock] = release
	tx.mu.Unlock()
	if key.lock.creator {
		return nil
	}
	if found {
		if write {
			if err := tx.settleBufferedNode(ctx, nodeID); err != nil {
				return err
			}
			// The writer rechecked the unique holder under both the
			// entity and key locks. Only this node is current. Never advance
			// a transaction that has already observed its snapshot.
			tx.mu.Lock()
			heldNode := tx.entityLocks.find(entityWriteLockKey(bufferedNodeEntity, string(nodeID)))
			useLocked := heldNode != nil && heldNode.latest && tx.observedLocked() &&
				(tx.readsPinnedSnapshotBodyLocked() || heldNode.waited || wasAbsent)
			if useLocked && tx.engine.writeBehind == nil && (heldNode.waited || wasAbsent) {
				tx.mixedReadCut.Store(true)
			}
			tx.mu.Unlock()
			if useLocked {
				return nil
			}
		}
		return tx.catchUpToNode(ctx, nodeID, nil)
	}
	return nil
}

// awaitNodeCreators waits before taking either the MERGE publication key
// or the lifecycle gate. A queued schema writer can otherwise block the
// creator from entering commit while it waits for the MERGE's gate lease.
func (tx *BadgerTransaction) awaitNodeCreators(ctx context.Context, schema *SchemaManager, namespace string, labels []string, props map[string]any, holdsGate bool) (map[uniqueConstraintLockKey]bool, error) {
	schema.uniqueConstraintCommitLocksMu.Lock()
	idle := len(schema.uniqueConstraintCommitLocks) == 0
	schema.uniqueConstraintCommitLocksMu.Unlock()
	if idle {
		return nil, nil
	}
	keys, err := schema.uniqueMergeKeys(ctx, labels, props)
	if err != nil {
		return nil, err
	}
	var waited map[uniqueConstraintLockKey]bool
	for _, key := range keys {
		reservation := key.lock
		reservation.creator = true
		schema.uniqueConstraintCommitLocksMu.Lock()
		lock := schema.uniqueConstraintCommitLocks[reservation]
		pending := lock != nil && (lock.readerCount() > 1 || lock.readerCount() == 1 && lock.readerHoldsFor(tx.ID) == 0)
		schema.uniqueConstraintCommitLocksMu.Unlock()
		if !pending {
			continue
		}
		_, found, complete, err := tx.mergeAdmissionHolder(ctx, schema, namespace, key, props)
		if err != nil {
			return nil, err
		}
		if found || !complete {
			continue
		}
		if holdsGate {
			// A previous admission pins that lease until commit. Never
			// drop its protection or wait for another creator under it.
			return nil, ErrConflict
		}
		wait := tx.mergeKeyWait(namespace)
		release, err := schema.acquireUniqueConstraintLocks(ctx, tx.ID, []uniqueConstraintLockKey{reservation}, &wait)
		if err != nil {
			return nil, err
		}
		release()
		if waited == nil {
			waited = make(map[uniqueConstraintLockKey]bool)
		}
		waited[key.lock] = true
	}
	return waited, nil
}

// settleBufferedNode lands a write-behind buffered commit of nodeID in Badger
// before a MERGE writer that holds the node's key catches up to it. Until the
// flusher lands it, the node's MVCC head doesn't show that commit, and the
// flush would later write the node behind the writer's Badger snapshot, so
// the writer's commit would lose to it. Once landed, a writer that has
// observed nothing moves to a snapshot taken now, even if the buffer has
// already drained: its ACK may precede the transaction while the physical
// flush follows it. A transaction with observations keeps its original snapshot.
// catchUpToNode checks the landed head against that snapshot using the
// acknowledgement time. A flush alone cannot make an older write stale.
func (tx *BadgerTransaction) settleBufferedNode(ctx context.Context, nodeID NodeID) error {
	buffer := tx.engine.writeBehind
	if buffer == nil {
		return nil
	}
	_, pending, _ := buffer.GetNode(nodeID)
	if pending {
		if err := buffer.flushContext(ctx, true, false); err != nil {
			return err
		}
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive || tx.observedLocked() {
		return nil
	}
	return tx.advanceSnapshotLocked(ctx, false)
}

// mergeAdmissionHolder reads key's committed holder, outside the transaction
// snapshot. Scalar admission retains its existing cache contract; composite
// admission takes the candidate of the constraint's complete equality index
// that commit validation would reject the tuple for (committedKeyHolder).
func (tx *BadgerTransaction) mergeAdmissionHolder(ctx context.Context, schema *SchemaManager, namespace string, key mergeAdmissionKey, props map[string]interface{}) (NodeID, bool, bool, error) {
	label, properties := key.lock.label, key.properties
	if len(properties) == 1 {
		nodeID, found, _, complete, err := schema.LookupUniqueConstraintValue(ctx, label, properties[0], props[properties[0]])
		return nodeID, found, complete, err
	}
	idx, err := schema.filledKeyIndex(ctx, label, properties)
	if err != nil {
		return "", false, false, err
	}
	if idx == nil {
		return "", false, false, nil
	}
	hash, _ := key.lock.value.(string)
	ids, err := idx.lookupFullHash(ctx, hash)
	if err != nil {
		return "", false, false, err
	}
	var cancellation bulkReadCancellation
	for _, id := range ids {
		if err := cancellation.check(ctx); err != nil {
			return "", false, false, err
		}
		holder, err := tx.engine.committedKeyHolder(ctx, id, namespace, label, properties, props)
		if err != nil {
			return "", false, false, err
		}
		if holder != nil {
			return id, true, true, nil
		}
	}
	return "", false, true, ctx.Err()
}
