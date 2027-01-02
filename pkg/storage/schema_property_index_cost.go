package storage

import "context"

// A read of a label by one of its property indexes lists the entries and then
// fetches each node; the read of the label itself passes all of its nodes in one
// go, which is less work for each. Where both give the same nodes,
// propertyIndexPays decides. It counts in nodes that a read of the label passes.
// The figures were measured in a transaction after a write, both ways in turns,
// with 1 to 100 % of labels of 4,000 to 32,000 nodes.
const (
	// indexReadStart is what any read by the index costs, however few it lists.
	// Measured: 85 microseconds, the time that 40 to 65 nodes of a kept label take.
	indexReadStart = 64
	// indexReadNode is what fetching a listed node costs beside a label that is
	// too large to be kept. Measured: as much as the label at 40 % of 9,000 and of
	// 32,000 nodes; still less there with 9,000 nodes of 20 KB.
	indexReadNode = 4
	// indexReadNodeKept is the same beside a label that the transaction keeps
	// once it has read it (maxSnapshotNodeLabelCacheNodes). Measured: as much as
	// the label at 10 % of 4,000 small nodes, and at 5 % of nodes of 20 KB.
	indexReadNodeKept = 20
	// indexReadPast is how many records of the index's past are gone through for
	// the cost of one node. Measured: 9 for a kept label, 12 for another.
	indexReadPast = 8
)

// propertyIndexNodeCost is what fetching one listed node of a label of so many
// nodes costs.
func propertyIndexNodeCost(nodes int64) int64 {
	if nodes <= maxSnapshotNodeLabelCacheNodes {
		return indexReadNodeKept
	}
	return indexReadNode
}

// propertyIndexPays reports whether a read that lists so many entries of an
// index, and goes through so many records of its past for it, costs clearly
// less than reading all nodes of the label.
func propertyIndexPays(entries, past, nodes int64) bool {
	return indexReadStart+entries*propertyIndexNodeCost(nodes)+past/indexReadPast <= nodes
}

// propertyIndexBudget is the largest number of entries that pays, negative when
// none does.
func propertyIndexBudget(past, nodes int64) int64 {
	if !propertyIndexPays(0, past, nodes) {
		return -1
	}
	return (nodes - indexReadStart - past/indexReadPast) / propertyIndexNodeCost(nodes)
}

// labelNodesLocked is the committed number of nodes with label when the
// transaction first asked: about what a read of the label passes at its
// snapshot. The caller holds tx.mu.
func (tx *BadgerTransaction) labelNodesLocked(ctx context.Context, label string) (int64, error) {
	if nodes, known := tx.labelNodes[label]; known {
		return nodes, nil
	}
	nodes, err := tx.engine.NodeCountByLabelInNamespace(ctx, tx.namespace, label)
	if err != nil {
		return 0, err
	}
	if tx.labelNodes == nil {
		tx.labelNodes = make(map[string]int64)
	}
	tx.labelNodes[label] = nodes
	return nodes, nil
}

// transactionIndexPast is what one index's past says of a transaction's
// snapshot, copied once and used until that past changes.
type transactionIndexPast struct {
	past     *nodeIndexPast
	revision uint64
	cut      uint64
	// moved are the nodes whose entry a later commit changed, and removed those
	// that were listed at the snapshot, by key; listed is the number of these.
	moved   map[NodeID]struct{}
	removed map[interface{}][]NodeID
	listed  int
}

// describes reports whether the copy is still what past says. The caller holds
// the history's lock.
func (copied *transactionIndexPast) describes(past *nodeIndexPast, cut uint64) bool {
	return copied != nil && copied.past == past && copied.revision == past.revision && copied.cut == cut
}

// indexPastRecordsLocked is the number of records that a read of index goes
// through for the transaction: those of the copy it has, or all that are kept.
func (tx *BadgerTransaction) indexPastRecordsLocked(index *PropertyIndex) int64 {
	history := tx.indexHold.history
	history.mu.RLock()
	defer history.mu.RUnlock()
	past := history.indexes[index]
	if past == nil {
		return 0
	}
	if copied := tx.indexPasts[index]; copied.describes(past, tx.badgerReadTs) {
		return int64(copied.listed)
	}
	return int64(past.records)
}

// indexPastLocked returns what index's past says of the transaction's snapshot,
// nil when it says nothing. The lock of the past, which every BEGIN and commit
// takes, is held for the copy only. The caller holds tx.mu and index.mu.
func (tx *BadgerTransaction) indexPastLocked(ctx context.Context, index *PropertyIndex) (*transactionIndexPast, error) {
	history := tx.indexHold.history
	history.mu.RLock()
	defer history.mu.RUnlock()
	past := history.indexes[index]
	if past == nil {
		return nil, nil
	}
	if copied := tx.indexPasts[index]; copied.describes(past, tx.badgerReadTs) {
		return copied, nil
	}
	copied := &transactionIndexPast{past: past, revision: past.revision, cut: tx.badgerReadTs, moved: make(map[NodeID]struct{}), removed: make(map[interface{}][]NodeID)}
	var cancellation bulkReadCancellation
	for entry, version := range past.changed {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		if version > tx.badgerReadTs {
			copied.moved[entry.node] = struct{}{}
		}
	}
	for key, entries := range past.removed {
		for _, entry := range entries {
			if err := cancellation.check(ctx); err != nil {
				return nil, err
			}
			if entry.from <= tx.badgerReadTs && tx.badgerReadTs < entry.until {
				copied.removed[key] = append(copied.removed[key], entry.node)
				copied.listed++
			}
		}
	}
	if tx.indexPasts == nil {
		tx.indexPasts = make(map[*PropertyIndex]*transactionIndexPast)
	}
	tx.indexPasts[index] = copied
	return copied, nil
}
