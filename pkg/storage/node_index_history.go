package storage

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// Past entries of the equality indexes, for open transactions.
//
// An equality index lists the nodes of a key as last committed. An open
// transaction looks a key up, or a range of keys (transactionIndexEntries), as
// of its BEGIN, so it also needs the entries that commits removed since then,
// and must not see the ones they added.
// nodeIndexHistory keeps that difference by key. A commit that changes a node's
// entry while an older transaction is open notes the commit's version for the
// entry, and keeps the entry it removed with the versions it was valid for. A
// lookup reads the current and the past entries of its own key (entriesAt) and
// no node bodies: what others changed under other keys, how many nodes the
// label has and whether the key exists make no difference to it.
//
// Versions are the store's physical commit timestamps, which are also what a
// transaction's snapshot is taken at (badgerReadTs). A commit's entries are
// published after its version, one commit after the other for each node
// (publicationStage), so an entry was valid from the version of the node's
// change before to the version of the change that removed it.
//
// Both are records, and each is needed for certain versions: a past entry for
// those it was valid for, and the version of a change for all before it. It is
// needed while a transaction is open that reads one of them. A record is counted
// to one such transaction. When that one ends, the record is unsure: others may
// need it, or none. So whatever is obsolete is among the unsure records. As soon
// as they are half of all, a sweep goes through the records, drops the obsolete
// ones and counts each of the others to a transaction again.
//
// So whenever transactions have ended, in whatever order, fewer records are
// obsolete than needed, and everything goes with the last transaction. A sweep
// goes through at most four times as many indexes and records as were unsure,
// and not through the open transactions. The transaction a record is counted to
// is picked at random among those that need it and know their snapshot, if there
// are any. An index that is dropped takes its records along.
type nodeIndexHistory struct {
	mu sync.RWMutex
	// holds are the snapshots of the open transactions, and beginning those of
	// transactions that begin: the versions published before they take their
	// snapshots. Such a transaction may read that version or any later one.
	holds, beginning nodeIndexCuts
	// latest is the version of the latest commit that wrote nodes in each
	// database.
	latest map[string]uint64
	// indexes are the pasts of the indexes that have changed. records is the
	// number of records in all of them. No more than unsure of them are counted
	// to a transaction that has ended since the last sweep.
	indexes         map[*CompositeIndex]*nodeIndexPast
	records, unsure int
	// sweeps is the number of sweeps so far, and visited that of the indexes
	// and records they went through.
	sweeps, visited int
}

// nodeIndexPast is the past of one index: the version of each entry's latest
// change, and the entries removed from each key, a canonical property value of
// an arity-1 index or a composite index's prefix hash. records is the number of
// both. revision counts the changes noted, not what a sweep drops, which no open
// transaction reads.
type nodeIndexPast struct {
	changed  map[nodeIndexEntry]uint64
	removed  map[interface{}][]pastNodeIndexEntry
	records  int
	revision uint64
}

// nodeIndexEntry names one entry of a node in an index: an arity-1 index has
// one, at level 0, and a composite index one for each prefix of its properties,
// the shortest at level 0.
type nodeIndexEntry struct {
	level int
	node  NodeID
}

// pastNodeIndexEntry is an entry that snapshots from from up to, but not
// including, until see. from is 0 when every open snapshot was newer than it.
type pastNodeIndexEntry struct {
	nodeIndexEntry
	from, until uint64
}

// nodeIndexCuts are versions that transactions read, ascending.
type nodeIndexCuts []nodeIndexCut

// nodeIndexCut is one of them, with the number of transactions that read it and
// of the records counted to them after so many sweeps (countedTo). A sweep
// counts all records again, so the number is void after the next one.
type nodeIndexCut struct {
	cut                           uint64
	transactions, records, sweeps int
}

// countedTo is the number of records counted to the transactions at cut since
// the last of so many sweeps.
func (cut *nodeIndexCut) countedTo(sweeps int) *int {
	if cut.sweeps != sweeps {
		cut.records, cut.sweeps = 0, sweeps
	}
	return &cut.records
}

// from is the position of the first version that is not before cut.
func (cuts nodeIndexCuts) from(cut uint64) int {
	return sort.Search(len(cuts), func(i int) bool { return cuts[i].cut >= cut })
}

func (cuts *nodeIndexCuts) add(cut uint64) {
	at := cuts.from(cut)
	if at == len(*cuts) || (*cuts)[at].cut != cut {
		*cuts = slices.Insert(*cuts, at, nodeIndexCut{cut: cut})
	}
	(*cuts)[at].transactions++
}

// remove ends one transaction at cut. It returns the number of records that were
// counted to cut after so many sweeps if none is left there.
func (cuts *nodeIndexCuts) remove(cut uint64, sweeps int) (records int) {
	at := cuts.from(cut)
	if at == len(*cuts) || (*cuts)[at].cut != cut {
		return 0
	}
	if (*cuts)[at].transactions--; (*cuts)[at].transactions == 0 {
		records = *(*cuts)[at].countedTo(sweeps)
		*cuts = slices.Delete(*cuts, at, at+1)
	}
	return records
}

// nodeIndexHold keeps the entries a transaction's snapshot sees, and from
// holdNodeIndexEntries to moveTo those of every snapshot it may still get. A
// nil hold keeps nothing.
type nodeIndexHold struct {
	history   *nodeIndexHistory
	cut       uint64
	beginning bool
}

// holdNodeIndexEntries keeps the index entries of a snapshot about to be taken
// from db. Published versions only grow, so the snapshot is not older than the
// version published now. The caller tells the hold the snapshot's version when
// it has one (moveTo).
func (b *BadgerEngine) holdNodeIndexEntries(db *managedBadgerDB) *nodeIndexHold {
	if b.writeBehind != nil {
		return nil // its transactions' index reads follow the current state
	}
	h := &b.nodeIndexHistory
	h.mu.Lock()
	defer h.mu.Unlock()
	hold := &nodeIndexHold{history: h, cut: db.oracle.published.Load(), beginning: true}
	h.beginning.add(hold.cut)
	return hold
}

// active reports whether the hold still keeps entries.
func (hold *nodeIndexHold) active() bool { return hold != nil && hold.history != nil }

// moveTo tells the hold the version of its snapshot, the only one it keeps
// entries for from now on.
func (hold *nodeIndexHold) moveTo(cut uint64) {
	if !hold.active() {
		return
	}
	h := hold.history
	h.mu.Lock()
	defer h.mu.Unlock()
	h.holds.add(cut)
	hold.endLocked()
	hold.cut, hold.beginning = cut, false
	h.giveBackLocked()
}

// release ends the hold. The entries only it needed are given back.
func (hold *nodeIndexHold) release() {
	if !hold.active() {
		return
	}
	h := hold.history
	h.mu.Lock()
	defer h.mu.Unlock()
	hold.endLocked()
	hold.history = nil
	h.giveBackLocked()
}

func (hold *nodeIndexHold) endLocked() {
	h := hold.history
	if hold.beginning {
		h.unsure += h.beginning.remove(hold.cut, h.sweeps)
	} else {
		h.unsure += h.holds.remove(hold.cut, h.sweeps)
	}
}

// ReadIndexesAsCommitted tells the store that this transaction reads the
// indexes as last committed and looks nothing up as of its snapshot, as an
// ordinary autocommit statement does. Commits then keep no index entries for
// it, and ReconcileNodeIndexCandidates declines.
func (tx *BadgerTransaction) ReadIndexesAsCommitted() {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	tx.indexHold.release()
}

// neededLocked reports whether an open transaction reads, or may get to read, a
// version at or after from and before until. If so it counts a record that is
// needed for these versions to one of those transactions.
func (h *nodeIndexHistory) neededLocked(from, until uint64) bool {
	if from >= until {
		return false
	}
	readers := h.holds[h.holds.from(from):h.holds.from(until)]
	if len(readers) == 0 {
		readers = h.beginning[:h.beginning.from(until)]
	}
	if len(readers) == 0 {
		return false
	}
	*readers[rand.IntN(len(readers))].countedTo(h.sweeps)++
	return true
}

// olderLocked reports whether an open transaction is older than version. The
// changes of a commit are kept only for those.
func (h *nodeIndexHistory) olderLocked(version uint64) bool {
	return h.holds.from(version) > 0 || h.beginning.from(version) > 0
}

// clear drops everything, holds included.
func (h *nodeIndexHistory) clear() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.holds, h.beginning = nil, nil
	h.giveBackLocked()
}

// giveBackLocked gives back everything if no transaction is open, and sweeps if
// it is unsure for half of the records whether they are needed.
func (h *nodeIndexHistory) giveBackLocked() {
	if len(h.holds) == 0 && len(h.beginning) == 0 {
		h.latest, h.indexes, h.records, h.unsure = nil, nil, 0, 0
	} else if h.unsure > 0 && 2*h.unsure >= h.records {
		h.sweepLocked()
	}
}

// sweepLocked drops the records that no open transaction needs and counts each
// of the others to one that does. A map or slice that loses records is copied
// to its new size, and nothing is allocated for the others.
func (h *nodeIndexHistory) sweepLocked() {
	h.sweeps++
	h.records, h.unsure = 0, 0
	for index, past := range h.indexes {
		h.visited += 1 + past.records
		had := len(past.changed)
		for entry, version := range past.changed {
			if !h.neededLocked(0, version) {
				delete(past.changed, entry)
			}
		}
		past.changed = shrunk(past.changed, had)
		past.records = len(past.changed)
		had = len(past.removed)
		for key, entries := range past.removed {
			kept := slices.DeleteFunc(entries, func(entry pastNodeIndexEntry) bool { return !h.neededLocked(entry.from, entry.until) })
			if len(kept) == 0 {
				delete(past.removed, key)
			} else if len(kept) < len(entries) {
				past.removed[key] = append(make([]pastNodeIndexEntry, 0, len(kept)), kept...)
			}
			past.records += len(kept)
		}
		past.removed = shrunk(past.removed, had)
		if past.records == 0 {
			delete(h.indexes, index)
		}
		h.records += past.records
	}
}

// shrunk returns m, which had so many elements before, in a map of its size:
// one that elements are deleted from stays as large as it was.
func shrunk[K comparable, V any](m map[K]V, had int) map[K]V {
	if len(m) == had {
		return m
	}
	copied := make(map[K]V, len(m))
	for key, value := range m {
		copied[key] = value
	}
	return copied
}

// leaveSchema gives back the past of an index that was dropped. No lookup uses
// the index any more, and a commit that still changes it keeps nothing.
func (idx *CompositeIndex) leaveSchema() {
	if idx == nil || idx.dropped.Swap(true) {
		return
	}
	if len(idx.Properties) > 1 {
		idx.mu.Lock()
		idx.releaseCompositeOrderLocked()
		idx.mu.Unlock()
	}
	h := idx.history.Load()
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if past := h.indexes[idx]; past != nil {
		delete(h.indexes, idx)
		h.records -= past.records
		h.giveBackLocked()
	}
}

// indexesLeaveSchema does so for the indexes of before that now does not hold.
func indexesLeaveSchema(before, now map[string]*CompositeIndex) {
	for name, idx := range before {
		if now[name] != idx {
			idx.leaveSchema()
		}
	}
}

// retireIndexes does so for every index of a database that is dropped or
// loaded again.
func (sm *SchemaManager) retireIndexes() {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	indexesLeaveSchema(sm.compositeIndexes, nil)
}

// nodeIndexChanges records the index changes of one commit. The zero value
// records nothing.
type nodeIndexChanges struct {
	history *nodeIndexHistory
	version uint64
}

// changesOf returns the recorder for the commit that publishes states, the zero
// value when no open transaction is older than it. A transaction that begins
// from now on reads the commit, because its version is published already. The
// caller asks before it changes an index.
func (h *nodeIndexHistory) changesOf(states commitStates) nodeIndexChanges {
	version := states.version
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.olderLocked(version) {
		return nodeIndexChanges{}
	}
	for id := range states.nodes {
		if namespace := namespaceForNodeID(id); h.latest[namespace] < version {
			if h.latest == nil {
				h.latest = make(map[string]uint64)
			}
			h.latest[strings.Clone(namespace)] = version
		}
	}
	return nodeIndexChanges{history: h, version: version}
}

// indexesChangedSinceCutLocked reports whether a commit after the
// transaction's snapshot has begun to change the indexes of its database. The
// caller holds tx.mu.
func (tx *BadgerTransaction) indexesChangedSinceCutLocked() bool {
	h := tx.indexHold.history
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.latest[tx.namespace] > tx.badgerReadTs
}

// note records that node moved from the entries of old to those of written in
// index. added reports whether that put the node under a key it was not listed
// under: a commit that rewrites a node without its image before (old has no
// keys) changes no entry. The caller still holds index.mu for the change, so a
// lookup that sees it also finds it here. Nothing is kept if the transactions
// the commit asked for have ended meanwhile.
func (c nodeIndexChanges) note(index *CompositeIndex, node NodeID, old, written *preparedCompositeNodeKeys, added bool) {
	if !added && !old.hasValue && old.prefixCount == 0 {
		return
	}
	h := c.history
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.olderLocked(c.version) {
		return
	}
	// In this order, and leaveSchema in the other: one of them sees the other.
	index.history.Store(h)
	if index.dropped.Load() {
		return
	}
	past := h.indexes[index]
	for level := range max(1, old.prefixCount, written.prefixCount) {
		before, removed := old.levelKey(level)
		after, listed := written.levelKey(level)
		if removed == listed && before == after {
			continue
		}
		if past == nil {
			past = &nodeIndexPast{changed: make(map[nodeIndexEntry]uint64)}
			if h.indexes == nil {
				h.indexes = make(map[*CompositeIndex]*nodeIndexPast)
			}
			h.indexes[index] = past
		}
		entry := nodeIndexEntry{level: level, node: node}
		from, changed := past.changed[entry]
		if removed && h.neededLocked(from, c.version) {
			if past.removed == nil {
				past.removed = make(map[interface{}][]pastNodeIndexEntry)
			}
			past.removed[before] = append(past.removed[before], pastNodeIndexEntry{nodeIndexEntry: entry, from: from, until: c.version})
			past.records++
			h.records++
		}
		// A later change is needed by whom the earlier one was counted to.
		if !changed && h.neededLocked(0, c.version) {
			past.records++
			h.records++
		}
		past.changed[entry] = c.version
		past.revision++
	}
}

// levelKey is the key a node is listed under at level, if it is listed there.
func (keys *preparedCompositeNodeKeys) levelKey(level int) (interface{}, bool) {
	if keys.hasValue {
		return keys.value.key, level == 0
	}
	if level >= keys.prefixCount {
		return nil, false
	}
	return preparedPrefixHash(keys, level), true
}

// listedLocked is the number of nodes under the most specific of keys. The
// caller holds idx.mu.
func (idx *CompositeIndex) listedLocked(keys *preparedCompositeNodeKeys) int {
	if keys.hasValue {
		return len(idx.values[keys.value.key])
	}
	if keys.prefixCount == 0 {
		return 0
	}
	return len(idx.prefixIndex[preparedPrefixHash(keys, keys.prefixCount-1)])
}

// nodeIndexReadCut names a physical read cut. owner is only the original
// transaction's existing latest-owned correction; a committed comparison has none.
type nodeIndexReadCut struct {
	version uint64
	owner   *BadgerTransaction
}

func (cut nodeIndexReadCut) latest(id NodeID) bool {
	return cut.owner != nil && cut.owner.readsNodeLastCommittedLocked(id)
}

// entriesAt returns the nodes index lists under key at level for tx, whose
// hold is on this history: as of its snapshot, and as last committed for the
// nodes it reads so (readsNodeLastCommittedLocked). The entries of the
// unpublished nodes, which the index does not describe yet, come from their
// own keys. ahead are nodes read as last committed that the index does not
// describe either; they are left out. The caller holds tx.mu.
func (h *nodeIndexHistory) entriesAt(ctx context.Context, tx *BadgerTransaction, index *CompositeIndex, level int, key interface{}, unpublished *unpublishedNodeKeys, ahead map[NodeID]struct{}) ([]NodeID, error) {
	return h.entriesAtCut(ctx, nodeIndexReadCut{version: tx.badgerReadTs, owner: tx}, index, level, key, unpublished, ahead, nil)
}

func (h *nodeIndexHistory) entriesAtCut(ctx context.Context, cut nodeIndexReadCut, index *CompositeIndex, level int, key interface{}, unpublished *unpublishedNodeKeys, ahead map[NodeID]struct{}, reserve func(int64) error) ([]NodeID, error) {
	// The current entries first: a change after they are read is in the
	// history by the time that is read.
	listed, err := index.currentEntriesReserved(ctx, key, reserve)
	if err != nil {
		return nil, err
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	past := h.indexes[index]
	if past == nil {
		if unpublished == nil && len(ahead) == 0 {
			return listed, nil
		}
		past = &nodeIndexPast{}
	}
	entries := listed[:0]
	if reserve != nil {
		// Allocate the complete possible result once, before appending history
		// and unpublished entries. The input copy remains charged until return.
		capacity := len(listed) + len(past.removed[key]) + len(unpublished.under(level, key))
		if err := reserve(int64(capacity) * 16); err != nil {
			return nil, err
		}
		entries = make([]NodeID, 0, capacity)
	}
	for _, id := range listed {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if cut.latest(id) {
			if _, left := ahead[id]; !left {
				entries = append(entries, id)
			}
		} else if !unpublished.has(id) && past.changed[nodeIndexEntry{level: level, node: id}] <= cut.version {
			entries = append(entries, id)
		}
	}
	for _, entry := range past.removed[key] {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if entry.level == level && entry.from <= cut.version && cut.version < entry.until && !unpublished.has(entry.node) && !cut.latest(entry.node) {
			entries = append(entries, entry.node)
		}
	}
	for _, id := range unpublished.under(level, key) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !cut.latest(id) {
			entries = append(entries, id)
		}
	}
	if len(entries) == 0 {
		return nil, nil
	}
	return entries, nil
}

// currentEntries copies the nodes the index lists under a canonical arity-1
// value or a composite prefix hash; nil when there are none.
func (idx *CompositeIndex) currentEntries(ctx context.Context, key interface{}) ([]NodeID, error) {
	return idx.currentEntriesReserved(ctx, key, nil)
}

func (idx *CompositeIndex) currentEntriesReserved(ctx context.Context, key interface{}, reserve func(int64) error) ([]NodeID, error) {
	if err := idx.mu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer idx.mu.RUnlock()
	var listed []NodeID
	if len(idx.Properties) == 1 {
		listed = idx.values[key]
	} else {
		listed = idx.prefixIndex[key.(string)]
	}
	if len(listed) == 0 {
		return nil, nil
	}
	if reserve != nil {
		if err := reserve(int64(len(listed)) * 16); err != nil {
			return nil, err
		}
	}
	return appendIndexNodeIDs(ctx, nil, listed)
}

// nodeIndexFills numbers the fills that made an equality index complete, over
// all databases. A transaction reads the number before its snapshot: an index
// filled later holds entries of a later time and has no history of the
// transaction's, so the transaction does not use it.
var nodeIndexFills atomic.Uint64

// markFilled lets seeks use the index, now that it lists every stored node.
func (idx *CompositeIndex) markFilled() {
	idx.filledAt.Store(nodeIndexFills.Add(1))
	idx.uniqueValuesComplete.Store(true)
	idx.unfilled.Store(false)
}

// putInByHandLocked is called by whoever puts entries into an index other than as a commit does. Their
// values were read before, beside the writes, and can be older than what a commit has filed. In the
// live schema of a store, the only one that is read, such an index no longer tells values
// (storedValues). A schema that is being prepared, for a statement or a definition, is completed
// before it goes live. The caller holds idx.mu.
func (sm *SchemaManager) putInByHandLocked(idx *CompositeIndex) {
	idx.besideCommits = idx.besideCommits || sm.nativeSchemaOwner != nil
}

// equalityIndexFilledBefore returns an index whose first properties are these,
// in this order, and which was filled no later than fills; nil if there is none.
func (sm *SchemaManager) equalityIndexFilledBefore(ctx context.Context, label string, properties []string, fills uint64) (*CompositeIndex, error) {
	if err := sm.mu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer sm.mu.RUnlock()
	for _, idx := range sm.compositeIndexes {
		if idx == nil || idx.Label != label || len(idx.Properties) < len(properties) || !slices.Equal(idx.Properties[:len(properties)], properties) {
			continue
		}
		if filled := idx.filledAt.Load(); filled != 0 && filled <= fills && !idx.unfilled.Load() {
			return idx, nil
		}
	}
	return nil, nil
}

// nodeIndexEntriesLocked returns the nodes whose first properties equal values
// for this transaction, from an equality index and its history. found is false if
// no index of these properties was complete before the snapshot. The caller
// holds tx.mu.
func (tx *BadgerTransaction) nodeIndexEntriesLocked(ctx context.Context, label string, properties []string, values []interface{}) (ids []NodeID, found bool, err error) {
	if len(values) == 0 || len(values) > len(properties) {
		return nil, false, nil
	}
	properties = properties[:len(values)]
	index, err := tx.engine.GetSchemaForNamespace(tx.namespace).equalityIndexFilledBefore(ctx, label, properties, tx.indexFills)
	if err != nil || index == nil {
		return nil, false, err
	}
	canonical, keyed, err := compositeLookupKeyValues(ctx, values)
	if err != nil || !keyed || slices.ContainsFunc(canonical, func(key interface{}) bool { return !reflexiveIndexKey(key) }) {
		return nil, err == nil, err // no entry can equal such a value
	}
	key := canonical[0]
	if len(index.Properties) > 1 {
		composite, err := NewCompositeKey(ctx, canonical...)
		if err != nil {
			return nil, false, err
		}
		key = composite.Hash
	}
	// Both before the index is read: a commit that finishes meanwhile is in it.
	ahead := tx.nodesAheadOfIndexesLocked()
	unpublished, err := tx.unpublishedNodeKeysLocked(ctx, index)
	if err != nil {
		return nil, false, err
	}
	ids, err = tx.indexHold.history.entriesAt(ctx, tx, index, len(values)-1, key, unpublished, ahead)
	if err != nil {
		return nil, false, err
	}
	if index.dropped.Load() {
		return nil, false, nil // and its past is gone, perhaps before it was read
	}
	for id := range ahead {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		node, err := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		matched, err := compositeNodeMatches(ctx, node, label, properties, values)
		if err != nil {
			return nil, false, err
		}
		if matched {
			ids = append(ids, id)
		}
	}
	return ids, true, nil
}
