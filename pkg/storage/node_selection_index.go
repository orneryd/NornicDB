package storage

import (
	"context"
	"iter"
	"slices"

	"github.com/orneryd/hbdb"
)

// The values of a large selection come from the equality indexes on its properties. Such an
// index lists the nodes of each value in memory, so a walk over its lists gives the values of
// the selected nodes, where each would need a lookup, and its record read and decoded.
//
// An index says one thing only: that a node has a value. That a node is not listed says
// nothing, not even that the node exists, so its record is read.

const (
	// indexWalkLeast is the smallest number of records for which indexes are walked.
	indexWalkLeast = 1024
	// indexWalkPortion is how many entries a walk passes before it gives the lock of the index
	// back: a commit that has to change the index waits for one portion.
	indexWalkPortion = 512
	// The costs in entries that are passed: the read of a record, and a list, which an index
	// of unique values has for every node.
	indexEntriesPerRecord = 64
	indexEntriesPerList   = 3
	// indexEntriesToTry is what walks may cost for each record before they have saved one.
	indexEntriesToTry = 6
	// indexedRecordBytes is what a walk keeps for each record besides its values.
	indexedRecordBytes = 64
)

// walkPays is the one rule for how long walks go on: what they have passed is at most what the
// records they saved would have cost, and a tenth of the cost of all records on top. So nothing
// has to be known of an index before, and one that helps nothing costs the read a tenth.
func walkPays(passed, saved, records int) bool {
	return passed <= indexEntriesToTry*records+indexEntriesPerRecord*saved
}

// valuesFromIndex hands the visitor the nodes whose properties are all known from indexes, and
// returns the other records. It answers for a caller that uses no more than these properties
// (NodeSelection.ValuesOnly), and only if each of them has an index; with any other property all
// records are read. Labels and times are not in an index, so nothing that is judged by them
// comes from there: no visibility policy, no decay.
func (r *nodeSelectionRead) valuesFromIndex(ctx context.Context, txn *badger.Txn, records []selectedNodeRecord) ([]selectedNodeRecord, error) {
	if !r.selection.ValuesOnly || r.presence || r.visibility != visibleRead || r.bindProjectionSource ||
		len(records) < indexWalkLeast || r.engine.decayEnabled || r.engine.visibilityFiltered() {
		return records, nil
	}
	properties := slices.Compact(slices.Sorted(slices.Values(r.properties)))
	indexes, err := r.engine.indexesOfProperties(ctx, r.ids[records[0].position], properties)
	if err != nil || len(indexes) == 0 {
		return records, err
	}
	// A deletion by prefix takes the nodes away before their entries, or without them.
	deletions := r.engine.prefixDrops.seq.Load()
	if deletions&1 != 0 || r.engine.prefixDrops.partial.Load() {
		return records, nil
	}
	giveBack, err := chargeReadMemory(ctx, int64(len(records))*int64(indexedRecordBytes+16*len(properties)))
	if err != nil {
		return nil, err
	}
	defer giveBack()

	// Before the walk: a commit of the view that is brought into the indexes meanwhile.
	unpublished := r.db.oracle.stage.unfinishedThrough(txn.ReadTs())
	found, err := walkIndexes(ctx, indexes, len(properties), r.ids, records)
	if err != nil {
		return nil, err
	}
	// After the walk: a commit notes its nodes before it can change an index.
	changed, known := r.engine.nodesChangedAfter(txn.ReadTs(), namespaceForNodeID(r.ids[records[0].position]))
	if !known || r.engine.prefixDrops.seq.Load() != deletions {
		return records, nil
	}
	for _, id := range changed {
		found.forget(id)
	}
	for _, keys := range unpublished {
		for _, key := range keys {
			if id, node := publicationDependencyKey(key).(NodeID); node {
				found.forget(id)
			}
		}
	}

	others := records[:0]
	for index, record := range records {
		if err := r.cancel.check(ctx); err != nil {
			return nil, err
		}
		if found.missing[index] > 0 {
			others = append(others, record)
			continue
		}
		node := &Node{ID: r.ids[record.position], Properties: make(map[string]any, len(properties))}
		for at, name := range properties {
			node.Properties[name] = found.values[index*len(properties)+at]
		}
		if err := r.visit(record.position, node); err != nil {
			return nil, err
		}
	}
	return others, nil
}

// nodesChangedAfter returns the nodes of a database that commits after view have changed. known is
// false when a write whose nodes are not known came after it. What changed after an open view is
// retained.
func (b *BadgerEngine) nodesChangedAfter(view uint64, namespace string) (changed []NodeID, known bool) {
	state := &b.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	if view < max(state.indexPrunedThrough, state.indexUncertainThrough) {
		return nil, false
	}
	changed, _ = state.collectIndexChangesLocked(view, namespace, false, true, false)
	return changed, true
}

// indexOfProperty is an index on the property at a place of the selection's.
type indexOfProperty struct {
	*CompositeIndex
	property int
}

// indexesOfProperties returns the indexes on each of properties alone, of any label, in the database
// of id. It returns none if one of the properties has none.
func (b *BadgerEngine) indexesOfProperties(ctx context.Context, id NodeID, properties []string) ([]indexOfProperty, error) {
	schema := b.schemaForNodeID(id)
	if schema == nil || len(properties) == 0 || slices.ContainsFunc(properties, func(name string) bool { return name == hasEmbeddingProperty }) {
		return nil, ctx.Err()
	}
	if err := schema.mu.RLockContext(ctx); err != nil {
		return nil, err
	}
	defer schema.mu.RUnlock()
	var indexes []indexOfProperty
	for at, name := range properties {
		before := len(indexes)
		for _, idx := range schema.compositeIndexes {
			if idx != nil && len(idx.Properties) == 1 && idx.Properties[0] == name {
				indexes = append(indexes, indexOfProperty{idx, at})
			}
		}
		if len(indexes) == before {
			return nil, nil
		}
	}
	return indexes, nil
}

// indexedValues is what walks found for some records.
type indexedValues struct {
	places  map[NodeID]int // in the records
	values  []any          // the properties of each record, one after the other
	missing []int          // how many of them are not known yet
	saved   int            // records of which none is missing
	passed  int            // what the walks have cost
}

// forget leaves a node to its record.
func (v *indexedValues) forget(id NodeID) {
	if place, wanted := v.places[id]; wanted {
		v.missing[place] = len(v.values) // more than can be found
	}
}

// walkIndexes takes the values of the records' nodes from indexes as long as that pays. All indexes
// are walked side by side, a portion of each in turn: a record is saved only when its last property
// is found, so an index that helps nothing shows before another one was walked for it in vain.
func walkIndexes(ctx context.Context, indexes []indexOfProperty, properties int, ids []NodeID, records []selectedNodeRecord) (*indexedValues, error) {
	found := &indexedValues{places: make(map[NodeID]int, len(records)), values: make([]any, len(records)*properties), missing: make([]int, len(records))}
	for index, record := range records {
		if index%indexWalkPortion == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		found.missing[index] = properties
		// A node that is named again is read from its record there.
		if _, again := found.places[ids[record.position]]; !again {
			found.places[ids[record.position]] = index
		}
	}
	type walk struct {
		next          func() (int, error, bool)
		passed, found int
	}
	walks := make([]*walk, len(indexes))
	for at, idx := range indexes {
		w := &walk{}
		next, stop := iter.Pull2(idx.storedValues(ctx, func(nodes []NodeID, value any) {
			for _, id := range nodes {
				place, wanted := found.places[id]
				if !wanted || found.values[place*properties+idx.property] != nil {
					continue
				}
				found.values[place*properties+idx.property] = value
				w.found++
				if found.missing[place]--; found.missing[place] == 0 {
					found.saved++
				}
			}
		}))
		defer stop()
		w.next, walks[at] = next, w
	}
	for len(walks) > 0 {
		for _, w := range slices.Clone(walks) {
			count, err, more := w.next()
			if err != nil {
				return nil, err
			}
			found.passed += count
			w.passed += count
			if !more || !walkPays(w.passed, w.found, len(records)/len(indexes)) {
				walks = slices.DeleteFunc(walks, func(other *walk) bool { return other == w })
			}
			if !walkPays(found.passed, found.saved, len(records)) {
				return found, nil
			}
		}
	}
	return found, nil
}

// storedValues hands visit the nodes that an index on one property lists, with the value that the
// store holds for them (storedValueLocked). After each portion it gives the lock back and yields how
// much it has passed. A node whose entry changes meanwhile can be visited under its old value, its new
// one, both or none. visit runs under the lock: it must neither keep nodes nor read the store.
// The walk ends when the index is dropped: a rule can have taken its map over, and changes it under
// another lock. It also ends when entries were put into the index by hand (putInByHandLocked). Trusted are
// the store's own fillings, at a start or for a statement: these read the nodes after the write buffer was
// emptied, as AutocommitSchemaBegin and the begin of an explicit Cypher transaction see to.
func (idx *CompositeIndex) storedValues(ctx context.Context, visit func(nodes []NodeID, value any)) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		passed := 0
		lock := func() bool {
			if err := idx.mu.RLockContext(ctx); err != nil {
				yield(0, err)
				return false
			}
			if idx.dropped.Load() || idx.besideCommits {
				idx.mu.RUnlock()
				return false
			}
			return true
		}
		if !lock() {
			return
		}
		if idx.unfilled.Load() {
			idx.mu.RUnlock()
			return
		}
		// Go lets a map change between two steps of a range over it: the lock keeps the change and
		// the step apart.
		for key, nodes := range idx.values {
			passed += indexEntriesPerList
			value, known := idx.storedValueLocked(key)
			for begin := 0; begin == 0 || known && begin < len(nodes); begin += indexWalkPortion {
				if known && begin < len(nodes) {
					end := min(begin+indexWalkPortion, len(nodes))
					visit(nodes[begin:end], value)
					passed += end - begin
				}
				if passed < indexWalkPortion {
					continue
				}
				idx.mu.RUnlock()
				if !yield(passed, nil) || !lock() {
					return
				}
				passed = 0
				nodes = idx.values[key] // the list can have changed
			}
		}
		idx.mu.RUnlock()
		yield(passed, nil)
	}
}
