package storage

import (
	"context"
	"hash/maphash"
	"math"
	"math/bits"
	"slices"
)

// Equality-index entry maintenance: the one owner of how a node is moved
// between the entries of a CompositeIndex.
//
// Every node write moves the node from its old entries to its new ones with
// ReplaceNode, under one hold of idx.mu. A reader therefore sees either the
// old entries or the new ones, never neither: removing and re-inserting in two
// lock sections let a concurrent seek miss a node whose key never changed.
// An entry whose key is unchanged is never removed.
//
// IndexNode and RemoveNode remain the one-sided entry points for maintenance
// that has only one side (filing a value an index build or backfill carries
// directly, and removing an entry with no replacement image); a write that has
// both images uses ReplaceNode so the shared keys stay in place.

// ReplaceNode moves a node from the entries of oldProperties to those of
// newProperties atomically for readers. Nil properties file nothing: pass nil
// old properties for a node the index did not cover, and nil new properties
// for one it no longer covers. Entries both sides share stay in place; the new
// entries are always (re)filed, so a node missing from the index is repaired.
//
// ctx is the lifetime of the write that moved the node: idx.mu admission and
// every canonical key of both sides are prepared before the first posting
// changes, so a cancelled or failed preparation moves nothing and leaves the
// values, full and prefix populations, dirty flag and fill state untouched.
func (idx *CompositeIndex) ReplaceNode(ctx context.Context, nodeID NodeID, oldProperties, newProperties map[string]interface{}) error {
	return idx.replaceNode(ctx, nodeID, oldProperties, newProperties, nodeIndexChanges{})
}

// replaceNode is ReplaceNode for a published commit. changes keeps what the
// commit alters for the open transactions that are older than it.
func (idx *CompositeIndex) replaceNode(ctx context.Context, nodeID NodeID, oldProperties, newProperties map[string]interface{}, changes nodeIndexChanges) error {
	if err := idx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer idx.mu.Unlock()
	var oldKeys, newKeys preparedCompositeNodeKeys
	if err := idx.prepareNodeKeys(ctx, oldProperties, &oldKeys); err != nil {
		return err
	}
	if err := idx.prepareNodeKeys(ctx, newProperties, &newKeys); err != nil {
		return err
	}

	if len(idx.Properties) > 1 {
		idx.compositeOrderMutationLocked(nodeID, &oldKeys, &newKeys, oldProperties, newProperties)
	}
	if changes.history == nil {
		idx.moveNodeKeysLocked(nodeID, &oldKeys, &newKeys)
		return nil
	}
	listed := idx.listedLocked(&newKeys)
	idx.moveNodeKeysLocked(nodeID, &oldKeys, &newKeys)
	changes.note(idx, nodeID, &oldKeys, &newKeys, idx.listedLocked(&newKeys) > listed)
	return nil
}

// moveNodeKeysLocked is ReplaceNode's change of the postings, after both sides'
// keys are prepared. The caller holds idx.mu.
func (idx *CompositeIndex) moveNodeKeysLocked(nodeID NodeID, oldKeys, newKeys *preparedCompositeNodeKeys) {
	if len(idx.Properties) == 1 {
		if oldKeys.hasValue && (!newKeys.hasValue || oldKeys.value.key != newKeys.value.key) {
			idx.unfileValueLocked(nodeID, oldKeys.value.key)
		}
		if newKeys.hasValue {
			idx.fileValueLocked(nodeID, newKeys.value)
		}
		return
	}

	// Prefixes the two sides share are the same entries on both sides, and so
	// is the full key of two complete key sets whose every value matches.
	shared := 0
	for shared < oldKeys.prefixCount && shared < newKeys.prefixCount &&
		preparedPrefixHash(oldKeys, shared) == preparedPrefixHash(newKeys, shared) {
		shared++
	}
	idx.removeNodeKeysLocked(nodeID, oldKeys, shared)
	idx.applyNodeKeysLocked(nodeID, newKeys)
}

// preparedPrefixHash is the i-th prepared leading-prefix key hash: the fixed
// slots first, then the overflow of an index with more properties than them.
func preparedPrefixHash(keys *preparedCompositeNodeKeys, i int) string {
	if i < len(keys.prefixHashes) {
		return keys.prefixHashes[i]
	}
	return keys.prefixOverflow[i-len(keys.prefixHashes)]
}

// Keep small (especially unique) postings slice-only. The original slice
// remains authoritative for lookup order, including after a schema clone.
const sharedPostingThreshold = 64

// fileValueLocked files nodeID under an arity-1 key. The caller holds idx.mu.
func (idx *CompositeIndex) fileValueLocked(nodeID NodeID, value filingKey) {
	if idx.values == nil {
		idx.values = make(map[interface{}][]NodeID)
	}
	before, filed := filePosting(idx.values, &idx.sharedValues, value.key, nodeID)
	idx.fractions = idx.fractions || value.fraction
	if filed {
		idx.orderedRevision++
	}
	if before == 0 {
		idx.noteKeyChangeLocked(value.key, true)
	}
}

// postingPositions indexes the ordered posting without retaining NodeIDs.
// Slots hold one-based append ordinals. The deletion bitmap maps an ordinal
// to its current position without rewriting the table on every removal.
type postingPositions struct {
	slots        []uint32
	lastOrdinal  uint32
	deletedWords []uint64
	deletedTree  []uint32
}

var postingHashSeed = maphash.MakeSeed()

func (p *postingPositions) home(id NodeID) int {
	return int(maphash.String(postingHashSeed, string(id)) & uint64(len(p.slots)-1))
}

func (p *postingPositions) indexAfterDeletion(index int) int {
	word := index / 64
	bit := index % 64
	deleted := uint32(bits.OnesCount64(p.deletedWords[word] & ((uint64(1) << bit) - 1)))
	// The Fenwick tree holds prefix counts of fully preceding bitmap words.
	for prefix := word; prefix > 0; prefix &= prefix - 1 {
		deleted += p.deletedTree[prefix]
	}
	return index - int(deleted)
}

func (p *postingPositions) find(ids []NodeID, id NodeID) (slot, index int) {
	mask := len(p.slots) - 1
	for slot = p.home(id); ; slot = (slot + 1) & mask {
		ordinal := p.slots[slot]
		if ordinal == 0 {
			return slot, -1
		}
		index = int(ordinal) - 1
		if p.deletedWords != nil {
			index = p.indexAfterDeletion(index)
		}
		if ids[index] == id {
			return slot, index
		}
	}
}

func buildPostingPositions(ids []NodeID, needed int) *postingPositions {
	size := sharedPostingThreshold
	for needed > size-size/4 {
		size *= 2
	}
	p := &postingPositions{slots: make([]uint32, size)}
	p.rebuild(ids)
	return p
}

// rebuild resets append ordinals and reclaims deleted ones. The caller keeps
// the same ordered IDs. Enough ordinal space accumulates between rebuilds to
// avoid any per-removal rebuilding, even with a steady membership count.
func (p *postingPositions) rebuild(ids []NodeID) {
	clear(p.slots)
	clear(p.deletedWords)
	clear(p.deletedTree)
	for i, id := range ids {
		mask := len(p.slots) - 1
		slot := p.home(id)
		for p.slots[slot] != 0 {
			slot = (slot + 1) & mask
		}
		p.slots[slot] = uint32(i + 1)
	}
	p.lastOrdinal = uint32(len(ids))
}

func (p *postingPositions) remove(ids []NodeID, slot int) {
	ordinal := p.slots[slot]
	mask := len(p.slots) - 1
	// Shift entries that would otherwise become unreachable across the hole.
	hole := slot
	for next := (hole + 1) & mask; p.slots[next] != 0; next = (next + 1) & mask {
		index := int(p.slots[next]) - 1
		if p.deletedWords != nil {
			index = p.indexAfterDeletion(index)
		}
		home := p.home(ids[index])
		if (next-home)&mask >= (next-hole)&mask {
			p.slots[hole] = p.slots[next]
			hole = next
		}
	}
	p.slots[hole] = 0
	if ordinal == p.lastOrdinal {
		p.lastOrdinal--
		return
	}
	if p.deletedWords == nil {
		p.deletedWords = make([]uint64, len(p.slots)/64)
		p.deletedTree = make([]uint32, len(p.deletedWords)+1)
	}
	index := int(ordinal) - 1
	word := index / 64
	p.deletedWords[word] |= uint64(1) << (index % 64)
	for entry := word + 1; entry < len(p.deletedTree); entry += entry & -entry {
		p.deletedTree[entry]++
	}
}

// filePosting appends a new member while preserving the lookup order.
func filePosting[Key comparable](postings map[Key][]NodeID, shared *map[Key]*postingPositions, key Key, nodeID NodeID) (before int, filed bool) {
	ids := postings[key]
	members := (*shared)[key]
	// A posting that cannot use 32-bit offsets still has its ordered IDs.
	if uint64(len(ids)) >= math.MaxUint32 {
		delete(*shared, key)
		members = nil
	}
	if members == nil {
		if len(ids) < sharedPostingThreshold || uint64(len(ids)) >= math.MaxUint32 {
			updated := appendUnique(ids, nodeID)
			postings[key] = updated
			return len(ids), len(updated) != len(ids)
		}
		members = buildPostingPositions(ids, len(ids))
		if *shared == nil {
			*shared = make(map[Key]*postingPositions)
		}
		(*shared)[key] = members
	}
	slot, index := members.find(ids, nodeID)
	if index >= 0 {
		return len(ids), false
	}
	switch {
	case len(ids) == len(members.slots)-len(members.slots)/4:
		members = buildPostingPositions(ids, len(ids)+1)
		(*shared)[key] = members
		slot, _ = members.find(ids, nodeID)
	case uint64(members.lastOrdinal) == min(uint64(len(members.slots)), math.MaxUint32):
		members.rebuild(ids)
		slot, _ = members.find(ids, nodeID)
	}
	postings[key] = append(ids, nodeID)
	members.lastOrdinal++
	members.slots[slot] = members.lastOrdinal
	return len(ids), true
}

// orderPostings puts every posting into the order that order gives it. It is the only way to
// change the order of a posting: the positions in its table are those of the old order, so they
// are set anew. order moves the IDs within the list and keeps each of them. The caller holds
// idx.mu, or nobody else has the index yet.
func (idx *CompositeIndex) orderPostings(order func(ids []NodeID) error) error {
	if err := orderEachPosting(idx.values, idx.sharedValues, order); err != nil {
		return err
	}
	if err := orderEachPosting(idx.fullIndex, idx.sharedFull, order); err != nil {
		return err
	}
	return orderEachPosting(idx.prefixIndex, idx.sharedPrefixes, order)
}

func orderEachPosting[Key comparable](postings map[Key][]NodeID, shared map[Key]*postingPositions, order func(ids []NodeID) error) error {
	for key, ids := range postings {
		if err := order(ids); err != nil {
			return err
		}
		if members := shared[key]; members != nil {
			members.rebuild(ids)
		}
	}
	return nil
}

// unfileValueLocked removes nodeID from an arity-1 key. The caller holds idx.mu.
func (idx *CompositeIndex) unfileValueLocked(nodeID NodeID, valueKey interface{}) {
	unfiled, emptied := unfilePosting(idx.values, idx.sharedValues, valueKey, nodeID)
	if unfiled {
		idx.orderedRevision++
	}
	if emptied {
		idx.noteKeyChangeLocked(valueKey, false)
	}
}

// unfilePosting removes a member without changing the order of the survivors.
func unfilePosting[Key comparable](postings map[Key][]NodeID, shared map[Key]*postingPositions, key Key, nodeID NodeID) (unfiled, emptied bool) {
	ids, exists := postings[key]
	if !exists {
		return false, false
	}
	previous := len(ids)
	if members := shared[key]; members != nil {
		slot, index := members.find(ids, nodeID)
		if index < 0 {
			return false, false
		}
		switch remaining := len(ids) - 1; {
		case remaining < sharedPostingThreshold/2:
			delete(shared, key)
			ids = slices.Delete(ids, index, index+1)
		case remaining <= len(members.slots)/4:
			ids = slices.Delete(ids, index, index+1)
			shared[key] = buildPostingPositions(ids, remaining)
		default:
			members.remove(ids, slot)
			ids = slices.Delete(ids, index, index+1)
		}
	} else {
		ids = removeNodeID(ids, nodeID)
	}
	if len(ids) == 0 {
		delete(postings, key)
	} else {
		postings[key] = ids
	}
	return len(ids) < previous, len(ids) == 0
}
