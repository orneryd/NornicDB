package storage

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/orneryd/nornicdb/internal/ctxsort"
)

// The sorted key list of an arity-1 index, and how it follows the writes.
//
// A write that files a new key or removes a key's last node does not touch the
// list. It notes the key in keyChanges, and an ordered read walks the list and
// the noted keys side by side. When many have gathered, the next ordered read
// merges them into a new list; only an index without a list sorts all its keys.
// Both happen without idx.mu: the build copies the keys under a read hold, sorts
// or merges them on its own, and takes the write lock only to exchange the list.
// The keys that changed meanwhile were noted in keyBuild and become the new
// list's keyChanges.
//
// The notes are the difference between the list and the index's keys and no
// more: every orderable key that lists nodes is in exactly one of
// sortedNonNilKeys and keyChanges.added, and keyChanges.removed holds the keys
// of the list that list no nodes any more.

// sortedKeyChangeLimit is how many noted keys an ordered read walks beside the
// list, and sortedKeyPieceCountLimit in how many pieces. With more, it merges
// them into a new list first. Only keys that were taken out again can leave a
// few keys in many pieces.
const (
	sortedKeyChangeLimit     = 1024
	sortedKeyPieceCountLimit = 64
)

// compareIndexKeys is the order of the sorted key list: the order of the values
// the keys stand for and, among different keys whose values sort alike, an order
// of what tells the keys apart. One clock time of two days is such a pair. So
// every key has exactly one place, and a binary search finds the key itself.
func compareIndexKeys(a, b interface{}) int {
	if order := compareSchemaIndexValues(a, b); order != 0 || a == b {
		return order
	}
	if left, ok := a.(temporalIndexKey); ok {
		if right, ok := b.(temporalIndexKey); ok {
			return left.compareIdentity(right)
		}
	}
	return strings.Compare(fmt.Sprintf("%T %#v", a, a), fmt.Sprintf("%T %#v", b, b))
}

// sortedKeyPieceLimit is how many keys one piece of sortedKeyPieces holds.
const sortedKeyPieceLimit = 256

// sortedKeyPieces holds index keys in the order of compareIndexKeys, cut into
// pieces: to add a key or to take one out compares it with a few keys and moves
// at most one piece of keys, however many keys there are.
type sortedKeyPieces struct {
	pieces [][]interface{}
	count  int
}

func (p *sortedKeyPieces) add(key interface{}) {
	p.count++
	at := len(p.pieces) - 1
	if at < 0 {
		p.pieces = append(p.pieces, []interface{}{key})
		return
	}
	// Times and counters arrive in order: try the end first.
	position := len(p.pieces[at])
	if compareIndexKeys(p.last(at), key) > 0 {
		at = sort.Search(at, func(i int) bool { return compareIndexKeys(p.last(i), key) > 0 })
		position, _ = slices.BinarySearchFunc(p.pieces[at], key, compareIndexKeys)
	}
	if piece := p.pieces[at]; len(piece) == sortedKeyPieceLimit {
		cut := len(piece) / 2
		if position == len(piece) {
			cut = position
		}
		rest := slices.Clone(piece[cut:])
		clear(piece[cut:])
		p.pieces[at] = piece[:cut]
		p.pieces = slices.Insert(p.pieces, at+1, rest)
		if position >= cut {
			at, position = at+1, position-cut
		}
	}
	p.pieces[at] = slices.Insert(p.pieces[at], position, key)
}

// take removes key and reports whether it was there.
func (p *sortedKeyPieces) take(key interface{}) bool {
	at := sort.Search(len(p.pieces), func(i int) bool { return compareIndexKeys(p.last(i), key) >= 0 })
	if at == len(p.pieces) {
		return false
	}
	position, found := slices.BinarySearchFunc(p.pieces[at], key, compareIndexKeys)
	if !found {
		return false
	}
	p.count--
	p.pieces[at] = slices.Delete(p.pieces[at], position, position+1)
	if len(p.pieces[at]) == 0 {
		p.pieces = slices.Delete(p.pieces, at, at+1)
	}
	return true
}

func (p *sortedKeyPieces) last(piece int) interface{} {
	return p.pieces[piece][len(p.pieces[piece])-1]
}

// keys returns the keys as one new slice.
func (p *sortedKeyPieces) keys() []interface{} {
	return slices.Concat(p.pieces...)
}

// sortedKeyChanges are the keys that differ from a sorted list. A key that came
// and went, or went and came back, leaves no note.
type sortedKeyChanges struct {
	added   sortedKeyPieces          // keys the list does not hold
	removed map[interface{}]struct{} // keys of the list that list no nodes
}

// note records that key got its first node (filed) or lost its last one.
func (c *sortedKeyChanges) note(key interface{}, filed bool) {
	if unorderedIndexMembership(key) {
		return
	}
	if filed {
		if _, listed := c.removed[key]; listed {
			delete(c.removed, key)
		} else {
			c.added.add(key)
		}
		return
	}
	if !c.added.take(key) {
		if c.removed == nil {
			c.removed = make(map[interface{}]struct{})
		}
		c.removed[key] = struct{}{}
	}
}

// sortedKeyBuild is a running build of the list: the keys that changed since it
// copied the keys, noted by the writers until it has exchanged the list.
type sortedKeyBuild struct {
	changes  sortedKeyChanges
	canceled atomic.Bool // the next writer ends the notes
}

// hasSortedKeysLocked reports whether sortedNonNilKeys and keyChanges describe
// the index's keys. The caller holds idx.mu.
func (idx *PropertyIndex) hasSortedKeysLocked() bool {
	return !idx.keysDirty && idx.sortedNonNilKeys != nil
}

// sortedKeysCurrentLocked reports whether an ordered read can walk the list and
// the noted keys as they are. The caller holds idx.mu.
func (idx *PropertyIndex) sortedKeysCurrentLocked() bool {
	changes := &idx.keyChanges
	return idx.hasSortedKeysLocked() && changes.added.count+len(changes.removed) <= sortedKeyChangeLimit &&
		len(changes.added.pieces) <= sortedKeyPieceCountLimit
}

// noteKeyChangeLocked records that key got its first node (filed) or lost its
// last one. The caller holds idx.mu for writing.
func (idx *PropertyIndex) noteKeyChangeLocked(key interface{}, filed bool) {
	if build := idx.keyBuild; build != nil {
		if build.canceled.Load() {
			idx.keyBuild = nil
		} else {
			build.changes.note(key, filed)
		}
	}
	if idx.hasSortedKeysLocked() {
		idx.keyChanges.note(key, filed)
	} else {
		idx.keysDirty = true
	}
}

// refreshSortedKeys builds the sorted key list anew, once. The caller holds
// neither idx.mu nor the pending-write lease: a write waits for both, and must
// not wait for the sort. Reads that need the same build wait for the first of
// them.
func (idx *PropertyIndex) refreshSortedKeys(ctx context.Context) error {
	if err := idx.keyBuildGate.LockContext(ctx); err != nil {
		return err
	}
	defer idx.keyBuildGate.Unlock()
	if err := idx.mu.LockContext(ctx); err != nil {
		return err
	}
	if idx.sortedKeysCurrentLocked() {
		idx.mu.Unlock()
		return nil
	}
	build := &sortedKeyBuild{}
	idx.keyBuild = build
	// No key changes between this and the copy: the write hold becomes the
	// read hold the copy runs under.
	idx.mu.downgrade()
	keys, err := idx.copySortedKeysAndUnlock(ctx)
	if err == nil {
		err = idx.mu.LockContext(ctx)
	}
	if err != nil {
		build.canceled.Store(true)
		return err
	}
	defer idx.mu.Unlock()
	// Not if the index was emptied meanwhile: these are its old keys.
	if idx.keyBuild == build {
		idx.keyBuild = nil
		idx.sortedNonNilKeys, idx.keyChanges, idx.keysDirty = keys, build.changes, false
	}
	return nil
}

// copySortedKeysAndUnlock returns a new sorted list of the index's keys. It
// copies what it needs, releases the caller's read hold of idx.mu, and only
// then sorts and merges.
func (idx *PropertyIndex) copySortedKeysAndUnlock(ctx context.Context) ([]interface{}, error) {
	if idx.hasSortedKeysLocked() {
		list, added := idx.sortedNonNilKeys, idx.keyChanges.added.keys()
		removed, err := idx.removedKeysLocked(ctx)
		idx.mu.RUnlock()
		if err != nil {
			return nil, err
		}
		return mergeSortedIndexKeys(ctx, list, added, removed)
	}
	keys, err := idx.orderableKeysLocked(ctx)
	idx.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	// The list lives long: it gets no room for keys that are not in it.
	keys = append(make([]interface{}, 0, len(keys)), keys...)
	return keys, ctxsort.Sort(ctx, keys, compareIndexKeys, false)
}

func (idx *PropertyIndex) removedKeysLocked(ctx context.Context) ([]interface{}, error) {
	keys := make([]interface{}, 0, len(idx.keyChanges.removed))
	var cancellation bulkReadCancellation
	for key := range idx.keyChanges.removed {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func (idx *PropertyIndex) orderableKeysLocked(ctx context.Context) ([]interface{}, error) {
	keys := make([]interface{}, 0, len(idx.values))
	var cancellation bulkReadCancellation
	for key, ids := range idx.values {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		if key != nil && len(ids) > 0 && !unorderedIndexMembership(key) {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

// mergeSortedIndexKeys returns a new list of the keys of list without those of
// removed, which it holds, and with those of added, which are in order. It looks
// up only the changed keys and copies the runs of list between them.
func mergeSortedIndexKeys(ctx context.Context, list, added, removed []interface{}) ([]interface{}, error) {
	var cancellation bulkReadCancellation
	cuts := make([]int, 0, len(removed))
	for _, key := range removed {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		at, _ := slices.BinarySearchFunc(list, key, compareIndexKeys)
		cuts = append(cuts, at)
	}
	if err := ctxsort.Sort(ctx, cuts, cmp.Compare[int], false); err != nil {
		return nil, err
	}
	merged := make([]interface{}, 0, len(list)-len(cuts)+len(added))
	from := 0
	// copyUpTo copies list from the last position to end, in runs that end
	// before a removed key.
	copyUpTo := func(end int) error {
		for from < end {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			if len(cuts) > 0 && cuts[0] == from {
				cuts = cuts[1:]
				from++
				continue
			}
			run := min(end, from+sortedKeyPieceLimit)
			if len(cuts) > 0 {
				run = min(run, cuts[0])
			}
			merged = append(merged, list[from:run]...)
			from = run
		}
		return nil
	}
	for _, key := range added {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		run, _ := slices.BinarySearchFunc(list[from:], key, compareIndexKeys)
		if err := copyUpTo(from + run); err != nil {
			return nil, err
		}
		merged = append(merged, key)
	}
	if err := copyUpTo(len(list)); err != nil {
		return nil, err
	}
	return merged, ctx.Err()
}
