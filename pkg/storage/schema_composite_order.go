package storage

import (
	"cmp"
	"context"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/ctxsort"
)

const (
	compositeOrderBlockSize   = 256
	compositeOrderMaxRows     = 256 * 1024
	compositeOrderMaxBlocks   = compositeOrderMaxRows/(compositeOrderBlockSize/2) + 1
	compositeOrderGroupBudget = 40 << 20
	compositeOrderStoreBudget = 2 * compositeOrderGroupBudget
	compositeOrderEntryBytes  = int64(unsafe.Sizeof(compositeOrderEntry{}))
	compositeOrderBlockBytes  = compositeOrderBlockSize * compositeOrderEntryBytes
	compositeOrderTableBytes  = compositeOrderMaxBlocks*int64(unsafe.Sizeof([]compositeOrderEntry{})) +
		int64(unsafe.Sizeof(compositeOrderGroup{})) + 64 // group metadata and the prefix digest
)

type compositeOrderKey struct {
	hash       string
	prefix     int
	descending bool
}

type compositeOrderEntry struct {
	id    NodeID
	value int64
	null  bool
}

func makeCompositeOrderEntry(id NodeID, value any) (compositeOrderEntry, bool) {
	if value == nil {
		return compositeOrderEntry{id: id, null: true}, true
	}
	integer, ok := compositeOrderInteger(value)
	return compositeOrderEntry{id: id, value: integer}, ok
}

func compositeOrderInteger(value any) (int64, bool) {
	switch value := value.(type) {
	case int64:
		return value, true
	case int:
		return int64(value), true
	default:
		return 0, false
	}
}

// compositeOrderGroup holds the next integer key under one leading posting.
// All operations on an installed group share the parent composite index lock.
// Locating a key is logarithmic. Writes shift only the entries of one bounded
// block and never have to copy or sort the group again.
type compositeOrderGroup struct {
	key    compositeOrderKey
	budget *atomic.Int64
	blocks [][]compositeOrderEntry
	bytes  int64
	rows   int
}

func (g *compositeOrderGroup) compare(a, b compositeOrderEntry) int {
	order := 0
	switch {
	case a.null && !b.null:
		order = 1
	case !a.null && b.null:
		order = -1
	case !a.null:
		order = cmp.Compare(a.value, b.value)
	}
	if order == 0 {
		return strings.Compare(string(a.id), string(b.id))
	}
	if g.key.descending {
		return -order
	}
	return order
}

func (g *compositeOrderGroup) locate(entry compositeOrderEntry) (int, int, bool) {
	block := sort.Search(len(g.blocks), func(i int) bool {
		rows := g.blocks[i]
		return g.compare(rows[len(rows)-1], entry) >= 0
	})
	if block == len(g.blocks) {
		if block == 0 {
			return 0, 0, false
		}
		return block - 1, len(g.blocks[block-1]), false
	}
	at, found := slices.BinarySearchFunc(g.blocks[block], entry, g.compare)
	return block, at, found
}

func (g *compositeOrderGroup) insert(entry compositeOrderEntry) bool {
	block, at, found := g.locate(entry)
	if found {
		return true
	}
	extra := int64(len(entry.id))
	needBlock := len(g.blocks) == 0 || len(g.blocks[block]) == compositeOrderBlockSize
	if needBlock {
		if len(g.blocks) == compositeOrderMaxBlocks {
			return false
		}
		extra += compositeOrderBlockBytes
	}
	if g.rows == compositeOrderMaxRows || g.bytes+extra > compositeOrderGroupBudget || !takeCompositeOrderBudget(g.budget, extra) {
		return false
	}
	if len(g.blocks) == 0 {
		g.blocks = append(g.blocks, make([]compositeOrderEntry, 0, compositeOrderBlockSize))
	} else if needBlock {
		half := compositeOrderBlockSize / 2
		rows := g.blocks[block]
		right := append(make([]compositeOrderEntry, 0, compositeOrderBlockSize), rows[half:]...)
		clear(rows[half:])
		g.blocks[block] = rows[:half]
		g.blocks = slices.Insert(g.blocks, block+1, right)
		if at >= half {
			block++
			at -= half
		}
	}
	g.blocks[block] = slices.Insert(g.blocks[block], at, entry)
	g.rows++
	g.bytes += extra
	return true
}

func (g *compositeOrderGroup) remove(entry compositeOrderEntry) bool {
	block, at, found := g.locate(entry)
	if !found {
		return false
	}
	g.blocks[block] = slices.Delete(g.blocks[block], at, at+1)
	g.rows--
	released := int64(len(entry.id))
	if len(g.blocks[block]) == 0 {
		g.blocks = slices.Delete(g.blocks, block, block+1)
		released += compositeOrderBlockBytes
	}
	g.bytes -= released
	g.budget.Add(-released)
	return true
}

func (g *compositeOrderGroup) build(ctx context.Context, entries []compositeOrderEntry, textBytes int64) error {
	if err := ctxsort.Sort(ctx, entries, g.compare, false); err != nil {
		return err
	}
	g.blocks = make([][]compositeOrderEntry, 0, compositeOrderMaxBlocks)
	g.rows, g.bytes = len(entries), textBytes+compositeOrderTableBytes
	for block := range slices.Chunk(entries, compositeOrderBlockSize/2) {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows := append(make([]compositeOrderEntry, 0, compositeOrderBlockSize), block...)
		g.blocks = append(g.blocks, rows)
		g.bytes += compositeOrderBlockBytes
	}
	return nil
}

func (idx *CompositeIndex) releaseCompositeOrderLocked() {
	if g := idx.compositeOrder; g != nil {
		idx.compositeOrder = nil
		g.blocks = nil
		g.budget.Add(-g.bytes)
	}
}

// compositeOrderMutationLocked maintains only groups that were read. A build
// in progress never observes a mix of the old and new postings. A maintenance
// path with incomplete images discards the order instead of guessing a key.
func (idx *CompositeIndex) compositeOrderMutationLocked(id NodeID, oldKeys, newKeys *preparedCompositeNodeKeys) {
	if !idx.buildingCompositeOrder && idx.compositeOrder == nil {
		return
	}
	idx.orderedRevision++
	g := idx.compositeOrder
	if g == nil {
		return
	}
	matches := func(keys *preparedCompositeNodeKeys) bool {
		return keys != nil && keys.prefixCount >= g.key.prefix &&
			preparedPrefixHash(keys, g.key.prefix-1) == g.key.hash
	}
	if matches(oldKeys) {
		entry, ok := makeCompositeOrderEntry(id, oldKeys.orderProperties[idx.Properties[g.key.prefix]])
		if oldKeys.orderProperties == nil || !ok || !g.remove(entry) {
			idx.releaseCompositeOrderLocked()
			return
		}
	}
	if matches(newKeys) {
		entry, ok := makeCompositeOrderEntry(id, newKeys.orderProperties[idx.Properties[g.key.prefix]])
		if newKeys.orderProperties == nil || !ok || !g.insert(entry) {
			idx.releaseCompositeOrderLocked()
		}
	}
}
