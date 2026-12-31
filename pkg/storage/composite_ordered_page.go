package storage

import (
	"context"
	"errors"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/internal/queryprofile"
)

// CompositeOrderedPageRequest describes a small window ordered by the property
// immediately after Prefix. Projection includes the order and residual fields.
type CompositeOrderedPageRequest struct {
	Index      *CompositeIndex
	Prefix     []any
	Projection []string
	Bounds     PropertyIndexBounds
	Limit      int
	Descending bool
	NonNull    bool
}

// CompositeOrderedPageReader reads a bounded ordered page from the committed
// graph view. An unavailable answer must go through the ordinary query path.
// admit tests residual predicates and may end the attempt with stop.
type CompositeOrderedPageReader interface {
	ReadCompositeOrderedPage(ctx context.Context, request CompositeOrderedPageRequest, admit func(*Node) (keep, stop bool)) ([]*Node, bool, error)
}

func (n *NamespacedEngine) ReadCompositeOrderedPage(ctx context.Context, request CompositeOrderedPageRequest, admit func(*Node) (bool, bool)) ([]*Node, bool, error) {
	owner, ok := n.inner.(compositeOrderedPageOwner)
	if !ok || admit == nil {
		return nil, false, ctx.Err()
	}
	return owner.readCompositeOrderedPage(ctx, n.namespace, request, func(node *Node) (bool, bool) {
		return admit(n.toUserNode(node, nodeUserView{owned: true}))
	})
}

type compositeOrderedPageOwner interface {
	readCompositeOrderedPage(context.Context, string, CompositeOrderedPageRequest, func(*Node) (bool, bool)) ([]*Node, bool, error)
}

func (w *WALEngine) readCompositeOrderedPage(ctx context.Context, namespace string, request CompositeOrderedPageRequest, admit func(*Node) (bool, bool)) ([]*Node, bool, error) {
	if owner, ok := w.engine.(compositeOrderedPageOwner); ok {
		return owner.readCompositeOrderedPage(ctx, namespace, request, admit)
	}
	return nil, false, ctx.Err()
}

func (t *TracedEngine) readCompositeOrderedPage(ctx context.Context, namespace string, request CompositeOrderedPageRequest, admit func(*Node) (bool, bool)) ([]*Node, bool, error) {
	if owner, ok := t.Engine.(compositeOrderedPageOwner); ok {
		return owner.readCompositeOrderedPage(ctx, namespace, request, admit)
	}
	return nil, false, ctx.Err()
}

type compositeOrderBounds struct {
	lower, upper                                                int64
	hasLower, hasUpper, lowerInclusive, upperInclusive, nonNull bool
}

func readCompositeOrderBounds(request CompositeOrderedPageRequest) (compositeOrderBounds, bool) {
	b := request.Bounds
	out := compositeOrderBounds{hasLower: b.HasLower, hasUpper: b.HasUpper,
		lowerInclusive: b.LowerInclusive, upperInclusive: b.UpperInclusive,
		nonNull: request.NonNull || b.HasLower || b.HasUpper}
	var ok bool
	if b.HasLower {
		if out.lower, ok = compositeOrderInteger(b.Lower); !ok {
			return out, false
		}
	}
	if b.HasUpper {
		if out.upper, ok = compositeOrderInteger(b.Upper); !ok {
			return out, false
		}
	}
	return out, true
}

func (b compositeOrderBounds) below(entry compositeOrderEntry) bool {
	return !entry.null && b.hasLower && (entry.value < b.lower || entry.value == b.lower && !b.lowerInclusive)
}

func (b compositeOrderBounds) above(entry compositeOrderEntry) bool {
	return !entry.null && b.hasUpper && (entry.value > b.upper || entry.value == b.upper && !b.upperInclusive)
}

func (b compositeOrderBounds) before(entry compositeOrderEntry, descending bool) bool {
	if descending {
		return entry.null && b.nonNull || b.above(entry)
	}
	return b.below(entry)
}

func (b compositeOrderBounds) after(entry compositeOrderEntry, descending bool) bool {
	if descending {
		return b.below(entry)
	}
	return entry.null && b.nonNull || b.above(entry)
}

type compositeOrderPosition struct {
	block, index int
	started      bool
}

func (idx *CompositeIndex) compositeOrderChunk(ctx context.Context, group *compositeOrderGroup, revision uint64, position *compositeOrderPosition, bounds compositeOrderBounds, out []compositeOrderEntry) (count int, complete, unchanged bool, err error) {
	if err := idx.mu.RLockContext(ctx); err != nil {
		return 0, false, false, err
	}
	defer idx.mu.RUnlock()
	if idx.compositeOrder != group || idx.orderedRevision != revision || idx.dropped.Load() || idx.unfilled.Load() {
		return 0, false, false, nil
	}
	descending := group.key.descending
	if !position.started {
		position.started = true
		position.block = sort.Search(len(group.blocks), func(i int) bool {
			rows := group.blocks[i]
			return !bounds.before(rows[len(rows)-1], descending)
		})
		if position.block < len(group.blocks) {
			rows := group.blocks[position.block]
			position.index = sort.Search(len(rows), func(i int) bool { return !bounds.before(rows[i], descending) })
		}
	}
	for position.block < len(group.blocks) && count < len(out) {
		rows := group.blocks[position.block]
		if position.index == len(rows) {
			position.index = 0
			position.block++
			continue
		}
		entry := rows[position.index]
		if bounds.after(entry, descending) {
			return count, true, true, nil
		}
		out[count] = entry
		count++
		position.index++
	}
	return count, position.block == len(group.blocks), true, nil
}

// readCompositeOrderedPage uses one physical Badger read cut for the group
// and its node images. A writer that can move a posting is either visible at
// admission or changes the oracle's last assigned timestamp. If it overlaps,
// the query discards the entire attempted page.
func (b *BadgerEngine) readCompositeOrderedPage(ctx context.Context, namespace string, request CompositeOrderedPageRequest, admit func(*Node) (bool, bool)) ([]*Node, bool, error) {
	index := request.Index
	if namespace == "" || index == nil || len(request.Prefix) == 0 || len(request.Prefix) >= len(index.Properties) ||
		len(request.Projection) == 0 || request.Limit < 1 || request.Limit > 256 || b.writeBehind != nil || b.decayEnabled || b.HasManualSuppressions() {
		return nil, false, ctx.Err()
	}
	bounds, comparable := readCompositeOrderBounds(request)
	if !comparable {
		return nil, false, ctx.Err()
	}
	if err := b.pendingNamespaceConflict(namespace); err != nil {
		return nil, false, err
	}
	db, err := b.beginHelperTxn()
	if err != nil {
		return nil, false, err
	}
	defer b.work.Leave()
	view, cut, err := db.beginTxn(false)
	if err != nil {
		return nil, false, err
	}
	defer db.endRead(cut)
	defer view.Discard()
	if db.oracle.lastAssigned() != cut || db.oracle.stage.pendingCount() != 0 {
		return nil, false, ctx.Err()
	}
	schema := b.GetSchemaForNamespace(namespace)
	if schema.HasPendingWriteSource() {
		return nil, false, ctx.Err()
	}
	if err := schema.mu.RLockContext(ctx); err != nil {
		return nil, false, err
	}
	registered := schema.compositeIndexes[index.Name] == index
	revision := schema.revision.Load()
	schema.mu.RUnlock()
	if !registered {
		return nil, false, ctx.Err()
	}
	stable := func() bool {
		return db.oracle.lastAssigned() == cut && db.oracle.stage.pendingCount() == 0 &&
			schema.revision.Load() == revision && !b.decayEnabled && !b.HasManualSuppressions()
	}
	canonical, ok, err := compositeLookupKeyValues(ctx, request.Prefix)
	if err != nil || !ok {
		return nil, false, err
	}
	key, err := NewCompositeKey(ctx, canonical...)
	if err != nil {
		return nil, false, err
	}
	order := compositeOrderKey{hash: key.Hash, prefix: len(canonical), descending: request.Descending}
	property := index.Properties[order.prefix]
	physicalPrefix := namespace + ":"
	counter := queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, "")
	read := func(id NodeID, properties []string, include map[string]struct{}, decoder *projectedNodeDecoder) (*Node, bool, error) {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		if !strings.HasPrefix(string(id), physicalPrefix) {
			return nil, false, nil
		}
		item, err := view.Get(nodeKey(id))
		if errors.Is(err, badger.ErrKeyNotFound) || err == nil && item.ExpiresAt() != 0 {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
		node, err := b.readProjectedNodeItemWithScan(view, item, id, properties, include, nodeBodyDetached, decoder, false)
		queryprofile.EntityReadResult(counter, node, err)
		return node, node != nil, err
	}
	group, orderRevision, err := index.findCompositeOrder(ctx, order, &b.compositeOrderBytes, stable, func(entries []compositeOrderEntry) (bool, error) {
		properties := []string{property}
		include := map[string]struct{}{property: {}}
		var decoder projectedNodeDecoder
		for i := range entries {
			node, ok, err := read(entries[i].id, properties, include, &decoder)
			if err != nil || !ok {
				return false, err
			}
			entries[i], ok = makeCompositeOrderEntry(entries[i].id, node.Properties[property])
			if !ok {
				return false, nil
			}
		}
		return true, nil
	})
	if err != nil || group == nil {
		return nil, false, err
	}
	include := make(map[string]struct{}, len(request.Projection))
	for _, property := range request.Projection {
		include[property] = struct{}{}
	}
	if _, included := include[property]; !included {
		return nil, false, nil
	}

	nodes := make([]*Node, 0, request.Limit)
	var position compositeOrderPosition
	var window [16]compositeOrderEntry
	var decoder projectedNodeDecoder
	orderedCounter := queryprofile.Access(ctx, "NodeIndexSeek", index.Name)
	for len(nodes) < request.Limit {
		count, complete, unchanged, err := index.compositeOrderChunk(ctx, group, orderRevision, &position, bounds,
			window[:min(len(window), request.Limit-len(nodes))])
		if err != nil || !unchanged {
			return nil, false, err
		}
		orderedCounter.Add(int64(count), int64(count))
		for _, entry := range window[:count] {
			node, ok, err := read(entry.id, request.Projection, include, &decoder)
			if err != nil || !ok {
				return nil, false, err
			}
			actual, supported := makeCompositeOrderEntry(entry.id, node.Properties[property])
			if !supported || actual != entry {
				return nil, false, nil
			}
			keep, stop := admit(node)
			if stop {
				return nil, false, nil
			}
			if keep {
				nodes = append(nodes, node)
			}
		}
		if complete {
			break
		}
	}
	if err := index.mu.RLockContext(ctx); err != nil {
		return nil, false, err
	}
	unchanged := index.compositeOrder == group && index.orderedRevision == orderRevision &&
		!index.dropped.Load() && !index.unfilled.Load()
	index.mu.RUnlock()
	if !unchanged || !stable() {
		return nil, false, ctx.Err()
	}
	if err := b.pendingNamespaceConflict(namespace); err != nil {
		return nil, false, err
	}
	return nodes, true, ctx.Err()
}

func takeCompositeOrderBudget(budget *atomic.Int64, bytes int64) bool {
	for before := budget.Load(); before <= compositeOrderStoreBudget-bytes; before = budget.Load() {
		if budget.CompareAndSwap(before, before+bytes) {
			return true
		}
	}
	return false
}

func (idx *CompositeIndex) findCompositeOrder(ctx context.Context, key compositeOrderKey, budget *atomic.Int64, stable func() bool, project func([]compositeOrderEntry) (bool, error)) (*compositeOrderGroup, uint64, error) {
	if err := idx.mu.RLockContext(ctx); err != nil {
		return nil, 0, err
	}
	if existing := idx.compositeOrder; existing != nil && existing.key == key && !idx.dropped.Load() && !idx.unfilled.Load() {
		revision := idx.orderedRevision
		idx.mu.RUnlock()
		return existing, revision, nil
	}
	idx.mu.RUnlock()
	if err := idx.mu.LockContext(ctx); err != nil {
		return nil, 0, err
	}
	if idx.dropped.Load() || idx.unfilled.Load() {
		idx.mu.Unlock()
		return nil, 0, nil
	}
	if existing := idx.compositeOrder; existing != nil && existing.key == key {
		revision := idx.orderedRevision
		idx.mu.Unlock()
		return existing, revision, nil
	}
	if idx.buildingCompositeOrder {
		idx.mu.Unlock()
		return nil, 0, nil
	}
	ids := idx.prefixIndex[key.hash]
	if len(ids) > compositeOrderMaxRows {
		idx.mu.Unlock()
		return nil, 0, nil
	}
	// Account the cold scratch, the final block capacities and the ID strings.
	// Publishing gives back scratch and later mutations charge actual growth.
	overhead := int64(len(ids))*compositeOrderEntryBytes + compositeOrderTableBytes +
		int64((len(ids)+compositeOrderBlockSize/2-1)/(compositeOrderBlockSize/2))*compositeOrderBlockBytes
	var textBytes int64
	for i, id := range ids {
		if i%256 == 0 && ctx.Err() != nil {
			idx.mu.Unlock()
			return nil, 0, ctx.Err()
		}
		textBytes += int64(len(id))
		if textBytes > compositeOrderGroupBudget-overhead {
			idx.mu.Unlock()
			return nil, 0, nil
		}
	}
	charge := overhead + textBytes
	idx.releaseCompositeOrderLocked()
	if !takeCompositeOrderBudget(budget, charge) {
		idx.mu.Unlock()
		return nil, 0, nil
	}
	entries := make([]compositeOrderEntry, len(ids))
	for i, id := range ids {
		entries[i].id = id
	}
	idx.buildingCompositeOrder = true
	revision := idx.orderedRevision
	idx.mu.Unlock()

	installed := false
	defer func() {
		idx.mu.Lock()
		idx.buildingCompositeOrder = false
		idx.mu.Unlock()
		if !installed {
			budget.Add(-charge)
		}
	}()
	ok, err := project(entries)
	if err != nil || !ok || !stable() {
		return nil, 0, err
	}
	group := &compositeOrderGroup{key: key, budget: budget}
	if err := group.build(ctx, entries, textBytes); err != nil {
		return nil, 0, err
	}
	if err := idx.mu.LockContext(ctx); err != nil {
		return nil, 0, err
	}
	defer idx.mu.Unlock()
	if !stable() || idx.orderedRevision != revision || idx.dropped.Load() || idx.unfilled.Load() {
		return nil, 0, nil
	}
	idx.compositeOrder = group
	entries = nil
	budget.Add(group.bytes - charge)
	installed = true
	return group, revision, nil
}

// releaseCompositeOrderGroups is the cache's storage-lifetime owner. Close has
// already joined admitted reads and writes before reaching it.
func (b *BadgerEngine) releaseCompositeOrderGroups() {
	if b.compositeOrderBytes.Load() == 0 {
		return
	}
	b.schemasMu.RLock()
	defer b.schemasMu.RUnlock()
	for _, schema := range b.schemas {
		schema.mu.RLock()
		for _, index := range schema.compositeIndexes {
			index.mu.Lock()
			index.releaseCompositeOrderLocked()
			index.mu.Unlock()
		}
		schema.mu.RUnlock()
	}
}
