package qdrantgrpc

import (
	"container/heap"
	"context"

	"github.com/orneryd/nornicdb/pkg/storage"
	qpb "github.com/qdrant/go-client/qdrant"
)

// scanPoints always reads through the caller's authorized collection. The
// label is a storage hint, so check membership before applying payload filters.
// A non-nil empty projection asks for identity and labels only.
func scanPoints(ctx context.Context, store storage.Engine, filter *qpb.Filter, opts storage.StreamNodesOptions, visit func(*storage.Node)) error {
	opts.Label = QdrantPointLabel
	opts.ApplyDecayFilter = true
	opts.StripEmbeddings = !opts.WithEmbeddings
	visited := false
	err := store.StreamNodesWithOptions(ctx, opts, func(node *storage.Node) error {
		visited = true
		if err := ctx.Err(); err != nil {
			return err
		}
		if isQdrantPointNode(node) && matchesFilter(node, filter) {
			visit(node)
		}
		return nil
	})
	if !visited && err == storage.ErrNotFound {
		return nil
	}
	return err
}

// Only filter fields are needed for count and mutation selectors. Keep the
// same nested filter semantics as matchesCondition, including ID-only filters.
func pointFilterFields(filter *qpb.Filter, fields []string) []string {
	if filter == nil {
		return fields
	}
	for _, group := range [][]*qpb.Condition{filter.Must, filter.MustNot, filter.Should} {
		for _, condition := range group {
			if f := condition.GetField(); f != nil {
				fields = append(fields, f.Key)
			}
			if sub := condition.GetFilter(); sub != nil {
				fields = pointFilterFields(sub, fields)
			}
		}
	}
	return fields
}

func countPoints(ctx context.Context, store storage.Engine, filter *qpb.Filter) (int64, error) {
	// The raw label count can include suppressed nodes. Only use the
	// current collection's own snapshot counter with no visibility filter.
	// Never unwrap the read itself. A permission-filtered view exposes no
	// counter and must evaluate each authorized row.
	if counter, ok := store.(storage.CountStoreReadEngine); filter == nil && ok {
		if owner, ok := storage.UnwrapEngine(store).(*storage.BadgerEngine); ok && !owner.IsDecayEnabled() && !owner.HasManualSuppressions() {
			answer, err := counter.ReadCountStore(ctx, storage.CountStoreReadRequest{Kind: storage.CountStoreNodesByLabel, Name: QdrantPointLabel})
			if err != nil {
				return 0, err
			}
			if answer.DescribesRows && !owner.HasManualSuppressions() {
				return answer.Count, nil
			}
		}
	}
	var count int64
	err := scanPoints(ctx, store, filter, storage.StreamNodesOptions{Projection: pointFilterFields(filter, []string{}), Unordered: true}, func(*storage.Node) { count++ })
	if err != nil {
		return 0, err
	}
	return count, nil
}

// A page retains only its lowest IDs. The scan can deliver buffered writes
// out of order, so stopping at the first limit rows would lose earlier IDs.
type pointPage []*storage.Node

func (p pointPage) Len() int           { return len(p) }
func (p pointPage) Less(i, j int) bool { return p[i].ID > p[j].ID }
func (p pointPage) Swap(i, j int)      { p[i], p[j] = p[j], p[i] }
func (p *pointPage) Push(x any)        { *p = append(*p, x.(*storage.Node)) }
func (p *pointPage) Pop() any {
	a := *p
	last := len(a) - 1
	node := a[last]
	a[last] = nil
	*p = a[:last]
	return node
}

func (p *pointPage) offer(node *storage.Node, limit int) {
	if len(*p) < limit {
		heap.Push(p, node)
		return
	}
	if node.ID < (*p)[0].ID {
		(*p)[0] = node
		heap.Fix(p, 0)
	}
}

func scrollPage(ctx context.Context, store storage.Engine, req *qpb.ScrollPoints, limit int, vectors bool) (pointPage, bool, error) {
	opts := storage.StreamNodesOptions{WithEmbeddings: vectors}
	if !vectors {
		switch selector := req.WithPayload.GetSelectorOptions().(type) {
		case *qpb.WithPayloadSelector_Enable:
			if !selector.Enable {
				opts.Projection = pointFilterFields(req.Filter, []string{})
			}
		case *qpb.WithPayloadSelector_Include:
			if fields := selector.Include.GetFields(); len(fields) > 0 {
				opts.Projection = append(pointFilterFields(req.Filter, []string{}), fields...)
			}
		}
	}
	var offset storage.NodeID
	if req.Offset != nil {
		offset = pointIDToNodeID(req.Offset)
	}
	// A missing or filtered-out offset historically returns the first page.
	// Keep that alternative only until we actually see the offset in this view.
	var first, after pointPage
	found := false
	total, remaining := 0, 0
	// Read one extra match to prove there is another page. Until the
	// offset itself is visible the fallback page cannot be ruled out.
	opts.OrderedPrefixDone = func() bool {
		if req.Offset == nil {
			return total > limit
		}
		return found && remaining > limit
	}
	err := scanPoints(ctx, store, req.Filter, opts, func(node *storage.Node) {
		if req.Offset != nil && node.ID == offset {
			found = true
			first = nil
			return
		}
		if !found {
			total++
			first.offer(node, limit)
		}
		if req.Offset != nil && node.ID > offset {
			remaining++
			after.offer(node, limit)
		}
	})
	if err != nil {
		return nil, false, err
	}
	if found {
		first, total = after, remaining
	}
	sortNodesByID(first)
	return first, total > limit, nil
}
