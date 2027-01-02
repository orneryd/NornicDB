package cypher

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/ctxsort"
	"math"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/util"
)

func (e *StorageExecutor) indexedOrderRequiresNonNull(ctx context.Context, variable, property, where string) bool {
	for _, term := range splitTopLevelAndConjuncts(ctx, unwrapOuterParens(strings.TrimSpace(where))) {
		required, ok := e.parseSimpleIndexedIsNotNull(ctx, variable, unwrapOuterParens(strings.TrimSpace(term)))
		if ok && required == property {
			return true
		}
	}
	return false
}

// indexedOrderHeap retains only the requested window; its root is the worst
// candidate under the complete ORDER BY comparator.
type indexedOrderHeap struct {
	nodes   []*storage.Node
	compare func(*storage.Node, *storage.Node) int
}

func (h indexedOrderHeap) Len() int                { return len(h.nodes) }
func (h indexedOrderHeap) Less(i, j int) bool      { return h.compare(h.nodes[i], h.nodes[j]) > 0 }
func (h indexedOrderHeap) Swap(i, j int)           { h.nodes[i], h.nodes[j] = h.nodes[j], h.nodes[i] }
func (h *indexedOrderHeap) Push(value interface{}) { h.nodes = append(h.nodes, value.(*storage.Node)) }
func (h *indexedOrderHeap) Pop() interface{} {
	last := len(h.nodes) - 1
	value := h.nodes[last]
	h.nodes[last] = nil
	h.nodes = h.nodes[:last]
	return value
}

// retain keeps the best limit nodes seen so far.
func (h *indexedOrderHeap) retain(node *storage.Node, limit int) {
	if h.Len() < limit {
		heap.Push(h, node)
	} else if h.compare(node, h.nodes[0]) < 0 {
		h.nodes[0] = node
		heap.Fix(h, 0)
	}
}

func (e *StorageExecutor) compareIndexedOrderNodes(a, b *storage.Node, specs []nodeOrderSpec) int {
	if cmp := e.compareNodeOrderSpecs(a, b, specs); cmp != 0 {
		return cmp
	}
	return strings.Compare(string(a.ID), string(b.ID))
}

// collectIndexedOrderWindow applies filtering and all sort keys before
// truncation. A primary-key group may be much larger than the requested page;
// only the best limit nodes are retained while every boundary tie is examined.
// bounds (impliedPropertyBounds) skips the primary-key groups where can't
// match.
//
// The window starts at the page size and continues after the last delivered
// group, widening geometrically only while the filter leaves the page
// unfilled. A page therefore copies and examines the index entries it needs
// instead of every entry after its bound (N152-656, N152-919), without copying
// or reading an entry twice. Every window capture releases its locks before
// callbacks, and no group is split across windows.
func (e *StorageExecutor) collectIndexedOrderWindow(ctx context.Context, pattern nodePatternInfo, where string, specs []nodeOrderSpec, label string, limit int, bounds storage.PropertyIndexBounds, distinctPrimary, single bool) ([]*storage.Node, bool, error) {
	indexes, ok := propertyIndexesOf(e.storage, single)
	if !ok {
		return nil, false, nil
	}
	compareWithinGroup := func(a, b *storage.Node) int {
		return e.compareIndexedOrderNodes(a, b, specs)
	}
	// The window keeps only a page of the ordered index. Internal system
	// nodes (labels starting with "_") are not MATCH rows, so they are
	// skipped before the page is filled: a page that counted them would
	// return fewer visible rows than the LIMIT asks for, and the rows the
	// query does show would be the wrong ones.
	hideSystemNodes := shouldHideSystemNodes(e.getStorage(ctx))
	var filter func(*storage.Node) bool
	conditionCtx, asked := askCondition(ctx, where)
	stopped := false
	if strings.TrimSpace(where) != "" {
		holds := e.compileNodeWhereFilter(conditionCtx, pattern.variable, where)
		filter = func(node *storage.Node) bool { return asked.answered(holds(node)) }
	}
	nodes := make([]*storage.Node, 0, util.LimitCap(limit))
	var accepted map[storage.NodeID]struct{}
	var after storage.PropertyIndexGroupContinuation
	visited := false
	var distinctValues cypherValueIndex
	fullSnapshotRetry, account := false, openReadAccount(ctx)
	compared, examined := strings.TrimSpace(where) == "" && len(pattern.properties) == 0, 0
	for window := limit; ; {
		var visitErr error
		found, next, err := indexes.VisitGroupsWindow(ctx, label, specs[0].propName, specs[0].descending, bounds, window, after, func(ids []storage.NodeID) bool {
			visited = true
			remaining := limit - len(nodes)
			var groupTop *indexedOrderHeap
			if !distinctPrimary {
				groupTop = &indexedOrderHeap{
					nodes:   make([]*storage.Node, 0, min(remaining, len(ids))),
					compare: compareWithinGroup,
				}
			}
			for _, id := range ids {
				if err := ctx.Err(); err != nil {
					visitErr = err
					return false
				}
				if _, duplicate := accepted[id]; duplicate {
					continue
				}
				node, err := e.getQueryNode(ctx, e.storage, id)
				if err != nil {
					if errors.Is(err, storage.ErrNotFound) {
						continue
					}
					visitErr = fmt.Errorf("read indexed node %s: %w", id, err)
					return false
				}
				if node == nil {
					continue
				}
				if hideSystemNodes && isSystemNode(node) {
					continue
				}
				if (len(pattern.labels) > 0 && !mergeNodeHasLabels(node, pattern.labels)) || !e.nodeMatchesProps(node, pattern.properties) {
					continue
				}
				if filter != nil && !filter(node) {
					if stopped = asked.stops(); stopped {
						return false
					}
					continue
				}
				if accepted != nil {
					accepted[id] = struct{}{}
				}
				if distinctPrimary {
					// Storage order groups can contain values that sort alike but
					// differ under RETURN DISTINCT (for example, one instant in
					// two time zones of the same offset).
					if _, exists := distinctValues.addByContract(node.Properties[specs[0].propName], cypherEquivalenceContract); exists {
						continue
					}
					nodes = append(nodes, node)
					if len(nodes) == limit {
						return false
					}
					continue
				}
				groupTop.retain(node, remaining)
			}
			if !distinctPrimary {
				if err := ctxsort.Sort(ctx, groupTop.nodes, compareWithinGroup, false); err != nil {
					visitErr = err
					return false
				}
			}
			if err := ctx.Err(); err != nil {
				visitErr = err
				return false
			}
			if !distinctPrimary {
				nodes = append(nodes, groupTop.nodes...)
			}
			if len(nodes) == limit {
				return false
			}
			return true
		})
		if stopped {
			return nil, false, nil
		}
		if errors.Is(err, storage.ErrPropertyIndexValueOrderUnavailable) {
			return nil, false, nil
		}
		if errors.Is(err, storage.ErrPropertyIndexWindowChanged) && !fullSnapshotRetry {
			// A posting moved across the continuation. Discard the partial page
			// and capture one complete index view; only concurrent mutation pays
			// for that larger snapshot.
			fullSnapshotRetry = true
			account.giveBack()
			nodes = nodes[:0]
			distinctValues = cypherValueIndex{}
			accepted = nil
			after = storage.PropertyIndexGroupContinuation{}
			visited = false
			window = -1
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if visitErr != nil {
			return nil, false, visitErr
		}
		if !found {
			return nil, false, nil
		}
		if next.Complete() || len(nodes) == limit {
			if !visited {
				return nil, false, nil
			}
			return nodes, true, nil
		}
		// The page is not full and the window ended before its range did:
		// continue after the last delivered group with a wider window. A
		// concurrently moved row can appear at a later key too, so rows
		// already accepted are never accepted twice.
		if accepted == nil {
			accepted = make(map[storage.NodeID]struct{}, len(nodes))
			for _, node := range nodes {
				accepted[node.ID] = struct{}{}
			}
		}
		after = next
		// Most pages are full by now. For one that is not, another index may read less.
		if examined = min(examined, math.MaxInt-window) + window; !compared && examined > orderedReadCompared {
			compared = true
			if pays, err := e.orderedReadPays(ctx, pattern, where, limit); err != nil || !pays {
				return nil, false, err
			}
		}
		if window > math.MaxInt/2 {
			window = math.MaxInt
		} else {
			window *= 2
		}
	}
}
