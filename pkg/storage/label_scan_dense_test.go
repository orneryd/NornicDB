package storage

import (
	"errors"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

// A full scan larger than both the small-tail window and the cache should
// not evict every query image just to copy and immediately evict each row.
func TestDenseLabelScanKeepsIndexOrderWithoutCacheChurn(t *testing.T) {
	const count = 3*labelScanPointLookups + 17
	for _, mode := range []string{"stored", "live", "pinned"} {
		t.Run(mode, func(t *testing.T) {
			b, ids := labelScanFixture(t, count)
			b.nodeCacheMaxEntries = labelScanPointLookups + 100
			for _, id := range ids {
				b.cacheDeleteNode(id, nodeCacheAllForms)
			}
			visited := 0
			visit := func(node *Node) error {
				require.Equal(t, ids[visited], node.ID)
				require.Equal(t, "x", node.Properties["big"])
				visited++
				return nil
			}
			if mode == "stored" {
				nodes, err := b.GetStoredNodesByLabelInScope(t.Context(), "test:", "Common")
				require.NoError(t, err)
				for _, node := range nodes {
					require.NoError(t, visit(node))
				}
			} else {
				require.NoError(t, labelTailScan(t, b, nil, mode == "pinned")(visit))
			}
			require.Equal(t, count, visited)
			b.nodeBodyCacheMu.RLock()
			defer b.nodeBodyCacheMu.RUnlock()
			require.LessOrEqual(t, len(b.nodeBodyCache), labelScanPointLookups, "a dense scan should not churn its tail through the body cache")
		})
	}
}

// The record iterator visits the last-created ID first. If that one record
// exhausts the image budget, earlier IDs must still be emitted in index order
// and every ID must be decoded exactly once.
func TestDenseLabelScanImageBudget(t *testing.T) {
	b, ids := labelScanFixture(t, 4)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		tail := labelScanTail{txn: txn, ids: ids}
		var decoded, visited []NodeID
		tail.decode = func(id NodeID, item *badger.Item, kept bool) (*Node, error) {
			require.Equal(t, nodeKey(id), item.Key())
			require.False(t, kept)
			decoded = append(decoded, id)
			if id == ids[3] {
				return denseScanBudgetImage(id), nil
			}
			return &Node{ID: id}, nil
		}
		emit := func(n *Node) error { visited = append(visited, n.ID); return nil }
		if err := tail.read(t.Context(), "test:", emit); err != nil {
			return err
		}
		require.Equal(t, ids, visited)
		require.Equal(t, []NodeID{ids[3], ids[0], ids[1], ids[2]}, decoded)
		return nil
	}))
}

func TestDenseLabelScanIDBudgetDrainsInOrder(t *testing.T) {
	b, ids := labelScanFixture(t, 3)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		// A stale population hint must not let an oversized tail grow.
		tail := labelScanTail{txn: txn, ids: ids[:1], labelled: 1, bytes: labelScanIDBytes}
		tail.decode = func(id NodeID, _ *badger.Item, _ bool) (*Node, error) { return &Node{ID: id}, nil }
		var visited []NodeID
		stop := errors.New("stop")
		emit := func(n *Node) error {
			visited = append(visited, n.ID)
			if n.ID == ids[2] {
				return stop
			}
			return nil
		}
		require.NoError(t, tail.visit(t.Context(), b, "test:", "Common", ids[1], emit))
		require.Empty(t, tail.ids)
		require.ErrorIs(t, tail.visit(t.Context(), b, "test:", "Common", ids[2], emit), stop)
		require.Equal(t, ids, visited)
		return nil
	}))
}

func TestDenseLabelScanStopsAtCachedBudget(t *testing.T) {
	b, ids := labelScanFixture(t, 3)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		tail := labelScanTail{txn: txn, ids: ids}
		tail.cached = func(id NodeID) (*Node, bool, bool) {
			require.Equal(t, ids[0], id)
			return denseScanBudgetImage(id), true, false
		}
		tail.decode = func(NodeID, *badger.Item, bool) (*Node, error) {
			t.Fatal("read ahead after cached image exhausted the budget")
			return nil, nil
		}
		stop := errors.New("stop")
		emit := func(n *Node) error { require.Equal(t, ids[0], n.ID); return stop }
		require.ErrorIs(t, tail.read(t.Context(), "test:", emit), stop)
		return nil
	}))
}

func TestDenseLabelScanDeferredErrors(t *testing.T) {
	b, ids := labelScanFixture(t, 4)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		firstErr, lastErr, stop := errors.New("first"), errors.New("last"), errors.New("stop")
		var decoded []NodeID
		tail := labelScanTail{txn: txn, ids: ids}
		tail.decode = func(id NodeID, _ *badger.Item, _ bool) (*Node, error) {
			decoded = append(decoded, id)
			if id == ids[3] {
				return nil, lastErr
			}
			if id == ids[1] {
				return nil, firstErr
			}
			return &Node{ID: id}, nil
		}
		emit := func(n *Node) error { require.Equal(t, ids[0], n.ID); return stop }
		require.ErrorIs(t, tail.read(t.Context(), "test:", emit), stop)
		require.Equal(t, []NodeID{ids[3], ids[0]}, decoded)
		decoded = nil
		emit = func(n *Node) error { require.Equal(t, ids[0], n.ID); return nil }
		require.ErrorIs(t, tail.read(t.Context(), "test:", emit), firstErr)
		require.Equal(t, []NodeID{ids[3], ids[0], ids[1]}, decoded)
		return nil
	}))
}

// Repeated references exercise the byte estimator without allocating a
// scan budget's worth of memory in the suite.
func denseScanBudgetImage(id NodeID) *Node {
	n := &Node{ID: id}
	vector := make([]float32, 64<<10)
	for i := 0; i < labelScanImageBytes/(len(vector)*4); i++ {
		n.ChunkEmbeddings = append(n.ChunkEmbeddings, vector)
	}
	return n
}

// A fully resident tail should not copy every cached record before observing
// the visitor's first stop.
func TestDenseLabelScanStopsOnFirstResidentRow(t *testing.T) {
	b, ids := labelScanFixture(t, 4)
	require.NoError(t, b.withView(func(txn *badger.Txn) error {
		tail := labelScanTail{txn: txn, ids: ids}
		var fetched int
		tail.cached = func(id NodeID) (*Node, bool, bool) { fetched++; return &Node{ID: id}, true, false }
		require.ErrorIs(t, tail.read(t.Context(), "test:", func(node *Node) error {
			require.Equal(t, ids[0], node.ID)
			return ErrIterationStopped
		}), ErrIterationStopped)
		require.Equal(t, 1, fetched)
		return nil
	}))
}

// Reusing an index order must not change membership or property selection
// for a newer read or a transaction pinned before a label change.
func TestDenseLabelScanOrderAcrossSnapshots(t *testing.T) {
	b, ids := labelScanFixture(t, labelScanTailCount)
	pinned := labelTailScan(t, b, []string{"i"}, true)
	live := labelTailScan(t, b, []string{"big"}, false)
	check := func(scan func(func(*Node) error) error, expected []NodeID, key string) {
		t.Helper()
		var got []NodeID
		require.NoError(t, scan(func(n *Node) error {
			require.Len(t, n.Properties, 1)
			require.Contains(t, n.Properties, key)
			got = append(got, n.ID)
			return nil
		}))
		require.Equal(t, expected, got)
	}
	order := func() recentLabelScan {
		b.filteredLabelScans.mu.Lock()
		defer b.filteredLabelScans.mu.Unlock()
		return b.filteredLabelScans.dense
	}
	check(live, ids, "big")
	old := order()
	require.Equal(t, ids[labelScanPointLookups+labelScanMaxBuffered:], old.ids)
	check(live, ids, "big")
	require.Same(t, &old.ids[0], &order().ids[0])
	check(pinned, ids, "i")
	require.Equal(t, []int32{1, 0}, order().order)
	physical := order()
	// An unrelated commit advances the view but leaves this label intact.
	// It may add an interleaved physical key, which the walk must skip.
	_, err := b.CreateNode(t.Context(), &Node{ID: "test:n0000a", Labels: []string{"Different"}})
	require.NoError(t, err)
	check(labelTailScan(t, b, []string{"big"}, true), ids, "big")
	require.Same(t, &physical.order[0], &order().order[0])
	last := ids[len(ids)-1]
	require.NoError(t, b.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: last, Labels: []string{"Other"}, Properties: map[string]any{"big": "changed"}}}))
	check(live, ids[:len(ids)-1], "big")
	require.Greater(t, order().source, old.source)
	check(pinned, ids, "i")
	check(live, ids[:len(ids)-1], "big")
	require.Greater(t, order().source, old.source)
}

func TestDenseLabelScanOrderHonorsByteLimit(t *testing.T) {
	b, ids := labelScanFixture(t, labelScanTailCount)
	b.nodeCacheMaxBytes = 64
	rows := 0
	require.NoError(t, labelTailScan(t, b, []string{"i"}, false)(func(n *Node) error {
		require.Equal(t, ids[rows], n.ID)
		rows++
		return nil
	}))
	require.Len(t, ids, rows)
	b.filteredLabelScans.mu.Lock()
	defer b.filteredLabelScans.mu.Unlock()
	require.Nil(t, b.filteredLabelScans.dense.ids)
}

// A reduction can ignore index order, but when a dense label fits, it
// should still use the same visible images as a projected label read.
func TestDenseLabelScanUnorderedProjection(t *testing.T) {
	b, ids := labelScanFixture(t, 16)
	ctx := t.Context()
	for _, id := range ids {
		b.cacheStoreNode(&Node{ID: id, Labels: []string{"Common"}, Properties: map[string]any{"i": int64(-1), "big": "cached"}}, b.db.oracle.published.Load())
	}
	opts := StreamNodesOptions{Prefix: "test:", Label: "Common", Projection: []string{"i"}, ApplyDecayFilter: true, Unordered: true}
	for _, warm := range []bool{true, false} {
		if !warm {
			b.nodeCacheMaxEntries = 1
			for _, id := range ids {
				b.cacheDeleteNode(id, nodeCacheAllForms)
			}
		}
		seen := make(map[NodeID]bool)
		require.NoError(t, b.StreamNodesWithOptions(ctx, opts, func(n *Node) error {
			require.False(t, seen[n.ID])
			seen[n.ID] = true
			require.NotContains(t, n.Properties, "big")
			if warm {
				require.Equal(t, int64(-1), n.Properties["i"])
			} else {
				require.GreaterOrEqual(t, n.Properties["i"], int64(0))
			}
			return nil
		}))
		require.Len(t, seen, len(ids))
	}
}

func TestDenseLabelScanUnorderedSparseTransaction(t *testing.T) {
	b, _ := labelScanFixture(t, 20)
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	ids, _ := streamTxIDs(t, tx, StreamNodesOptions{Prefix: "test:", Label: "Rare", Projection: []string{"i"}, Unordered: true})
	require.ElementsMatch(t, []string{"test:n0000", "test:n0010"}, ids)
}
