package storage

import (
	"context"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

func TestOrderedFilteredScan(t *testing.T) {
	prev := runtime.GOMAXPROCS(4)
	nodeSelectionHelpers.due = func() bool { return false }
	t.Cleanup(func() { runtime.GOMAXPROCS(prev); nodeSelectionHelpers.due = nil })
	b, ids := filteredLabelFixture(t, nodeSelectionBatchNodes*2, 0)
	ctx := t.Context()
	var helped atomic.Bool
	opts := StreamNodesOptions{Prefix: "test:", Label: "Common", QueryNodes: true, ParallelPropertyFilter: true,
		PropertyFilterProjection: []string{"keep"}, PropertyFilter: func(p map[string]any) bool {
			if nodeSelectionHelpers.busy.Load() > 0 {
				helped.Store(true)
			}
			return p["keep"] == "yes"
		}}
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	target := ids[len(ids)-1]
	changed, err := b.GetNode(ctx, target)
	require.NoError(t, err)
	changed.Properties["keep"] = "no"
	require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: changed}))
	// Helpers on the second batch must not see the new value.
	var got []NodeID
	require.NoError(t, tx.StreamNodesWithOptions(ctx, opts, func(n *Node) error {
		got = append(got, n.ID)
		return nil
	}))
	require.Equal(t, ids, got)
	require.True(t, helped.Load())
	require.Zero(t, nodeSelectionHelpers.busy.Load())
	opts.CandidateIDs = slices.Clone(ids)
	slices.Reverse(opts.CandidateIDs)
	opts.CandidateIDs = append(opts.CandidateIDs, "test:missing", "elsewhere:r0", ids[0])
	got = nil
	require.NoError(t, b.StreamNodesWithOptions(ctx, opts, func(n *Node) error { got = append(got, n.ID); return nil }))
	require.Equal(t, append(slices.Clone(opts.CandidateIDs[1:len(ids)]), ids[0]), got)
	require.Zero(t, nodeSelectionHelpers.busy.Load())
	// Every helper is gone before arbitrary visitor code can end the
	// transaction. A later row must not use its discarded snapshot.
	visited := 0
	err = tx.StreamNodesWithOptions(ctx, opts, func(n *Node) error {
		visited++
		require.Zero(t, nodeSelectionHelpers.busy.Load())
		require.Equal(t, target, n.ID)
		return tx.Rollback()
	})
	require.ErrorIs(t, err, ErrTransactionClosed)
	require.Equal(t, 1, visited)
	first, second := opts.CandidateIDs[100], opts.CandidateIDs[220]
	require.NoError(t, b.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		if err := txn.Set(nodeKey(second), []byte{0xff}); err != nil {
			return err
		}
		return txn.Set(nodeKey(first), []byte{0xff})
	}))
	got = nil
	err = b.StreamNodesWithOptions(ctx, opts, func(n *Node) error { got = append(got, n.ID); return nil })
	var readErr *StoredNodeReadError
	require.ErrorAs(t, err, &readErr)
	require.Equal(t, first, readErr.ID)
	require.Equal(t, opts.CandidateIDs[1:100], got)
	require.Zero(t, nodeSelectionHelpers.busy.Load())
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	visits := 0
	err = b.StreamNodesWithOptions(cancelCtx, opts, func(*Node) error { visits++; cancel(); return nil })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 1, visits)
	require.Zero(t, nodeSelectionHelpers.busy.Load())
}
