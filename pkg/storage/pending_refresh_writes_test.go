package storage

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/require"
)

// switchedOnEngine holds count nodes that were written while their database was switched
// off, so that a refresh has to add the marker of each.
func switchedOnEngine(t *testing.T, count int) *BadgerEngine {
	t.Helper()
	engine := openLargeCommitTestEngine(t, t.TempDir())
	t.Cleanup(func() { _ = engine.Close() })
	engine.SetEmbeddingsEnabled(true)
	engine.SetDatabaseEmbeddingsEnabled("second", false)
	for _, id := range []NodeID{"system:state", "other:one"} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"_Internal"}})
		require.NoError(t, err)
	}
	nodes := make([]*Node, count)
	for i := range nodes {
		nodes[i] = &Node{ID: NodeID(fmt.Sprintf("second:n%06d", i)), Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}}
	}
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	require.Zero(t, engine.PendingEmbeddingsCount())
	engine.SetDatabaseEmbeddingsEnabled("second", true)
	return engine
}

// duringMarkerWrites calls write in each transaction that writes markers, before its commit.
func duringMarkerWrites(t *testing.T, write func(call int)) (calls *int) {
	calls = new(int)
	t.Cleanup(setMaintenancePauseHook(func(point string) {
		if point == pausePendingMarkers {
			*calls++
			write(*calls)
		}
	}))
	return calls
}

func updateStoredNode(t *testing.T, engine *BadgerEngine, id NodeID, value any) {
	t.Helper()
	node, err := engine.GetNode(t.Context(), id)
	require.NoError(t, err)
	node.Properties = map[string]any{"content": value}
	require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
}

// An ordinary write while the pending index is refreshed takes nothing from the refresh.
// A write to a node that the transaction corrects makes it try again; any other does not.
func TestPendingRefreshBesideAWrite(t *testing.T) {
	const count = pendingMarkerChunk + 500 // two transactions
	for _, test := range []struct {
		id    NodeID
		calls int
	}{{"second:n000007", 3}, {"other:one", 2}, {"system:state", 2}} {
		t.Run(string(test.id), func(t *testing.T) {
			engine := switchedOnEngine(t, count)
			calls := duringMarkerWrites(t, func(call int) {
				if call == 1 {
					updateStoredNode(t, engine, test.id, "changed meanwhile")
				}
			})
			added, err := engine.RefreshPendingEmbeddings(t.Context())
			require.NoError(t, err)
			require.Equal(t, count, engine.PendingEmbeddingsCount())
			require.InDelta(t, count, added, 1, "the write has set the marker of its own node")
			require.Equal(t, test.calls, *calls)
			require.Zero(t, engine.RefreshPendingEmbeddingsIndex())
		})
	}
}

// A refresh whose commits go on failing says so, and the next one makes up for it.
func TestPendingRefreshReportsAFailure(t *testing.T) {
	engine := switchedOnEngine(t, 20)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failing := true
	duringMarkerWrites(t, func(call int) {
		if failing {
			for i := range 20 {
				updateStoredNode(t, engine, NodeID(fmt.Sprintf("second:n%06d", i)), int64(call))
				engine.MarkNodeEmbedded(NodeID(fmt.Sprintf("second:n%06d", i)))
			}
		}
		if call == 5 {
			cancel()
		}
	})
	added, err := RefreshPendingEmbeddings(ctx, engine)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, added)
	require.Zero(t, engine.PendingEmbeddingsCount())

	failing = false
	added, err = RefreshPendingEmbeddings(t.Context(), engine)
	require.NoError(t, err)
	require.Equal(t, 20, added)
	require.Equal(t, 20, engine.PendingEmbeddingsCount())
	require.NoError(t, engine.Close())
	_, err = RefreshPendingEmbeddings(t.Context(), engine)
	require.ErrorIs(t, err, ErrStorageClosed)
}

// A single node is marked although it is written at that moment, and a failure is logged.
func TestAddToPendingEmbeddingsBesideAWrite(t *testing.T) {
	const id = NodeID("second:n000000")
	engine := switchedOnEngine(t, 1)
	var logged bytes.Buffer
	engine.log = slog.New(slog.NewTextHandler(&logged, nil))
	calls := duringMarkerWrites(t, func(call int) {
		if call == 1 {
			updateStoredNode(t, engine, id, "changed meanwhile")
			engine.MarkNodeEmbedded(id)
		}
	})
	engine.AddToPendingEmbeddings(id)
	require.Equal(t, 2, *calls)
	require.Equal(t, 1, engine.PendingEmbeddingsCount())
	require.Empty(t, logged.String())
	require.NoError(t, engine.Close())
	engine.AddToPendingEmbeddings(id)
	require.Contains(t, logged.String(), "add to the pending embeddings index failed")
}

// More nodes than one Badger transaction holds, which is about 13,000 in this profile.
func TestPendingRefreshLargerThanATransaction(t *testing.T) {
	const count = 30000
	engine := switchedOnEngine(t, count)
	added, err := engine.RefreshPendingEmbeddings(t.Context())
	require.NoError(t, err)
	require.Equal(t, count, added)
	require.Equal(t, count, engine.PendingEmbeddingsCount())
	engine.SetDatabaseEmbeddingsEnabled("second", false)
	require.Zero(t, engine.RefreshPendingEmbeddingsIndex())
	require.Zero(t, engine.PendingEmbeddingsCount(), "all the markers are removed again")
}
