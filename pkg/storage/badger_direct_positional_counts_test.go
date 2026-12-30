package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Force two direct commits to prepare on the same old snapshot. A mutex
// around a read from that snapshot would still lose an increment.
func TestDirectPositionalCountsJoinAtPublication(t *testing.T) {
	b := newTestEngine(t)
	ctx := t.Context()
	edges := []*Edge{
		{ID: "test:e1", StartNode: "test:a", EndNode: "test:b", Type: "NEXT"},
		{ID: "test:e2", StartNode: "test:c", EndNode: "test:d", Type: "NEXT"},
		{ID: "test:e3", StartNode: "test:e", EndNode: "test:f", Type: "NEXT"},
	}
	for _, edge := range edges {
		for _, id := range []NodeID{edge.StartNode, edge.EndNode} {
			_, err := b.CreateNode(ctx, &Node{ID: id, Labels: []string{"Item"}})
			require.NoError(t, err)
		}
	}
	waiting := make(chan struct{}, len(edges))
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		// The first one waits for the count lock and holds the turn of large
		// commits, which it takes before; the others wait for that turn.
		if owner == &b.edgeTypeCountWriteMu || owner == &b.db.largeTurn {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
	}))
	var wg sync.WaitGroup
	b.edgeTypeCountWriteMu.Lock()
	unlock := sync.OnceFunc(b.edgeTypeCountWriteMu.Unlock)
	defer wg.Wait()
	defer unlock()
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make([]chan error, len(edges))
	for i, edge := range edges {
		done[i] = make(chan error, 1)
		callCtx := ctx
		if i == 2 {
			callCtx = cancelCtx
		}
		wg.Go(func() { done[i] <- b.CreateEdge(callCtx, edge) })
		select {
		case <-waiting:
		case err := <-done[i]:
			t.Fatalf("edge %d bypassed count admission: %v", i, err)
		case <-time.After(10 * time.Second):
			t.Fatalf("edge %d did not reach publication", i)
		}
	}
	cancel()
	select {
	case err := <-done[2]:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("canceled edge did not release authority")
	}
	unlock()
	require.NoError(t, <-done[0])
	require.NoError(t, <-done[1])
	require.NoError(t, b.CreateEdge(ctx, edges[2]), "the canceled edge must be retryable")
	start, err := b.EdgeCountByStartLabelInNamespace(ctx, "test", "Item", "NEXT")
	require.NoError(t, err)
	require.EqualValues(t, 3, start)
	end, err := b.EdgeCountByEndLabelInNamespace(ctx, "test", "Item", "NEXT")
	require.NoError(t, err)
	require.EqualValues(t, 3, end)
}
