package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCompositeOrderedPageRejectsOverlappingPublication(t *testing.T) {
	engine := NewMemoryEngine()
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	store := NewNamespacedEngine(engine, "composite_order")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	schema := store.GetSchema()
	require.NoError(t, schema.AddPropertyIndex("due", "Job", []string{"state", "due"}))
	for _, node := range []*Node{
		{ID: "one", Labels: []string{"Job"}, Properties: map[string]any{"state": "waiting", "due": int64(1)}},
		{ID: "two", Labels: []string{"Job"}, Properties: map[string]any{"state": "waiting", "due": int64(2)}},
	} {
		_, err := store.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	indexes, err := schema.SeekableCompositeIndexesForLabel(ctx, "Job")
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	request := CompositeOrderedPageRequest{
		Index: indexes[0], Prefix: []any{"waiting"}, Projection: []string{"due"}, Limit: 1,
	}
	admit := func(*Node) (bool, bool) { return true, false }
	nodes, answered, err := store.ReadCompositeOrderedPage(ctx, request, admit)
	require.NoError(t, err)
	require.True(t, answered)
	require.Len(t, nodes, 1)
	require.Equal(t, NodeID("one"), nodes[0].ID)

	type attempt struct {
		nodes    []*Node
		answered bool
		err      error
	}
	done := make(chan attempt, 1)
	entered, unblock := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(unblock) })
	defer release()
	go func() {
		nodes, answered, err := store.ReadCompositeOrderedPage(ctx, request, func(*Node) (bool, bool) {
			close(entered)
			select {
			case <-unblock:
			case <-ctx.Done():
			}
			return true, false
		})
		done <- attempt{nodes, answered, err}
	}()
	select {
	case <-entered:
	case early := <-done:
		t.Fatalf("ordered attempt ended without reading its candidate: %+v", early)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	before, err := store.GetNode(ctx, "two")
	require.NoError(t, err)
	after := CopyNode(before)
	after.Properties["due"] = int64(0)
	require.NoError(t, store.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	release()

	select {
	case result := <-done:
		require.NoError(t, result.err)
		require.False(t, result.answered)
		require.Empty(t, result.nodes, "a stale partial page cannot escape the attempt")
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	nodes, answered, err = store.ReadCompositeOrderedPage(ctx, request, admit)
	require.NoError(t, err)
	require.True(t, answered)
	require.Len(t, nodes, 1)
	require.Equal(t, NodeID("two"), nodes[0].ID)
	require.Equal(t, int64(0), nodes[0].Properties["due"])
	require.NoError(t, schema.DropIndex("due"))
	require.Zero(t, engine.compositeOrderBytes.Load(), "DDL retirement releases the group")
}
