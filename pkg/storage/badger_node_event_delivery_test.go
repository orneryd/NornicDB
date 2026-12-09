package storage

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTransactionNodeEventsKeepVersionsAcrossDelayedDelivery(t *testing.T) {
	engine := newTestEngine(t)
	ctx := t.Context()
	engine.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
	id, err := engine.CreateNode(ctx, &Node{
		ID: "test:versions", Properties: map[string]any{"text": "source"},
		ChunkEmbeddings: [][]float32{{1, 2}},
	})
	require.NoError(t, err)
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.GetNode(ctx, id)
	require.NoError(t, err)

	var ids []NodeID
	require.NoError(t, SubscribeEvents(engine, EventHandlers{
		NodeProjection: NodeEventIdentity,
		NodeUpdated: func(node *Node) {
			ids = append(ids, node.ID)
			assert.Nil(t, node.Properties)
			assert.Nil(t, node.ChunkEmbeddings)
		},
	}))

	entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	require.NoError(t, engine.OnNodeCreated(func(*Node) { close(entered); <-release }))
	go func() {
		_, err := engine.CreateNode(ctx, &Node{ID: "test:notification-hold"})
		finished <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("notification queue did not block")
	}

	var wantsBody atomic.Bool
	var bodyRevisions []int64
	require.NoError(t, SubscribeEvents(engine, EventHandlers{
		NodeProjection: NodeEventBody,
		NodeBodyDemand: func(update bool) bool { return update && wantsBody.Load() },
		NodeUpdated: func(node *Node) {
			assert.Nil(t, node.ChunkEmbeddings)
			assert.Equal(t, 2, node.EventEmbeddingDimensions())
			revision := node.Properties["revision"].(int64)
			bodyRevisions = append(bodyRevisions, revision)
		},
	}))

	write, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = write.Rollback() })
	for revision := range 2 {
		before, err := write.GetNode(ctx, id)
		require.NoError(t, err)
		after := CopyNode(before)
		after.Properties["revision"] = int64(revision)
		require.NoError(t, write.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	require.NoError(t, write.Commit())
	// The full-image registration happens after the first commit, while its
	// events are still queued. It must receive those exact operation images.
	var revisions []int64
	var vectors []float32
	require.NoError(t, engine.OnNodeUpdated(func(node *Node) {
		revisions = append(revisions, node.Properties["revision"].(int64))
		vectors = append(vectors, node.ChunkEmbeddings[0][0])
		node.ChunkEmbeddings[0][0] = 999
		node.Properties["revision"] = int64(999)
	}))
	wantsBody.Store(true) // A subscriber joins after commit, before delivery.
	newer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = newer.Rollback() })
	before, err := newer.GetNode(ctx, id)
	require.NoError(t, err)
	after := CopyNode(before)
	after.Properties["revision"] = int64(2)
	after.ChunkEmbeddings = [][]float32{{3, 4}}
	require.NoError(t, newer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	require.NoError(t, newer.Commit())

	old, err := reader.GetNode(ctx, id)
	require.NoError(t, err)
	require.Nil(t, old.Properties["revision"])
	require.Equal(t, [][]float32{{1, 2}}, old.ChunkEmbeddings)
	unblock()
	select {
	case err := <-finished:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("notification queue did not drain")
	}
	require.Equal(t, []NodeID{id, id, id}, ids)
	require.Equal(t, []int64{0, 1, 2}, revisions)
	require.Equal(t, []float32{1, 1, 3}, vectors)
	require.Equal(t, []int64{0, 1, 2}, bodyRevisions)
	current, err := engine.GetNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, [][]float32{{3, 4}}, current.ChunkEmbeddings)
}

func TestNodeBodyDemandPreservesNoticesAndPrivateImage(t *testing.T) {
	engine := new(BadgerEngine)
	node := &Node{ID: "test:n", Properties: map[string]any{"v": []int64{42}}, ChunkEmbeddings: [][]float32{{1, 2, 3}}}
	var requested bool
	var bodies, notices int
	err := engine.SubscribeEvents(EventHandlers{
		NodeWritten:    func(n NodeWriteNotice) { require.Equal(t, node.ID, n.ID); notices++ },
		NodeProjection: NodeEventBody, NodeBodyDemand: func(update bool) bool { return requested && update },
		NodeUpdated: func(n *Node) {
			bodies++
			require.Nil(t, n.ChunkEmbeddings)
			require.Equal(t, 3, n.EventEmbeddingDimensions())
			n.Properties["v"].([]int64)[0] = 99
		},
	})
	require.NoError(t, err)
	for _, v := range []bool{false, true, false} {
		requested = v
		engine.deliverNodeEvent(node, true, true)
	}
	require.Equal(t, 1, bodies)
	require.Equal(t, 3, notices)
	require.Equal(t, int64(42), node.Properties["v"].([]int64)[0])
}
