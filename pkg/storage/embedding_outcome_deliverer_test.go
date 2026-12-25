package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// boundOutcome is the save of an embedding by a worker that waits for its delivery. published, when set, is the worker's
// own callback.
func boundOutcome(t *testing.T, b *BadgerEngine, id NodeID, published func(*Node)) func() error {
	t.Helper()
	_, err := b.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"text": "long"}})
	require.NoError(t, err)
	node, err := b.GetNode(t.Context(), id)
	require.NoError(t, err)
	node, err = SnapshotNodeForEmbedding(t.Context(), node)
	require.NoError(t, err)
	node.ChunkEmbeddings = [][]float32{{1, 2}}
	node.SetEmbeddingAttempt(NewEmbeddingAttempt(1, 1, node.EmbeddingRevision(), func() (func(), bool) { return func() {}, true }, published))
	return func() error {
		return PersistEmbeddingOutcome(context.Background(), node, func(ctx context.Context) error { return b.UpdateNodeEmbeddingSidecar(ctx, node) })
	}
}

func receive[T any](t *testing.T, what string, from <-chan T) T {
	t.Helper()
	select {
	case value := <-from:
		return value
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen", what)
		panic("unreachable")
	}
}

// Whoever commits delivers the notices that are due. The notice of an embedding makes its vectors searchable, which can
// take long: the worker that saved the embedding, and waits for it, delivers it, never another client's commit.
func TestCommitDoesNotDeliverAnotherWritersEmbedding(t *testing.T) {
	b := newSidecarTestBadger(t)
	const clients, long, longer = NodeID("test:client"), NodeID("test:long"), NodeID("test:longer")
	save, saveNext := boundOutcome(t, b, long, nil), boundOutcome(t, b, longer, nil)
	inCommit, inOutcome := make(chan struct{}), make(chan NodeID, 2)
	commitGo, outcomeGo := make(chan struct{}), make(chan struct{})
	releaseCommit := sync.OnceFunc(func() { close(commitGo) })
	releaseOutcome := sync.OnceFunc(func() { close(outcomeGo) })
	t.Cleanup(releaseOutcome)
	t.Cleanup(releaseCommit)
	var mu sync.Mutex
	var order []NodeID
	listener := func(node *Node) {
		mu.Lock()
		order = append(order, node.ID)
		mu.Unlock()
		switch node.ID {
		case clients:
			close(inCommit)
			<-commitGo
		case long, longer:
			inOutcome <- node.ID
			<-outcomeGo
		}
	}
	require.NoError(t, b.OnNodeCreated(listener))
	require.NoError(t, b.OnNodeUpdated(listener))

	committed, saved := make(chan error, 1), make(chan error, 2)
	go func() { _, err := b.CreateNode(context.Background(), &Node{ID: clients}); committed <- err }()
	receive(t, "the delivery of the client's own notice", inCommit)
	// Both embeddings are committed while the client delivers, so their notices are due when it is done with its own.
	go func() { saved <- save() }()
	awaitReadyNotices(t, b, 1)
	go func() { saved <- saveNext() }()
	awaitReadyNotices(t, b, 2)
	releaseCommit()
	require.Equal(t, long, receive(t, "the delivery of the first embedding", inOutcome))
	require.NoError(t, receive(t, "the return of the client's commit beside the delivery of the embedding", committed))
	releaseOutcome()
	require.Equal(t, longer, receive(t, "the delivery of the second embedding", inOutcome))
	require.NoError(t, receive(t, "the return of a worker", saved))
	require.NoError(t, receive(t, "the return of the other worker", saved))
	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []NodeID{clients, long, longer}, order, "notices are delivered once, in commit order")
	require.True(t, b.EventNotificationsSettled())
}

// awaitReadyNotices waits until count notices are due and not yet delivered.
func awaitReadyNotices(t *testing.T, b *BadgerEngine, count int) {
	t.Helper()
	require.Eventually(t, func() bool {
		b.notificationMu.Lock()
		defer b.notificationMu.Unlock()
		ready := 0
		for n := b.notificationHead; n != nil; n = n.next {
			if n.ready {
				ready++
			}
		}
		return ready == count
	}, 10*time.Second, time.Millisecond)
}
