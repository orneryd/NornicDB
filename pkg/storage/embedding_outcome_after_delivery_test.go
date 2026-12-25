package storage

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// Work a listener leaves for after the delivery holds up no other notice. The writer of the embedding does it before its
// write returns.
func TestWorkAfterTheDeliveryOfAnEmbeddingHoldsUpNobody(t *testing.T) {
	b := newSidecarTestBadger(t)
	const long, other = NodeID("test:long"), NodeID("test:other")
	var published atomic.Bool
	save := boundOutcome(t, b, long, func(*Node) { published.Store(true) })
	working, workGo, noticed := make(chan struct{}), make(chan struct{}), make(chan NodeWriteNotice, 4)
	require.NoError(t, b.SubscribeEvents(EventHandlers{NodeWritten: func(notice NodeWriteNotice) {
		if notice.EmbeddingOutcome {
			notice.AfterDelivery(func() {
				close(working)
				<-workGo
			})
		}
		noticed <- notice
	}}))
	saved := make(chan error, 1)
	go func() { saved <- save() }()
	receive(t, "the work after the delivery", working)
	require.Equal(t, long, receive(t, "the notice of the embedding", noticed).ID)
	require.True(t, published.Load(), "the worker's own callback comes before the work")
	_, err := b.CreateNode(t.Context(), &Node{ID: other})
	require.NoError(t, err)
	require.Equal(t, other, receive(t, "the notice of another write beside the work", noticed).ID)
	require.True(t, b.EventNotificationsSettled())
	select {
	case err := <-saved:
		t.Fatalf("the write returned before its work was done: %v", err)
	default:
	}
	close(workGo)
	require.NoError(t, receive(t, "the return of the write", saved))
}

// A write whose journal fails after the commit does not wait for its delivery. The notice is delivered all the same, the
// work is done at once, and later commits go on.
func TestEmbeddingWhoseWriterDoesNotWaitIsStillDelivered(t *testing.T) {
	b := newSidecarTestBadger(t)
	node, err := b.CreateNode(t.Context(), &Node{ID: "test:long", Properties: map[string]any{"text": "long"}})
	require.NoError(t, err)
	require.NotEmpty(t, node)
	stored, err := b.GetNode(t.Context(), "test:long")
	require.NoError(t, err)
	stored, err = SnapshotNodeForEmbedding(t.Context(), stored)
	require.NoError(t, err)
	stored.ChunkEmbeddings = [][]float32{{1, 2}}
	stored.SetEmbeddingAttempt(NewEmbeddingAttempt(1, 1, stored.EmbeddingRevision(), func() (func(), bool) { return func() {}, true }, nil))
	var order []string
	require.NoError(t, b.SubscribeEvents(EventHandlers{NodeWritten: func(notice NodeWriteNotice) {
		notice.AfterDelivery(func() { order = append(order, "work of "+string(notice.ID)) })
		order = append(order, "notice of "+string(notice.ID))
	}}))
	failed := errors.New("journal failed")
	err = PersistEmbeddingOutcome(context.Background(), stored, func(ctx context.Context) error {
		return errors.Join(b.UpdateNodeEmbeddingSidecar(ctx, stored), failed)
	})
	require.ErrorIs(t, err, failed)
	_, err = b.CreateNode(t.Context(), &Node{ID: "test:next"})
	require.NoError(t, err)
	require.Equal(t, []string{"work of test:long", "notice of test:long", "work of test:next", "notice of test:next"}, order)
}

// A second outcome that carries an attempt whose writer has its delivery already is delivered by whoever reaches it.
func TestSecondOutcomeOfADeliveredAttemptHoldsUpNobody(t *testing.T) {
	b := newSidecarTestBadger(t)
	node := &Node{ID: "test:long", Properties: map[string]any{"text": "long"}}
	_, err := b.CreateNode(t.Context(), node)
	require.NoError(t, err)
	stored, err := b.GetNode(t.Context(), node.ID)
	require.NoError(t, err)
	stored, err = SnapshotNodeForEmbedding(t.Context(), stored)
	require.NoError(t, err)
	stored.SetEmbeddingAttempt(NewEmbeddingAttempt(1, 1, stored.EmbeddingRevision(), func() (func(), bool) { return func() {}, true }, nil))
	var work int
	require.NoError(t, b.SubscribeEvents(EventHandlers{NodeWritten: func(notice NodeWriteNotice) {
		if notice.EmbeddingOutcome {
			notice.AfterDelivery(func() { work++ })
		}
	}}))
	for i := range 2 {
		stored.ChunkEmbeddings = [][]float32{{1, float32(i)}}
		require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), stored))
		require.Equal(t, i+1, work)
		require.True(t, b.EventNotificationsSettled())
	}
}
