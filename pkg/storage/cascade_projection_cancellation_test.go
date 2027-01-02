package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCascadeIndexProjectionWaitHonorsCommitCancellation(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	require.NoError(t, b.CreateEdge(t.Context(), &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7)}}))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(t.Context(), "test", "T", []string{"k"}))
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:a", CascadeEdges))
	waiting := make(chan struct{}, 1)
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner == &b.relationshipUniqueIndexes.mu {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
	}))
	b.relationshipUniqueIndexes.mu.Lock()
	var once sync.Once
	unlock := func() { once.Do(b.relationshipUniqueIndexes.mu.Unlock) }
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error, 1)
	var tasks sync.WaitGroup
	t.Cleanup(func() { cancel(); unlock(); tasks.Wait() })
	tasks.Add(1)
	go func() { defer tasks.Done(); result <- tx.PublishCommit(ctx, CommitPublication{}) }()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("commit did not reach registry projection wait")
	}
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("canceled commit stayed blocked on registry lock")
	}
	unlock()
	require.True(t, b.relationshipUniqueIndexes.registration.TryLock(), "cancellation must return registration read hold")
	b.relationshipUniqueIndexes.registration.Unlock()
	stored, err := b.GetStoredEdge(t.Context(), "test:e")
	require.NoError(t, err)
	require.EqualValues(t, 7, stored.Properties["k"])
	key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}
	ids, err := b.relationshipUniqueIndexes.entries[key].index.LookupFull(t.Context(), int64(7))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:e"}, ids)
}
