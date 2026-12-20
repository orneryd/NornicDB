package multidb

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestAcceptedManagedCommitWaitsForItsOutcomeAfterCallerCancellation(t *testing.T) {
	manager, database := setupTestManagerWithLimits(t, &Limits{Storage: StorageLimits{MaxNodes: 5}})
	engine, err := manager.GetStorage(database)
	require.NoError(t, err)
	tracker := engine.(*sizeTrackingEngine)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	manager.inner.(*storage.MemoryEngine).OnNodeCreated(func(node *storage.Node) {
		if node.ID != storage.NodeID(database+":accepted") {
			return
		}
		close(entered)
		<-release
	})
	tx := stagedQuotaNode(t, manager, database, "accepted")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- tracker.CommitTransaction(ctx, tx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("accepted commit did not reach its settlement callback")
	}
	cancel()
	select {
	case err := <-done:
		t.Fatalf("accepted commit returned before its outcome: %v", err)
	case <-time.After(25 * time.Millisecond):
	}
	releaseOnce.Do(func() { close(release) })
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("accepted commit did not report its settled outcome")
	}
	count, err := engine.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 1, count)
}
