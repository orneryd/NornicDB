package storage

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const cacheReviewPopulation = 1024

func seedCacheReviewNodes(t *testing.T, engine *BadgerEngine) []*Node {
	t.Helper()
	nodes := make([]*Node, cacheReviewPopulation)
	for i := range nodes {
		nodes[i] = &Node{
			ID:         NodeID("cache_review:n" + strconv.Itoa(i)),
			Properties: map[string]any{"v": int64(1)},
		}
	}
	require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
	return nodes
}

func stageCacheReviewUpdates(t *testing.T, engine *BadgerEngine, nodes []*Node) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	for _, node := range nodes {
		after := &Node{ID: node.ID, Properties: map[string]any{"v": int64(2)}}
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after}))
	}
	return tx
}

func TestBadgerOldSearchSnapshotReclaimsDrainedNodeBodies(t *testing.T) {
	engine := newReadSnapshotTestEngine(t, false)
	nodes := seedCacheReviewNodes(t, engine)
	old, err := engine.OpenReadSnapshot(t.Context())
	require.NoError(t, err)
	defer old.Close()

	tx := stageCacheReviewUpdates(t, engine, nodes)
	require.NoError(t, tx.Commit())
	current, err := engine.OpenReadSnapshot(t.Context())
	require.NoError(t, err)
	defer current.Close()
	require.NoError(t, current.IterateNodes(func(node *Node) bool {
		require.EqualValues(t, 2, node.Properties["v"])
		return true
	}))
	require.Len(t, engine.nodeBodyCache, cacheReviewPopulation)
	require.Equal(t, cacheReviewPopulation, engine.nodeBodyCachePeak)
	previousTable := engine.nodeBodyCache

	seen := 0
	skipped, err := old.(SearchNodeSnapshot).IterateSearchNodes(t.Context(), func(node *Node) bool {
		require.EqualValues(t, 1, node.Properties["v"])
		seen++
		if seen == cacheReviewPopulation*7/8 {
			require.Len(t, engine.nodeBodyCache, cacheReviewPopulation/8)
			require.Equal(t, cacheReviewPopulation/8, engine.nodeBodyCachePeak, "a historical scan must retire the drained table")
		}
		return true
	})
	require.NoError(t, err)
	require.Zero(t, skipped)
	require.Equal(t, cacheReviewPopulation, seen)
	require.Empty(t, engine.nodeBodyCache)
	require.Len(t, previousTable, cacheReviewPopulation/8, "later evictions must operate on a replacement table")
	require.Zero(t, engine.nodeBodyCacheBytes)
}

func TestBadgerCommitPublicationReclaimsDrainedQueryImages(t *testing.T) {
	engine := newReadSnapshotTestEngine(t, false)
	nodes := seedCacheReviewNodes(t, engine)
	tx := stageCacheReviewUpdates(t, engine, nodes)

	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	restore := setPublicationStageHook(func(uint64) {
		enterOnce.Do(func() {
			close(entered)
			<-release
		})
	})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	var commitErr error
	go func() {
		defer close(done)
		commitErr = tx.Commit()
	}()
	defer func() {
		unblock()
		restore()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("commit did not finish")
		}
	}()
	select {
	case <-entered:
	case <-done:
		t.Fatalf("commit did not reach publication: %v", commitErr)
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for publication")
	}

	for _, node := range nodes {
		image, err := engine.GetQueryNode(t.Context(), node.ID)
		require.NoError(t, err)
		require.EqualValues(t, 2, image.Properties["v"])
	}
	engine.nodeCacheMu.RLock()
	queryImages, queryPeak := len(engine.queryNodeCache), engine.queryNodeCachePeak
	previousTable := engine.queryNodeCache
	engine.nodeCacheMu.RUnlock()
	require.Equal(t, cacheReviewPopulation, queryImages)
	require.Equal(t, cacheReviewPopulation, queryPeak)

	unblock()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("timed out finishing publication")
	}
	require.NoError(t, commitErr)
	require.Empty(t, engine.queryNodeCache)
	require.Len(t, previousTable, cacheReviewPopulation/8, "publication must continue deleting from the replacement table")
	require.Equal(t, cacheReviewPopulation/8, engine.queryNodeCachePeak, "publication must retire the drained table")
	require.Len(t, engine.nodeCache, cacheReviewPopulation)
	for _, node := range nodes {
		image, err := engine.GetQueryNode(t.Context(), node.ID)
		require.NoError(t, err)
		require.EqualValues(t, 2, image.Properties["v"])
	}
}
