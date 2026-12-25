package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestIndexRepairHistoryRetainsIdentitiesNotRepeatedCommits(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	ctx := t.Context()
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:repeated", Labels: []string{"Person"}, Properties: map[string]any{"id": "alpha", "counter": int64(0)}})
	require.NoError(t, err)
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.GetNode(ctx, "pd:repeated")
	require.NoError(t, err)
	for i := 1; i <= 128; i++ {
		node, err := engine.GetNode(ctx, "pd:repeated")
		require.NoError(t, err)
		node.Properties["counter"] = int64(i)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{After: node}))
	}
	state := &engine.durableCaches
	state.mu.Lock()
	retained := len(state.indexNodes) + len(state.indexEdges)
	state.mu.Unlock()
	require.LessOrEqual(t, retained, 1, "one changed identity must not retain one history record per commit")
	pinned, err := reader.GetNode(ctx, "pd:repeated")
	require.NoError(t, err)
	require.Equal(t, int64(0), pinned.Properties["counter"])
}

func TestIndexRepairHistoryReleasesDistinctIdentitiesWhenReaderCloses(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	ctx := t.Context()
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:seed"})
	require.NoError(t, err)
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.GetNode(ctx, "pd:seed")
	require.NoError(t, err)
	for _, id := range []NodeID{"pd:a", "pd:b", "pd:c", "pd:d"} {
		_, err = engine.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	engine.durableCaches.mu.Lock()
	retained := len(engine.durableCaches.indexNodes)
	engine.durableCaches.mu.Unlock()
	require.GreaterOrEqual(t, retained, 4)
	require.NoError(t, reader.Rollback())
	engine.durableCaches.mu.Lock()
	retained = len(engine.durableCaches.indexNodes)
	engine.durableCaches.mu.Unlock()
	require.LessOrEqual(t, retained, 1, "closing the oldest reader releases obsolete repair identities")
}

func TestIndexRepairScopeIncludesLateLowerTimestampPublication(t *testing.T) {
	engine := createMVCCBadgerEngine(t)
	ctx := t.Context()
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:seed"})
	require.NoError(t, err)
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	_, err = reader.GetNode(ctx, "pd:seed")
	require.NoError(t, err)
	oracle := reader.badgerDB.oracle
	older, err := oracle.assign()
	require.NoError(t, err)
	defer oracle.finish(older)
	newer, err := oracle.assign()
	require.NoError(t, err)
	defer oracle.finish(newer)
	engine.issueDurableCacheScope(newer, cacheWriteScope{known: true, facts: publicationKeys{NodeID("pd:newer")}}, oracle)
	ids, complete, err := reader.CurrentNodeChangesSinceSnapshot(ctx, "")
	require.NoError(t, err)
	require.True(t, complete)
	require.Contains(t, ids, NodeID("pd:newer"))
	// Independent physical actions can issue scopes in completion order,
	// which need not be timestamp order. The complete cached scope must change.
	engine.issueDurableCacheScope(older, cacheWriteScope{known: true, facts: publicationKeys{NodeID("pd:older")}}, oracle)
	ids, complete, err = reader.CurrentNodeChangesSinceSnapshot(ctx, "")
	require.NoError(t, err)
	require.True(t, complete)
	require.Contains(t, ids, NodeID("pd:older"), "max timestamp alone cannot validate the cached changed-ID set")
	require.Contains(t, ids, NodeID("pd:newer"))
}

func TestIndexRepairScopeRetainsChangesBeforeFutureBeginCut(t *testing.T) {
	oracle := newCommitOracle(4)
	older, err := oracle.assign()
	require.NoError(t, err)
	newer, err := oracle.assign()
	require.NoError(t, err)
	state := durableCacheState{
		indexNodes:       map[NodeID]uint64{"pd:older": older, "pd:newer": newer},
		indexNodesLatest: newer,
	}
	cut, readers := oracle.oldestReadCut()
	require.False(t, readers)
	state.pruneIndexScopeLocked(cut, readers)
	// A BEGIN can still precede both physically issued actions until their
	// oracle publication finishes. Its index repair must retain both IDs.
	begin, err := oracle.beginRead()
	require.NoError(t, err)
	require.EqualValues(t, 4, begin)
	require.LessOrEqual(t, state.indexPrunedThrough, begin)
	require.Contains(t, state.indexNodes, NodeID("pd:older"))
	require.Contains(t, state.indexNodes, NodeID("pd:newer"))
	oracle.endRead(begin)
	oracle.finish(older)
	oracle.finish(newer)
	cut, readers = oracle.oldestReadCut()
	state.pruneIndexScopeLocked(cut, readers)
	require.NotContains(t, state.indexNodes, NodeID("pd:older"))
	require.Contains(t, state.indexNodes, NodeID("pd:newer"))
}
