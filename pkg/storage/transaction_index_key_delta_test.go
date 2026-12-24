package storage

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

func countIndexRepairWork(fn func()) (candidates, projectedReads int) {
	var candidateCount, projectedCount atomic.Int64
	restoreCandidates := setIndexRepairCandidateHook(func(NodeID) { candidateCount.Add(1) })
	restoreProjected := setIndexRepairProjectedReadHook(func(NodeID) { projectedCount.Add(1) })
	defer restoreCandidates()
	defer restoreProjected()
	fn()
	return int(candidateCount.Load()), int(projectedCount.Load())
}

func newIndexDeltaEngine(t *testing.T) (*BadgerEngine, *SchemaManager) {
	t.Helper()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("target_id", "Target", []string{"id"}))
	return engine, schema
}

func reconcileKey(t *testing.T, ctx context.Context, schema *SchemaManager, tx *BadgerTransaction, label, property, value string) []NodeID {
	t.Helper()
	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, label, property, value)
	require.NoError(t, err)
	require.True(t, available)
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, label, []string{property}, []interface{}{value})
	require.NoError(t, err)
	require.True(t, complete)
	return ids
}

func TestIndexRepairRepeatedKeysOverflowingProjectedCacheReusesKeyedDelta(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	const changedCount = 300
	const unchangedCount = 180
	wide := strings.Repeat("w", 64<<10)
	for i := 0; i < unchangedCount; i++ {
		value := fmt.Sprintf("keep-%03d", i)
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:keep-%03d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": value, "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	for i := 0; i < changedCount; i++ {
		value := fmt.Sprintf("wide-%03d-%s", i, wide)
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:changed-%03d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": value, "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < changedCount; i++ {
		id := NodeID(fmt.Sprintf("pd:changed-%03d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}

	results := make([][]NodeID, unchangedCount)
	candidates, projected := countIndexRepairWork(func() {
		for i := 0; i < unchangedCount; i++ {
			value := fmt.Sprintf("keep-%03d", i)
			results[i] = reconcileKey(t, ctx, schema, tx, "Target", "id", value)
		}
	})
	for i := 0; i < unchangedCount; i++ {
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:keep-%03d", i))}, results[i])
	}
	require.LessOrEqual(t, candidates, changedCount*2,
		"repeated keys must evaluate the changed population once, not once per key")
	require.LessOrEqual(t, projected, changedCount*2,
		"a projected-image cache overflow must not force keyed lookups back to the store")
	require.NotEmpty(t, tx.indexRepairNodes)
	require.Less(t, len(tx.indexRepairNodes), changedCount,
		"the projected-body cache must remain bounded below the changed population")
	require.LessOrEqual(t, tx.indexRepairBytes, int64(maxIndexRepairCachedBytes))
	require.NotNil(t, tx.indexRepairDelta)
	t.Logf("changed=%d candidates=%d projected=%d retainedImages=%d deltaBytes=%d repairBytes=%d",
		changedCount, candidates, projected, len(tx.indexRepairNodes), estimateIndexRepairDeltaBytes(tx.indexRepairDelta), tx.indexRepairBytes)
	require.NoError(t, tx.Rollback())
	require.Nil(t, tx.indexRepairDelta)
	require.Zero(t, tx.indexRepairBytes)
}

func TestIndexRepairUnchangedLabelProvesPostingForExistingAndAbsentKeys(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	const targetCount = 120
	const otherCount = 200
	for i := 0; i < targetCount; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%03d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%03d", i)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < otherCount; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:other-%03d", i)), Labels: []string{"Other"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("churn-%03d", i)},
		})
		require.NoError(t, err)
	}
	var existing, absent [][]NodeID
	candidates, projected := countIndexRepairWork(func() {
		for i := 0; i < targetCount; i++ {
			value := fmt.Sprintf("key-%03d", i)
			existing = append(existing, reconcileKey(t, ctx, schema, tx, "Target", "id", value))
		}
		for i := 0; i < 20; i++ {
			absent = append(absent, reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("missing-%02d", i)))
		}
	})
	for i := 0; i < targetCount; i++ {
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%03d", i))}, existing[i])
	}
	for i := range absent {
		require.Empty(t, absent[i])
	}
	require.Zero(t, candidates, "an unchanged target label needs no changed-ID evaluation")
	require.Zero(t, projected, "an unchanged target label needs no projected body reads")
	t.Logf("changedOther=%d lookups=%d candidates=%d projected=%d repairBytes=%d",
		otherCount, targetCount+20, candidates, projected, tx.indexRepairBytes)
}

func TestIndexRepairAbsentKeyReusesTransactionDelta(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	const targetCount = 100
	for i := 0; i < targetCount; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%03d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%03d", i), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < targetCount; i++ {
		id := NodeID(fmt.Sprintf("pd:target-%03d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	candidates, projected := countIndexRepairWork(func() {
		for i := 0; i < 40; i++ {
			ids := reconcileKey(t, ctx, schema, tx, "Target", "id", "absent-key")
			require.Empty(t, ids)
		}
	})
	require.LessOrEqual(t, candidates, targetCount*2,
		"repeated absent-key seeks must reuse the transaction's keyed delta")
	require.LessOrEqual(t, projected, targetCount*2,
		"repeated absent-key seeks must not re-read changed projected bodies")
	t.Logf("changed=%d lookups=40 candidates=%d projected=%d repairBytes=%d",
		targetCount, candidates, projected, tx.indexRepairBytes)
}

func TestIndexRepairDeltaPreservesPinnedRelabelDeleteAndHidesPostCutLabelEntry(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for _, node := range []*Node{
		{ID: "pd:relabel-out", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old-relabel"}},
		{ID: "pd:deleted", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old-deleted"}},
		{ID: "pd:entering", Labels: []string{"Other"}, Properties: map[string]interface{}{"id": "became-target"}},
	} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))

	before, err := engine.GetNode(ctx, "pd:relabel-out")
	require.NoError(t, err)
	after := copyNode(before)
	after.Labels = []string{"Other"}
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	require.NoError(t, engine.DeleteNode(ctx, "pd:deleted"))
	before, err = engine.GetNode(ctx, "pd:entering")
	require.NoError(t, err)
	after = copyNode(before)
	after.Labels = []string{"Target"}
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))

	var candidates int
	for i := 0; i < 20; i++ {
		c, _ := countIndexRepairWork(func() {
			require.Equal(t, []NodeID{"pd:relabel-out"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-relabel"))
			require.Equal(t, []NodeID{"pd:deleted"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-deleted"))
			require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "became-target"))
		})
		if i == 0 {
			candidates = c
		} else {
			require.Zero(t, c, "later keys and repeats reuse the keyed delta")
		}
	}
	require.LessOrEqual(t, candidates, 6)
}

func TestIndexRepairDeltaInvalidatesWhenPeerCommitsBetweenLookups(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:post", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "post"}})
	require.NoError(t, err)
	require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old"))
	require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "post"))

	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "moved"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old"),
		"a post-BEGIN change must rebuild the keyed delta and keep the pinned old key")
	require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "moved"),
		"the post-BEGIN value is invisible at the pinned cut")
	require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "post"))
}

func TestIndexRepairUnchangedLabelKeepsOwnPendingFiltering(t *testing.T) {
	f := newReconcileLabelScopeFixture(t)
	_, err := f.tx.CreateNode(f.ctx, &Node{
		ID: "pd:own-pending", Labels: []string{"Person"},
		Properties: map[string]interface{}{"id": "own-pending", "tag": "t"},
	})
	require.NoError(t, err)
	candidates, projected := countIndexRepairWork(func() {
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{"pd:own-pending"}, "Person", []string{"id"}, []interface{}{"own-pending"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:own-pending"}, ids)
	})
	require.Zero(t, candidates)
	require.Zero(t, projected, "matching own pending input is decided without a committed body read")
}

func TestIndexRepairBeginOverlapReusesKeyedDelta(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	publishing := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	restore := setCommitTailHook(func() {
		first := false
		once.Do(func() { first = true })
		if first {
			close(publishing)
			<-resume
		}
	})
	defer restore()
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	peer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, peer.SetNamespace("pd"))
	after := copyNode(before)
	after.Properties["id"] = "new"
	require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	committed := make(chan error, 1)
	go func() { committed <- peer.Commit() }()
	<-publishing
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	require.NotNil(t, tx.inflightAtBegin)
	snapshot, err := tx.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	value, ok := snapshot.Properties["id"].(string)
	require.True(t, ok)
	close(resume)
	require.NoError(t, <-committed)
	candidates, projected := countIndexRepairWork(func() {
		for i := 0; i < 40; i++ {
			require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", value))
		}
	})
	require.LessOrEqual(t, candidates, 2, "BEGIN-overlap repeated lookups reuse the keyed delta")
	require.LessOrEqual(t, projected, 2, "BEGIN-overlap repeated lookups keep the pinned target without rereading")
	t.Logf("lookups=40 candidates=%d projected=%d repairBytes=%d", candidates, projected, tx.indexRepairBytes)
}

func TestIndexRepairCompositeDeltaReusesKeysAndPrefixes(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddCompositeIndex("target_pair", "Target", []string{"id", "tag"}))
	for i := 0; i < 60; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%02d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%02d", i), "tag": "a", "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 60; i++ {
		id := NodeID(fmt.Sprintf("pd:target-%02d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	indexes := schema.GetCompositeIndexesForLabel("Target")
	require.Len(t, indexes, 1)
	idx := indexes[0]
	lookup := func(properties []string, values []interface{}, full bool) []NodeID {
		ids, err := schema.CompositeIndexLookup(ctx, idx, values, full)
		require.NoError(t, err)
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", properties, values)
		require.NoError(t, err)
		require.True(t, complete)
		return ids
	}
	fullCalls, _ := countIndexRepairWork(func() {
		for i := 0; i < 20; i++ {
			value := fmt.Sprintf("key-%02d", i)
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%02d", i))},
				lookup([]string{"id", "tag"}, []interface{}{value, "a"}, true))
		}
	})
	require.LessOrEqual(t, fullCalls, 60*2)
	prefixCalls, _ := countIndexRepairWork(func() {
		ids := lookup([]string{"id"}, []interface{}{"key-00"}, false)
		require.Equal(t, []NodeID{"pd:target-00"}, ids)
	})
	require.LessOrEqual(t, prefixCalls, 60*2)
}

func TestIndexRepairDeltaCancellationDoesNotCachePartialBuckets(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	engine, schema := newIndexDeltaEngine(t)
	for i := 0; i < 40; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%02d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%02d", i), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 40; i++ {
		id := NodeID(fmt.Sprintf("pd:target-%02d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	var seen atomic.Int64
	restore := setIndexRepairCandidateHook(func(NodeID) {
		if seen.Add(1) == 5 {
			cancel()
		}
	})
	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Target", "id", "absent")
	require.NoError(t, err)
	require.True(t, available)
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", []string{"id"}, []interface{}{"absent"})
	restore()
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, complete)
	require.Nil(t, tx.indexRepairDelta)
	require.Nil(t, ids)
}
