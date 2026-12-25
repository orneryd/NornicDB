package storage

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// maxLookupWork is what a lookup of a key with a node or two may look at,
// however many nodes others have changed.
const maxLookupWork = 60

// indexLookupWork is the work of the lookups that fn makes with the context it
// gets: they ask that context for every entry and every node they look at.
func indexLookupWork(ctx context.Context, fn func(ctx context.Context)) int {
	counted := &pollCountingContext{Context: ctx}
	fn(counted)
	return int(counted.polls.Load())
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
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	work := indexLookupWork(ctx, func(ctx context.Context) {
		for i := 0; i < unchangedCount; i++ {
			value := fmt.Sprintf("keep-%03d", i)
			results[i] = reconcileKey(t, ctx, schema, tx, "Target", "id", value)
		}
	})
	runtime.ReadMemStats(&after)
	for i := 0; i < unchangedCount; i++ {
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:keep-%03d", i))}, results[i])
	}
	require.Less(t, work, unchangedCount*maxLookupWork,
		"repeated keys must not evaluate the changed population, however large its bodies are")
	allocated := after.TotalAlloc - before.TotalAlloc
	require.Less(t, allocated, uint64(changedCount*len(wide)/4), "the lookups must not read the changed bodies")
	t.Logf("changed=%d lookups=%d work=%d allocated=%d bytes", changedCount, unchangedCount, work, allocated)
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
	work := indexLookupWork(ctx, func(ctx context.Context) {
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
	require.Less(t, work, (targetCount+20)*maxLookupWork, "nodes of another label make no difference to a lookup")
	t.Logf("changedOther=%d lookups=%d work=%d", otherCount, targetCount+20, work)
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
	work := indexLookupWork(ctx, func(ctx context.Context) {
		for i := 0; i < 40; i++ {
			ids := reconcileKey(t, ctx, schema, tx, "Target", "id", "absent-key")
			require.Empty(t, ids)
		}
	})
	require.Less(t, work, 40*maxLookupWork, "a key that nobody has must not look at the changed nodes")
	t.Logf("changed=%d lookups=40 work=%d", targetCount, work)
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

	for i := 0; i < 20; i++ {
		work := indexLookupWork(ctx, func(ctx context.Context) {
			require.Equal(t, []NodeID{"pd:relabel-out"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-relabel"))
			require.Equal(t, []NodeID{"pd:deleted"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-deleted"))
			require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "became-target"))
		})
		require.Less(t, work, 3*maxLookupWork, "each key costs its own nodes, the first time and later")
	}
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
		"a change after BEGIN must keep the pinned old key, also between two lookups")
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
	work := indexLookupWork(f.ctx, func(ctx context.Context) {
		f.ctx = ctx
		require.Equal(t, []NodeID{"pd:own-pending"}, f.lookup(t, "own-pending"))
	})
	require.Less(t, work, maxLookupWork, "the own node is found without looking at others")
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
	work := indexLookupWork(ctx, func(ctx context.Context) {
		for i := 0; i < 40; i++ {
			require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", value))
		}
	})
	require.Less(t, work, 40*maxLookupWork, "a transaction begun during another COMMIT looks at its own key only, too")
	t.Logf("lookups=40 work=%d", work)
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
	lookup := func(ctx context.Context, properties []string, values []interface{}, full bool) []NodeID {
		ids, err := schema.CompositeIndexLookup(ctx, idx, values, full)
		require.NoError(t, err)
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", properties, values)
		require.NoError(t, err)
		require.True(t, complete)
		return ids
	}
	fullWork := indexLookupWork(ctx, func(ctx context.Context) {
		for i := 0; i < 20; i++ {
			value := fmt.Sprintf("key-%02d", i)
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%02d", i))},
				lookup(ctx, []string{"id", "tag"}, []interface{}{value, "a"}, true))
		}
	})
	require.Less(t, fullWork, 20*maxLookupWork)
	prefixWork := indexLookupWork(ctx, func(ctx context.Context) {
		ids := lookup(ctx, []string{"id"}, []interface{}{"key-00"}, false)
		require.Equal(t, []NodeID{"pd:target-00"}, ids)
	})
	require.Less(t, prefixWork, maxLookupWork)
}

// A lookup that is cancelled, wherever it is, answers nothing and leaves
// nothing behind that a later one could take for the answer.
func TestIndexRepairDeltaCancellationDoesNotCachePartialBuckets(t *testing.T) {
	ctx := t.Context()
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
	before, err := engine.GetNode(ctx, "pd:target-07")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "moved"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	for key, want := range map[string][]NodeID{"key-07": {"pd:target-07"}, "key-08": {"pd:target-08"}, "moved": nil, "absent": nil} {
		ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Target", "id", key)
		require.NoError(t, err)
		require.True(t, available)
		cancelledLookups := requireCancelledLookups(t, ctx, func(ctx context.Context) ([]NodeID, bool, error) {
			return tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", []string{"id"}, []interface{}{key})
		}, want)
		require.Positive(t, cancelledLookups, key)
		require.ElementsMatch(t, want, reconcileKey(t, ctx, schema, tx, "Target", "id", key))
	}
}

// requireCancelledLookups cancels a lookup the first time it asks its context,
// then the second time and so on until it answers before that. It requires each
// cancelled one to say so and to answer nothing, and returns their number.
func requireCancelledLookups(t *testing.T, ctx context.Context, lookup func(ctx context.Context) ([]NodeID, bool, error), want []NodeID) int {
	t.Helper()
	for allowed := 0; ; allowed++ {
		require.Less(t, allowed, 1000)
		asked := 0
		ids, complete, err := lookup(askedContext{Context: ctx, asked: func() error {
			if asked++; asked > allowed {
				return context.Canceled
			}
			return nil
		}})
		if asked <= allowed {
			require.NoError(t, err)
			require.True(t, complete)
			require.ElementsMatch(t, want, ids)
			return allowed
		}
		require.ErrorIs(t, err, context.Canceled, "asked %d times", asked)
		require.False(t, complete)
		require.Nil(t, ids)
	}
}
