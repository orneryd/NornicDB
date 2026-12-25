package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A lookup in a label that others have changed after BEGIN looks at its own key
// only, also while they go on to write other nodes between the lookups.
func TestIndexRepairLabelChangedUnrelatedLiveChurnReusesKeyDelta(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for i := 0; i < 60; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%03d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%03d", i), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	_, err := engine.CreateNode(ctx, &Node{
		ID: "pd:other-live", Labels: []string{"Other"},
		Properties: map[string]interface{}{"id": "other", "flag": int64(0)},
	})
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{
		ID: "pd:moved", Labels: []string{"Target"},
		Properties: map[string]interface{}{"id": "pinned-value"},
	})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	change := func(id NodeID, property string, value int64) {
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties[property] = value
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	for i := 0; i < 60; i++ {
		change(NodeID(fmt.Sprintf("pd:target-%03d", i)), "flag", 1)
	}
	before, err := engine.GetNode(ctx, "pd:moved")
	require.NoError(t, err)
	moved := copyNode(before)
	moved.Properties["id"] = "live-value"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: moved}))
	work := indexLookupWork(ctx, func(ctx context.Context) {
		for i := 0; i < 20; i++ {
			change("pd:other-live", "flag", int64(i+2))
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%03d", i))},
				reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("key-%03d", i)))
		}
	})
	require.Less(t, work, 20*maxLookupWork, "commits between the lookups make no difference to their work")
	work = indexLookupWork(ctx, func(ctx context.Context) {
		require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "live-value"),
			"the entry of a later commit is left out")
		require.Equal(t, []NodeID{"pd:moved"},
			reconcileKey(t, ctx, schema, tx, "Target", "id", "pinned-value"),
			"the entry it removed is still found")
	})
	require.Less(t, work, 2*maxLookupWork)
}

// A late lower-timestamp publication that touches a label leaves its floor where
// a newer one has put it, is still noticed, and changes no answer.
func TestIndexRepairLateLowerTimestampLabelPublicationInvalidatesDelta(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for i := 0; i < 2; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("old-%d", i)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	oracle := tx.badgerDB.oracle
	older, err := oracle.assign()
	require.NoError(t, err)
	defer oracle.finish(older)
	newer, err := oracle.assign()
	require.NoError(t, err)
	defer oracle.finish(newer)

	require.Equal(t, []NodeID{"pd:target-0"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-0"))
	engine.issueDurableCacheScope(newer, cacheWriteScope{known: true, facts: publicationKeys{
		AffectedFact{NodeID: "pd:target-0", Label: "Target"},
	}}, oracle)
	state := &engine.durableCaches
	state.mu.Lock()
	version := state.semanticLabelVersion("pd", "Target")
	state.mu.Unlock()
	require.Equal(t, newer, version.floor)

	require.Equal(t, []NodeID{"pd:target-0"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-0"))

	engine.issueDurableCacheScope(older, cacheWriteScope{known: true, facts: publicationKeys{
		AffectedFact{NodeID: "pd:target-1", Label: "Target"},
	}}, oracle)
	state.mu.Lock()
	late := state.semanticLabelVersion("pd", "Target")
	state.mu.Unlock()
	require.Equal(t, newer, late.floor, "a lower timestamp does not lower the floor")
	require.Greater(t, late.stamp, version.stamp, "every relevant publication advances the semantic stamp")

	require.Equal(t, []NodeID{"pd:target-1"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-1"))
}

// Two commits change a key each, and the older one publishes its index entries
// after the newer one. A transaction older than both finds the keys of its BEGIN
// before, between and after that, and none of the new ones.
func TestIndexLookupsWhileAnOlderCommitPublishesLast(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for i := range 2 {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:target-%d", i)), Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("old-%d", i)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	move := func(i int) error {
		before, err := engine.GetNode(ctx, NodeID(fmt.Sprintf("pd:target-%d", i)))
		if err != nil {
			return err
		}
		after := copyNode(before)
		after.Properties["id"] = fmt.Sprintf("new-%d", i)
		return engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after})
	}
	check := func(when string) {
		t.Helper()
		work := indexLookupWork(ctx, func(ctx context.Context) {
			for i := range 2 {
				require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%d", i))}, reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("old-%d", i)), when)
				require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("new-%d", i)), when)
			}
		})
		require.Less(t, work, 4*maxLookupWork, when)
	}
	stored, publish := make(chan struct{}), make(chan struct{})
	var once sync.Once
	restore := setCommitTailHook(func() {
		older := false
		once.Do(func() { older = true })
		if older {
			close(stored)
			<-publish
		}
	})
	defer restore()
	release := sync.OnceFunc(func() { close(publish) })
	defer release()
	older := make(chan error, 1)
	go func() { older <- move(0) }()
	<-stored
	check("the older commit is stored")
	require.NoError(t, move(1))
	check("the newer commit has published")
	release()
	require.NoError(t, <-older)
	check("the older commit has published, too")
}

// Unknown durable actions (restore/reset) fail closed for label proofs on cuts
// older than the action, while a later transaction sees the new baseline.
func TestIndexRepairUnknownLabelActionFailsClosed(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	_, err := engine.CreateNode(ctx, &Node{
		ID: "pd:target", Labels: []string{"Target"},
		Properties: map[string]interface{}{"id": "key"},
	})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	oracle := tx.badgerDB.oracle
	ts, err := oracle.assign()
	require.NoError(t, err)
	engine.issueDurableCacheScope(ts, cacheWriteScope{known: false}, oracle)
	oracle.finish(ts)

	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Target", "id", "key")
	require.NoError(t, err)
	require.True(t, available)
	got, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", []string{"id"}, []interface{}{"key"})
	require.NoError(t, err)
	require.False(t, complete, "an unknown durable action must fail closed for an older cut")
	require.Nil(t, got)
	changes, complete, err := tx.CurrentNodeChangesSinceSnapshot(ctx, "Other")
	require.NoError(t, err)
	require.False(t, complete)
	require.Nil(t, changes)

	next, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Rollback() })
	require.NoError(t, next.SetNamespace("pd"))
	require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"),
		"a cut at or beyond the unknown floor is answered by the index again")
}

// Bounded per-label knowledge uses the existing cache retention capacity and
// sets an unknown floor when completeness is lost.
func TestIndexRepairSemanticLabelKnowledgeCapacityBoundAndUnknownFloor(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	engine.nodeCacheMaxEntries = 2
	engine.edgeCacheMaxItems = 2
	engine.adjCacheMaxNodes = 2
	engine.edgeTypeCacheMaxTypes = 2
	engine.labelFirstCacheMax = 2
	_, err := engine.CreateNode(ctx, &Node{
		ID: "pd:target", Labels: []string{"Target"},
		Properties: map[string]interface{}{"id": "key"},
	})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 3; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:cap-%d", i)), Labels: []string{fmt.Sprintf("Cap-%d", i)},
			Properties: map[string]interface{}{"id": fmt.Sprintf("cap-%d", i)},
		})
		require.NoError(t, err)
	}
	state := &engine.durableCaches
	state.mu.Lock()
	require.LessOrEqual(t, len(state.indexLabels), 2, "semantic label knowledge stays bounded")
	version := state.semanticLabelVersion("pd", "Target")
	state.mu.Unlock()
	require.Greater(t, version.floor, tx.badgerReadTs, "losing label knowledge raises an unknown floor")

	work := indexLookupWork(ctx, func(ctx context.Context) {
		require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "key"))
		require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "cap-0"))
	})
	require.Less(t, work, 2*maxLookupWork, "a lookup needs no knowledge of the label")

	next, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Rollback() })
	require.NoError(t, next.SetNamespace("pd"))
	require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"))
	unchanged, complete, err := next.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete, "a cut at or beyond the unknown floor regains the unchanged proof")
	require.Empty(t, unchanged)
}

// Active reader cuts retain label knowledge while it is needed; closing the
// oldest reader retires old entries and preserves a fail-closed pruned floor.
func TestIndexRepairSemanticLabelKnowledgePrunedByActiveReaderCut(t *testing.T) {
	ctx := t.Context()
	engine, schema := newIndexDeltaEngine(t)
	for _, node := range []*Node{
		{ID: "pd:target", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "key", "flag": int64(0)}},
		{ID: "pd:other", Labels: []string{"Other"}, Properties: map[string]interface{}{"id": "other", "flag": int64(0)}},
	} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	reader, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, reader.SetNamespace("pd"))
	oldCut := reader.badgerReadTs
	change := func(id NodeID) {
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	change("pd:target")
	change("pd:other")
	engine.pruneIndexScopeFromOracle(reader.badgerDB)
	state := &engine.durableCaches
	state.mu.Lock()
	_, targetRetained := state.indexLabels[indexLabelScope{namespace: "pd", label: "Target"}]
	state.mu.Unlock()
	require.True(t, targetRetained, "an active reader retains labels newer than its cut")

	require.NoError(t, reader.Rollback())
	state.mu.Lock()
	_, targetRetained = state.indexLabels[indexLabelScope{namespace: "pd", label: "Target"}]
	_, otherRetained := state.indexLabels[indexLabelScope{namespace: "pd", label: "Other"}]
	prunedThrough := state.indexLabelPrunedThrough
	version := state.semanticLabelVersion("pd", "Target")
	state.mu.Unlock()
	require.False(t, targetRetained, "closing the oldest reader retires obsolete label floors")
	require.True(t, otherRetained, "the latest publication at the reader cut remains retained")
	require.Greater(t, prunedThrough, oldCut)
	require.Greater(t, version.floor, oldCut, "a cut below the pruned floor cannot prove an unchanged label")

	next, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Rollback() })
	require.NoError(t, next.SetNamespace("pd"))
	require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"))
	unchanged, complete, err := next.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, unchanged)
}

// Relabel and delete facts must touch both labels before and after the write,
// while another namespace carrying the same label stays independently proven.
func TestIndexRepairLabelSemanticRelabelDeleteAndNamespaceIsolation(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	pdSchema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, pdSchema.AddPropertyIndex("target_id", "Target", []string{"id"}))
	require.NoError(t, pdSchema.AddPropertyIndex("other_id", "Other", []string{"id"}))
	otherSchema := engine.GetSchemaForNamespace("other")
	require.NoError(t, otherSchema.AddPropertyIndex("target_id", "Target", []string{"id"}))
	for _, node := range []*Node{
		{ID: "pd:relabel", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old-relabel"}},
		{ID: "pd:deleted", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "old-deleted"}},
		{ID: "pd:entering", Labels: []string{"Other"}, Properties: map[string]interface{}{"id": "became-target"}},
		{ID: "pd:keep", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "keep"}},
		{ID: "other:iso", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "iso-key"}},
	} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	pdSchema.MarkPropertyIndexesFilled()
	otherSchema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	otherTx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = otherTx.Rollback() })
	require.NoError(t, otherTx.SetNamespace("other"))

	before, err := engine.GetNode(ctx, "pd:relabel")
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

	state := &engine.durableCaches
	state.mu.Lock()
	pdTarget := state.semanticLabelVersion("pd", "Target")
	pdOther := state.semanticLabelVersion("pd", "Other")
	otherTarget := state.semanticLabelVersion("other", "Target")
	state.mu.Unlock()
	require.Greater(t, pdTarget.floor, tx.badgerReadTs, "relabel-out and delete touch the old label")
	require.Greater(t, pdOther.floor, tx.badgerReadTs, "relabel-out and relabel-in touch the new label")
	require.LessOrEqual(t, otherTarget.floor, otherTx.badgerReadTs, "another namespace's same label is unchanged")

	require.Equal(t, []NodeID{"pd:relabel"},
		reconcileKey(t, ctx, pdSchema, tx, "Target", "id", "old-relabel"))
	require.Equal(t, []NodeID{"pd:deleted"},
		reconcileKey(t, ctx, pdSchema, tx, "Target", "id", "old-deleted"))
	require.Empty(t, reconcileKey(t, ctx, pdSchema, tx, "Target", "id", "became-target"))
	require.Equal(t, []NodeID{"pd:keep"},
		reconcileKey(t, ctx, pdSchema, tx, "Target", "id", "keep"))

	require.Equal(t, []NodeID{"other:iso"},
		reconcileKey(t, ctx, otherSchema, otherTx, "Target", "id", "iso-key"))
	changed, complete, err := otherTx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, changed, "writes to the label in another database leave this one unchanged")
}
