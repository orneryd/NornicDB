package storage

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A label changed after BEGIN still compares only the queried label's live
// additions. Unrelated commits between keys must not invalidate the keyed
// delta through the global node-change generation.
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
	candidates, reads := countIndexRepairWork(func() {
		for i := 0; i < 20; i++ {
			change("pd:other-live", "flag", int64(i+2))
			require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:target-%03d", i))},
				reconcileKey(t, ctx, schema, tx, "Target", "id", fmt.Sprintf("key-%03d", i)))
		}
	})
	require.LessOrEqual(t, candidates, 120,
		"unrelated live commits must not rebuild the queried label's key delta per lookup")
	require.LessOrEqual(t, reads, 120,
		"unrelated live commits must not re-read the queried label's changed bodies per lookup")
	require.NotNil(t, tx.indexRepairDelta)
	state := &engine.durableCaches
	state.mu.Lock()
	currentGeneration := state.indexNodesGeneration
	state.mu.Unlock()
	require.Less(t, tx.indexDeltaNodeGeneration, currentGeneration,
		"reusable semantic delta must skip re-collecting and sorting the global change scope")
	fastCandidates, fastReads := countIndexRepairWork(func() {
		require.Empty(t, reconcileKey(t, ctx, schema, tx, "Target", "id", "live-value"),
			"the reused population still filters a post-cut incoming posting")
		require.Equal(t, []NodeID{"pd:moved"},
			reconcileKey(t, ctx, schema, tx, "Target", "id", "pinned-value"),
			"the reused population still restores the pinned posting")
	})
	require.Zero(t, fastCandidates)
	require.Zero(t, fastReads)
}

// A late lower-timestamp publication that touches a label must invalidate the
// cached key delta even when an earlier publication already raised the floor.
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

	candidates, reads := countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target-0"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-0"))
	})
	require.Greater(t, candidates, 0, "the labeled publication changes the pinned label proof")
	require.LessOrEqual(t, candidates, 2)
	require.LessOrEqual(t, reads, 2)

	engine.issueDurableCacheScope(older, cacheWriteScope{known: true, facts: publicationKeys{
		AffectedFact{NodeID: "pd:target-1", Label: "Target"},
	}}, oracle)
	state.mu.Lock()
	late := state.semanticLabelVersion("pd", "Target")
	state.mu.Unlock()
	require.Equal(t, newer, late.floor, "a lower timestamp does not lower the floor")
	require.Greater(t, late.stamp, version.stamp, "every relevant publication advances the semantic stamp")

	candidates, reads = countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target-1"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "old-1"),
			"the late publication must rebuild the keyed delta instead of reusing stale buckets")
	})
	require.LessOrEqual(t, candidates, 4)
	require.LessOrEqual(t, reads, 4)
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
	candidates, _ := countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"))
	})
	require.Zero(t, candidates, "a cut at or beyond the unknown floor needs no repair for an unchanged label")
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

	candidates, reads := countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, tx, "Target", "id", "key"))
	})
	require.Greater(t, candidates, 0, "lost completeness must fail closed into the complete changed-ID path")
	require.LessOrEqual(t, candidates, 4)
	require.LessOrEqual(t, reads, 4)

	next, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = next.Rollback() })
	require.NoError(t, next.SetNamespace("pd"))
	candidates, _ = countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"))
	})
	require.Zero(t, candidates, "a cut at or beyond the unknown floor regains the unchanged proof")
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
	candidates, _ := countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"pd:target"}, reconcileKey(t, ctx, schema, next, "Target", "id", "key"))
	})
	require.Zero(t, candidates)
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

	candidates, reads := countIndexRepairWork(func() {
		require.Equal(t, []NodeID{"other:iso"},
			reconcileKey(t, ctx, otherSchema, otherTx, "Target", "id", "iso-key"))
	})
	require.Zero(t, candidates, "namespace-isolated unrelated label writes must not invalidate the proof")
	require.Zero(t, reads)
}
