package storage

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestCurrentNodeChangesRetainsChangedIdentityOutsideCurrentLabelPopulation
// proves the exported changed-ID contract keeps relabel-out and deleted IDs
// even when the current live label population is smaller than retained churn,
// while the additive writer-candidate API may use the complete live label
// population.
func TestCurrentNodeChangesRetainsChangedIdentityOutsideCurrentLabelPopulation(t *testing.T) {
	for _, tc := range []struct {
		name string
		peer func(t *testing.T, ctx context.Context, engine *BadgerEngine)
	}{
		{
			name: "relabel-out",
			peer: func(t *testing.T, ctx context.Context, engine *BadgerEngine) {
				before, err := engine.GetNode(ctx, "pd:target")
				require.NoError(t, err)
				after := copyNode(before)
				after.Labels = []string{"Other"}
				require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
			},
		},
		{
			name: "delete",
			peer: func(t *testing.T, ctx context.Context, engine *BadgerEngine) {
				require.NoError(t, engine.DeleteNode(ctx, "pd:target"))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			engine := createMVCCBadgerEngine(t)
			for _, id := range []NodeID{"pd:target", "pd:keep-a", "pd:keep-b"} {
				_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": string(id)}})
				require.NoError(t, err)
			}
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("pd"))
			for i := 0; i < 8; i++ {
				_, err := engine.CreateNode(ctx, &Node{
					ID:         NodeID(fmt.Sprintf("pd:churn-%02d", i)),
					Labels:     []string{"Other"},
					Properties: map[string]interface{}{"id": fmt.Sprintf("churn-%02d", i)},
				})
				require.NoError(t, err)
			}
			tc.peer(t, ctx, engine)
			ids, complete, err := tx.CurrentNodeChangesSinceSnapshot(ctx, "Person")
			require.NoError(t, err)
			require.True(t, complete)
			require.Contains(t, ids, NodeID("pd:target"),
				"the original changed-ID contract keeps relabel-out and deleted identities")
			writeIDs, writeComplete, err := tx.CurrentNodeWriteCandidatesSinceSnapshot(ctx, "Person")
			require.NoError(t, err)
			require.True(t, writeComplete)
			require.ElementsMatch(t, []NodeID{"pd:keep-a", "pd:keep-b"}, writeIDs,
				"writer candidates use the complete latest label population, not the changed identity")
		})
	}
}

type reconcileLabelScopeFixture struct {
	ctx    context.Context
	engine *BadgerEngine
	schema *SchemaManager
	tx     *BadgerTransaction
}

// newReconcileLabelScopeFixture pins a transaction with a small Person label
// population and enough retained peer churn that Reconcile selects the cheaper
// complete-label repair path.
func newReconcileLabelScopeFixture(t *testing.T) *reconcileLabelScopeFixture {
	t.Helper()
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	require.NoError(t, schema.AddCompositeIndex("person_id_tag", "Person", []string{"id", "tag"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:seed", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "seed", "tag": "t"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:relabel", Labels: []string{"Other"}, Properties: map[string]interface{}{"id": "relabel-old", "tag": "t"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 20; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID:         NodeID(fmt.Sprintf("pd:churn-%02d", i)),
			Labels:     []string{"Other"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("churn-%02d", i), "tag": "t"},
		})
		require.NoError(t, err)
	}
	return &reconcileLabelScopeFixture{ctx: ctx, engine: engine, schema: schema, tx: tx}
}

// TestReconcileSnapshotLabelPreservesOwnPendingInputIDs proves the cheaper
// complete-label repair preserves matching input IDs for the transaction's
// own staged create and relabel while hiding post-cut peer creations.
func TestReconcileSnapshotLabelPreservesOwnPendingInputIDs(t *testing.T) {
	t.Run("own-create", func(t *testing.T) {
		f := newReconcileLabelScopeFixture(t)
		_, err := f.tx.CreateNode(f.ctx, &Node{ID: "pd:own-create", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "own-create", "tag": "t"}})
		require.NoError(t, err)
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, []NodeID{"pd:own-create"}, "Person", []string{"id"}, []interface{}{"own-create"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:own-create"}, ids, "own staged create is preserved from the incoming posting")
	})
	t.Run("own-create-composite", func(t *testing.T) {
		f := newReconcileLabelScopeFixture(t)
		_, err := f.tx.CreateNode(f.ctx, &Node{ID: "pd:own-create", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "own-create", "tag": "t"}})
		require.NoError(t, err)
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, []NodeID{"pd:own-create"}, "Person", []string{"id", "tag"}, []interface{}{"own-create", "t"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:own-create"}, ids, "own staged create is preserved for the composite index contract")
	})
	t.Run("own-relabel", func(t *testing.T) {
		f := newReconcileLabelScopeFixture(t)
		before, err := f.engine.GetNode(f.ctx, "pd:relabel")
		require.NoError(t, err)
		after := copyNode(before)
		after.Labels = []string{"Person"}
		after.Properties["id"] = "own-relabel"
		require.NoError(t, f.tx.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, []NodeID{"pd:relabel"}, "Person", []string{"id"}, []interface{}{"own-relabel"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:relabel"}, ids, "own staged relabel is preserved from the incoming posting")
	})
	t.Run("post-cut-peer", func(t *testing.T) {
		f := newReconcileLabelScopeFixture(t)
		_, err := f.engine.CreateNode(f.ctx, &Node{ID: "pd:peer", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "peer", "tag": "t"}})
		require.NoError(t, err)
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, []NodeID{"pd:peer"}, "Person", []string{"id"}, []interface{}{"peer"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Empty(t, ids, "a post-cut peer creation stays invisible even when its current posting names it")
	})
	t.Run("own-and-peer-same-value", func(t *testing.T) {
		f := newReconcileLabelScopeFixture(t)
		_, err := f.tx.CreateNode(f.ctx, &Node{ID: "pd:own-shared", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "shared", "tag": "t"}})
		require.NoError(t, err)
		_, err = f.engine.CreateNode(f.ctx, &Node{ID: "pd:peer-shared", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "shared", "tag": "t"}})
		require.NoError(t, err)
		ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx,
			[]NodeID{"pd:own-shared", "pd:peer-shared"}, "Person", []string{"id"}, []interface{}{"shared"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:own-shared"}, ids, "only the transaction's own pending match is preserved")
	})
}

// labelPopulationFloorContext advances the durable-cache uncertain floor once
// the complete pinned label probe succeeded. The caller reads the transaction
// on the same goroutine, so the population pointer check needs no lock.
type labelPopulationFloorContext struct {
	context.Context
	tx      *BadgerTransaction
	state   *durableCacheState
	advance func()
	done    bool
}

func (c *labelPopulationFloorContext) Err() error {
	if !c.done && c.tx.indexRepairLabelPopulation != nil {
		c.done = true
		c.advance()
	}
	return c.Context.Err()
}

// TestIndexRepairDoesNotRecordLabelDeclineAfterIncompleteHistory proves a
// small pinned label probe whose historical scope is incomplete cannot record
// a permanent declined lower bound that hides the snapshot row on later reads.
func TestIndexRepairDoesNotRecordLabelDeclineAfterIncompleteHistory(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:seed", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "seed"}})
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID:         NodeID(fmt.Sprintf("pd:churn-%02d", i)),
			Labels:     []string{"Other"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("churn-%02d", i)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	_, err = tx.GetNode(ctx, "pd:seed")
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		id := NodeID(fmt.Sprintf("pd:churn-%02d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["id"] = fmt.Sprintf("changed-%02d", i)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	// A BEGIN-overlapping reservation makes the historical label repair
	// consult snapshotIndexChanges for logically excluded physical heads.
	tx.inflightAtBegin = &mvccCut{entries: []mvccReservation{{namespace: "pd", sequence: 1}}}
	state := &engine.durableCaches
	var previousUncertain uint64
	advanceCtx := &labelPopulationFloorContext{
		Context: ctx,
		tx:      tx,
		state:   state,
		advance: func() {
			state.mu.Lock()
			previousUncertain = state.indexUncertainThrough
			state.indexUncertainThrough = tx.badgerReadTs + 1
			state.mu.Unlock()
		},
	}
	_, complete, err := tx.ReconcileNodeIndexCandidates(advanceCtx, nil, "Person", []string{"id"}, []interface{}{"seed"})
	require.NoError(t, err)
	require.False(t, complete, "an incomplete historical scope must decline completeness")
	require.NotNil(t, tx.indexRepairLabelPopulation, "the physical label probe succeeded before history declined")
	state.mu.Lock()
	state.indexUncertainThrough = previousUncertain
	state.mu.Unlock()
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{"seed"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:seed"}, ids,
		"a transient incomplete history cannot permanently skip the smaller pinned label population")
}
