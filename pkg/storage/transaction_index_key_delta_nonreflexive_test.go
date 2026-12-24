package storage

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func reconcileIndexValue(t *testing.T, ctx context.Context, schema *SchemaManager, tx *BadgerTransaction, label, property string, value interface{}) []NodeID {
	t.Helper()
	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, label, property, value)
	require.NoError(t, err)
	require.True(t, available)
	repaired, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, label, []string{property}, []interface{}{value})
	require.NoError(t, err)
	require.True(t, complete)
	return repaired
}

// Scalar NaN remains a non-reflexive equality value. A key-delta hash is a
// lookup token, not an equality proof, so a NaN lookup must use the complete
// batch equality owner instead of matching a pinned scalar NaN by hash text.
func TestIndexRepairKeyDeltaRefusesNonReflexiveScalarNaN(t *testing.T) {
	t.Run("changed_delta", func(t *testing.T) {
		ctx := t.Context()
		engine, schema := newIndexDeltaEngine(t)
		_, err := engine.CreateNode(ctx, &Node{
			ID: "pd:nan", Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": math.NaN(), "flag": int64(0)},
		})
		require.NoError(t, err)
		schema.MarkPropertyIndexesFilled()
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("pd"))
		before, err := engine.GetNode(ctx, "pd:nan")
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))

		for i := 0; i < 2; i++ {
			require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", math.NaN()),
				"scalar NaN lookup cannot match a pinned scalar NaN through a canonical key hash")
		}
		require.Nil(t, tx.indexRepairDelta, "non-reflexive lookup keys must decline key-delta hashing")
	})

	t.Run("reused_delta", func(t *testing.T) {
		ctx := t.Context()
		engine, schema := newIndexDeltaEngine(t)
		for _, node := range []*Node{
			{ID: "pd:nan", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": math.NaN(), "flag": int64(0)}},
			{ID: "pd:live", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": "live", "flag": int64(0)}},
		} {
			_, err := engine.CreateNode(ctx, node)
			require.NoError(t, err)
		}
		schema.MarkPropertyIndexesFilled()
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("pd"))
		for _, id := range []NodeID{"pd:nan", "pd:live"} {
			before, err := engine.GetNode(ctx, id)
			require.NoError(t, err)
			after := copyNode(before)
			after.Properties["flag"] = int64(1)
			require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
		}
		require.Equal(t, []NodeID{"pd:live"}, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", "live"))
		require.NotNil(t, tx.indexRepairDelta, "the positive lookup must have built the reusable delta")
		for i := 0; i < 2; i++ {
			require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", math.NaN()),
				"a reused changed-ID delta must not treat NaN hash equality as equality")
		}
	})

	t.Run("smaller_pinned_label_path", func(t *testing.T) {
		ctx := t.Context()
		engine, schema := newIndexDeltaEngine(t)
		_, err := engine.CreateNode(ctx, &Node{
			ID: "pd:nan", Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": math.NaN(), "flag": int64(0)},
		})
		require.NoError(t, err)
		schema.MarkPropertyIndexesFilled()
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("pd"))
		for i := 0; i < 20; i++ {
			_, err := engine.CreateNode(ctx, &Node{
				ID: NodeID(fmt.Sprintf("pd:post-%02d", i)), Labels: []string{"Target"},
				Properties: map[string]interface{}{"id": fmt.Sprintf("post-%02d", i)},
			})
			require.NoError(t, err)
		}
		for i := 0; i < 2; i++ {
			require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", math.NaN()),
				"the smaller pinned label delta must not match scalar NaN by hash")
		}
		require.NotNil(t, tx.indexRepairLabelPopulation, "the pinned label probe must own this repair")
	})

	t.Run("fallback_error_propagates", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		engine, schema := newIndexDeltaEngine(t)
		_, err := engine.CreateNode(ctx, &Node{
			ID: "pd:nan", Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": math.NaN(), "flag": int64(0)},
		})
		require.NoError(t, err)
		schema.MarkPropertyIndexesFilled()
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("pd"))
		before, err := engine.GetNode(ctx, "pd:nan")
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
		restore := setIndexRepairCandidateHook(func(NodeID) { cancel() })
		defer restore()
		repaired, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Target", []string{"id"}, []interface{}{math.NaN()})
		restore()
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, complete)
		require.Nil(t, repaired)
	})
}

func TestIndexRepairKeyDeltaPreservesCanonicalCompoundPrefixAndTemporalEquality(t *testing.T) {
	storedTime := time.Date(2024, time.January, 2, 3, 4, 5, 6, time.UTC)
	sameInstant := storedTime.In(time.FixedZone("alternate", 0))
	for _, tc := range []struct {
		name          string
		stored, query interface{}
		prefix        bool
		match         bool
	}{
		{"compound_numeric", int64(7), float64(7), false, true},
		{"prefix_numeric", int64(7), float64(7), true, true},
		{"large_integer", int64(9007199254740993), int64(9007199254740993), false, true},
		{"string_not_numeric", int64(7), "7", false, false},
		{"compound_list_numeric", []interface{}{int64(1), int64(2)}, []interface{}{float64(1), float64(2)}, false, true},
		{"prefix_list_numeric", []interface{}{int64(1), int64(2)}, []interface{}{float64(1), float64(2)}, true, true},
		{"compound_temporal", storedTime, sameInstant, false, true},
		{"prefix_temporal", storedTime, sameInstant, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			engine := createMVCCBadgerEngine(t)
			schema := engine.GetSchemaForNamespace("pd")
			require.NoError(t, schema.AddCompositeIndex("target_pair", "Target", []string{"id", "tag"}))
			_, err := engine.CreateNode(ctx, &Node{
				ID: "pd:value", Labels: []string{"Target"},
				Properties: map[string]interface{}{"id": tc.stored, "tag": "a", "flag": int64(0)},
			})
			require.NoError(t, err)
			schema.MarkPropertyIndexesFilled()
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("pd"))
			before, err := engine.GetNode(ctx, "pd:value")
			require.NoError(t, err)
			after := copyNode(before)
			after.Properties["flag"] = int64(1)
			require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
			indexes := schema.GetCompositeIndexesForLabel("Target")
			require.Len(t, indexes, 1)
			idx := indexes[0]
			values := []interface{}{tc.query, "a"}
			if tc.prefix {
				values = values[:1]
			}
			for i := 0; i < 2; i++ {
				ids, err := schema.CompositeIndexLookup(ctx, idx, values, !tc.prefix)
				require.NoError(t, err)
				repaired, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Target", []string{"id", "tag"}, values)
				require.NoError(t, err)
				require.True(t, complete)
				if tc.match {
					require.Equal(t, []NodeID{"pd:value"}, repaired)
				} else {
					require.Empty(t, repaired)
				}
			}
		})
	}
}
