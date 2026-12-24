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

// NaN equals nothing, itself included. The key of an entry is a lookup token,
// not an equality proof, so a lookup of NaN must not find a node with NaN: in the
// index's current entries, in its past ones, or by the hash of several values.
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
		for i := 0; i < 2; i++ {
			require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", math.NaN()),
				"nor after a lookup that has found its node")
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
				"nor in a label that has grown since BEGIN")
		}
	})

	t.Run("changed_to_a_number", func(t *testing.T) {
		ctx := t.Context()
		engine, schema := newIndexDeltaEngine(t)
		require.NoError(t, schema.AddCompositeIndex("target_pair", "Target", []string{"id", "tag"}))
		_, err := engine.CreateNode(ctx, &Node{
			ID: "pd:nan", Labels: []string{"Target"},
			Properties: map[string]interface{}{"id": math.NaN(), "tag": "a"},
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
		after.Properties["id"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
		require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", math.NaN()), "by one value")
		require.Empty(t, reconcileIndexValue(t, ctx, schema, tx, "Target", "id", int64(1)), "the number came after BEGIN")
		for _, values := range [][]interface{}{{math.NaN(), "a"}, {math.NaN()}} {
			ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Target", []string{"id", "tag"}[:len(values)], values)
			require.NoError(t, err)
			require.True(t, complete)
			require.Empty(t, ids, "by the hash of %d values", len(values))
		}
	})

	t.Run("fallback_error_propagates", func(t *testing.T) {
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
		require.Positive(t, requireCancelledLookups(t, ctx, func(ctx context.Context) ([]NodeID, bool, error) {
			return tx.ReconcileNodeIndexCandidates(ctx, nil, "Target", []string{"id"}, []interface{}{math.NaN()})
		}, nil))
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
