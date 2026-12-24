package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Repair uses the index's ordinary equality contract, including cross-kind
// numeric equality, exact large integers and isolation from string keys.
func TestIndexRepairKeyDeltaPreservesCanonicalValueEquality(t *testing.T) {
	for _, tc := range []struct {
		name          string
		stored, query interface{}
		match         bool
	}{
		{"integer_float", int64(7), float64(7), true},
		{"float_integer", float64(7), int64(7), true},
		{"large_integer", int64(9007199254740993), int64(9007199254740993), true},
		{"string_stays_string", "7", int64(7), false},
		{"boolean", true, true, true},
		{"list_numeric", []interface{}{int64(1), int64(2)}, []interface{}{float64(1), float64(2)}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			engine, schema := newIndexDeltaEngine(t)
			_, err := engine.CreateNode(ctx, &Node{ID: "pd:value", Labels: []string{"Target"}, Properties: map[string]interface{}{"id": tc.stored}})
			require.NoError(t, err)
			schema.MarkPropertyIndexesFilled()
			tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			require.NoError(t, tx.SetNamespace("pd"))
			before, err := engine.GetNode(ctx, "pd:value")
			require.NoError(t, err)
			after := copyNode(before)
			after.Properties["id"] = "peer-new-key"
			require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
			for i := 0; i < 3; i++ {
				incoming, available, err := schema.PropertyIndexLookupAvailable(ctx, "Target", "id", tc.query)
				require.NoError(t, err)
				require.True(t, available)
				repaired, complete, err := tx.ReconcileNodeIndexCandidates(ctx, incoming, "Target", []string{"id"}, []interface{}{tc.query})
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
