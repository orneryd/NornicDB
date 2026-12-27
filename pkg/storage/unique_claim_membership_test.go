package storage

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUniquenessLookupUsesCurrentCanonicalPosting(t *testing.T) {
	schema := NewSchemaManager()
	require.NoError(t, schema.AddUniqueConstraint("doc_id", "Doc", "id"))
	idx, ok := schema.ConstraintPropertyIndex("doc_id")
	require.True(t, ok)
	ctx := t.Context()
	const owner NodeID = "test:owner"
	check := func(value interface{}, found, complete bool) {
		t.Helper()
		holder, actualFound, exists, actualComplete, err := schema.LookupUniqueConstraintValue(ctx, "Doc", "id", value)
		require.NoError(t, err)
		require.True(t, exists)
		require.Equal(t, found, actualFound)
		require.Equal(t, complete, actualComplete)
		if found {
			require.Equal(t, owner, holder)
		}
	}
	check(int64(7), false, false)
	require.NoError(t, idx.IndexNode(ctx, owner, map[string]interface{}{"id": int64(7)}))
	idx.markFilled()
	check(float64(7), true, true)
	require.NoError(t, idx.ReplaceNode(ctx, owner, map[string]interface{}{"id": int64(7)}, map[string]interface{}{"id": float64(7)}))
	check(int64(7), true, true)
	require.NoError(t, schema.PropertyIndexDelete("Doc", "id", owner, int64(7)))
	check(int64(7), false, false)
	require.NoError(t, idx.IndexNode(ctx, owner, map[string]interface{}{"id": math.NaN()}))
	check(math.NaN(), false, true)
}
