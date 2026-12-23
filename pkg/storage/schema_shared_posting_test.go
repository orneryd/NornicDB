package storage

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkSharedPostingReplace(b *testing.B) {
	for _, count := range []int{8, 2000, 64000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			idx := &CompositeIndex{Label: "Doc", Properties: []string{"kind"}}
			value := map[string]any{"kind": "same"}
			ids := make([]NodeID, count)
			for i := range ids {
				ids[i] = NodeID("doc:" + strconv.Itoa(i))
			}
			idx.values = map[any][]NodeID{"same": ids}
			require.NoError(b, idx.ReplaceNode(b.Context(), ids[0], value, value))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := idx.ReplaceNode(b.Context(), ids[count-1-i%min(count, 2000)], value, value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestSharedPostingMaintainsOrderAndRepairsGaps(t *testing.T) {
	ctx := t.Context()
	idx := &CompositeIndex{Label: "Doc", Properties: []string{"kind"}}
	common := map[string]any{"kind": "same"}
	other := map[string]any{"kind": "other"}
	ids := make([]NodeID, 256)
	for i := range ids {
		ids[i] = NodeID("doc:" + strconv.Itoa(i))
		require.NoError(t, idx.ReplaceNode(ctx, ids[i], nil, common))
	}
	lookup := func(value string) []NodeID {
		t.Helper()
		return checkedIndexRead[[]NodeID](t)(idx.LookupFull(ctx, value))
	}
	require.Len(t, idx.sharedValues["same"], len(ids))
	for i := len(ids) - 1; i >= 0; i-- {
		require.NoError(t, idx.ReplaceNode(ctx, ids[i], common, common))
	}
	require.Equal(t, ids, lookup("same"))
	// An unchanged key isn't proof that the index already contains the ID.
	idx.RemoveNode(ids[0], common)
	require.Equal(t, ids[1:], lookup("same"))
	require.NoError(t, idx.ReplaceNode(ctx, ids[0], common, common))
	require.Equal(t, append(ids[1:len(ids):len(ids)], ids[0]), lookup("same"))
	require.NoError(t, idx.ReplaceNode(ctx, ids[0], common, other))
	require.Equal(t, ids[1:], lookup("same"))
	require.Equal(t, []NodeID{ids[0]}, lookup("other"))
	for _, id := range ids[1:] {
		idx.RemoveNode(id, common)
	}
	require.Empty(t, lookup("same"))
	require.Empty(t, idx.sharedValues)
	require.NoError(t, idx.ReplaceNode(ctx, ids[0], other, common))
	require.Equal(t, []NodeID{ids[0]}, lookup("same"))
}

func TestSharedPostingRebuildDropsMembership(t *testing.T) {
	engine := newTestEngine(t)
	schema := engine.GetSchema()
	require.NoError(t, schema.AddPropertyIndex("common", "Doc", []string{"kind"}))
	idx := schema.GetCompositeIndexesForLabel("Doc")[0]
	value := map[string]any{"kind": "same"}
	for i := range 2 * sharedPostingThreshold {
		require.NoError(t, idx.ReplaceNode(t.Context(), NodeID("test:"+strconv.Itoa(i)), nil, value))
	}
	require.NotEmpty(t, idx.sharedValues)
	require.NoError(t, engine.rebuildUniqueConstraintValues("test", schema))
	require.Empty(t, idx.sharedValues)
	require.NoError(t, idx.ReplaceNode(t.Context(), "test:1", value, value))
	require.Equal(t, []NodeID{"test:1"}, checkedIndexRead[[]NodeID](t)(idx.LookupFull(t.Context(), "same")))
}

// Measure the one-time cost of indexing an existing large posting.
func BenchmarkSharedPostingPromotion(b *testing.B) {
	ids := make([]NodeID, 64000)
	for i := range ids {
		ids[i] = NodeID("doc:" + strconv.Itoa(i))
	}
	value := map[string]any{"kind": "same"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := &CompositeIndex{Label: "Doc", Properties: []string{"kind"}, values: map[any][]NodeID{"same": ids}}
		if err := idx.ReplaceNode(b.Context(), ids[0], value, value); err != nil {
			b.Fatal(err)
		}
	}
}
