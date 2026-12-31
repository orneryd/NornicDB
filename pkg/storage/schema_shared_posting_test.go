package storage

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
)

func BenchmarkSharedPostingReplace(b *testing.B) {
	withSharedPostingBenchmark(b, func(b *testing.B, idx *CompositeIndex, value map[string]any, ids []NodeID) {
		count := len(ids)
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

func withSharedPostingBenchmark(b *testing.B, run func(*testing.B, *CompositeIndex, map[string]any, []NodeID)) {
	for _, count := range []int{8, 2000, 64000} {
		b.Run(strconv.Itoa(count), func(b *testing.B) {
			idx := &CompositeIndex{Label: "Doc", Properties: []string{"kind"}}
			value := map[string]any{"kind": "same"}
			ids := make([]NodeID, count)
			for i := range ids {
				ids[i] = NodeID("doc:" + strconv.Itoa(i))
			}
			run(b, idx, value, ids)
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
	positions := idx.sharedValues["same"]
	require.NotEmpty(t, positions)
	for i, id := range ids {
		slot, found := positions.find(idx.values["same"], id)
		require.Equal(t, i, found)
		require.Equal(t, uint32(i+1), positions.slots[slot])
	}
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

// A large posting may retain compact offsets for membership, while its ordered
// IDs remain the only copies of node identities.
func TestSharedPostingKeepsOneOrderedNodeIdentity(t *testing.T) {
	ctx := t.Context()
	index := &CompositeIndex{Label: "Doc", Properties: []string{"kind"}}
	properties := map[string]any{"kind": "same"}
	const count = 4096
	ids := make([]NodeID, count)
	for i := range ids {
		ids[i] = NodeID("doc:" + strconv.Itoa(i))
		require.NoError(t, index.IndexNode(ctx, ids[i], properties))
	}
	positions := index.sharedValues["same"]
	require.NotNil(t, positions)
	require.LessOrEqual(t, cap(positions.slots)*4, count*8)
	// Move every fourth member to the end without changing the visible value.
	// Repeat enough times to exhaust the append-ordinal space and rebuild it.
	const rounds = 5
	want := make([]NodeID, 0, count)
	for i, id := range ids {
		if i%4 != 0 {
			want = append(want, id)
		}
	}
	for i := 0; i < len(ids); i += 4 {
		want = append(want, ids[i])
	}
	for range rounds {
		for i := 0; i < len(ids); i += 4 {
			index.RemoveNode(ids[i], properties)
		}
		for _, id := range ids {
			require.NoError(t, index.IndexNode(ctx, id, properties))
		}
		require.Equal(t, want, checkedIndexRead[[]NodeID](t)(index.LookupFull(ctx, "same")))
	}
	require.Same(t, positions, index.sharedValues["same"], "exhausted ordinals should rebuild without replacing the large table")
	require.Less(t, int(positions.lastOrdinal), count+rounds*count/4)
	require.LessOrEqual(t, cap(positions.slots)*4+cap(positions.deletedWords)*8+cap(positions.deletedTree)*4, count*9)
}

func BenchmarkSharedPostingRemoveAndReinsert(b *testing.B) {
	withSharedPostingBenchmark(b, func(b *testing.B, idx *CompositeIndex, value map[string]any, ids []NodeID) {
		count := len(ids)
		for _, id := range ids {
			require.NoError(b, idx.IndexNode(b.Context(), id, value))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			id := ids[i%count]
			idx.RemoveNode(id, value)
			if err := idx.IndexNode(b.Context(), id, value); err != nil {
				b.Fatal(err)
			}
		}
	})
}
