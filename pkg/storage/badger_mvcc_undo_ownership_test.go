package storage

import (
	"bytes"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

// A caller copier may produce a representation unequal to its input. The
// old and next maps below share this value, so comparing before copying would
// silently omit the prior state that the baseline restored.
type undoCopiedProperty struct{ Value int }

func (v undoCopiedProperty) CallerCopy() any { return undoCopiedProperty{Value: v.Value + 1} }

func TestMVCCUndoPropertyCopyShapes(t *testing.T) {
	oldValues := map[string]any{
		"sameints": []int64{1, 2}, "samestrings": []string{"one", "two"},
		"wasnil": []int64(nil), "wasempty": []string{}, "removednil": []string(nil),
		"ints": []int64{5, 6}, "strings": []string{"kept"}, "custom": undoCopiedProperty{8},
		"nested": []any{map[string]any{"values": []int64{7}}},
		"nan":    []float64{math.NaN()}, "removed": int64(11),
	}
	nextValues := map[string]any{
		"sameints": []int64{1, 2}, "samestrings": []string{"one", "two"},
		"wasnil": []int64{}, "wasempty": []string(nil), "ints": []int64{5, 9},
		"strings": []string{"new"}, "custom": oldValues["custom"], "nan": oldValues["nan"],
		"zadded": true, "aadded": 1,
	}
	oldNode := &Node{ID: "test:n", Labels: []string{"A"}, Properties: oldValues, ChunkEmbeddings: [][]float32{{0.5}}, EmbedMeta: map[string]any{"p": []string{"original"}}}
	oldEdge := &Edge{ID: "test:e", Type: "LINK", Database: "test", StartNode: "test:n", EndNode: "test:m", Properties: oldValues}
	version := MVCCVersion{CommitSequence: 9}
	n := newMVCCNodeUndo(oldNode, &Node{Properties: nextValues}, version)
	e := newMVCCEdgeUndo(oldEdge, &Edge{Properties: nextValues}, version)
	oldValues["ints"].([]int64)[0] = 77
	oldValues["strings"].([]string)[0] = "mutated"
	oldValues["nested"].([]any)[0].(map[string]any)["values"].([]int64)[0] = 42
	oldNode.Labels[0] = "Changed"
	oldNode.EmbedMeta["p"].([]string)[0] = "changed"
	require.Nil(t, n.Meta.Properties)
	require.Nil(t, e.Meta.Properties)
	require.Nil(t, n.Meta.ChunkEmbeddings)
	require.Equal(t, []string{"A"}, n.Meta.Labels)
	require.Equal(t, []string{"original"}, n.Meta.EmbedMeta["p"])
	require.Equal(t, "LINK", e.Meta.Type)
	require.Equal(t, "test", e.Meta.Database)
	require.Equal(t, version, n.Next)
	require.Equal(t, version, e.Next)
	require.Equal(t, []string{"aadded", "zadded"}, n.Remove)
	require.Equal(t, n.Remove, e.Remove)
	for _, restore := range []map[string]any{n.Restore, e.Restore} {
		require.NotContains(t, restore, "sameints")
		require.NotContains(t, restore, "samestrings")
		require.Equal(t, []int64(nil), restore["wasnil"])
		require.Equal(t, []string{}, restore["wasempty"])
		require.Contains(t, restore, "removednil")
		require.Equal(t, []string(nil), restore["removednil"])
		require.Equal(t, []int64{5, 6}, restore["ints"])
		require.Equal(t, []string{"kept"}, restore["strings"])
		require.Equal(t, undoCopiedProperty{9}, restore["custom"])
		require.Equal(t, []any{map[string]any{"values": []int64{7}}}, restore["nested"])
		require.True(t, math.IsNaN(restore["nan"].([]float64)[0]))
		require.Equal(t, int64(11), restore["removed"])
	}
}

func TestMVCCUndoUnchangedSliceAllocations(t *testing.T) {
	before := &Node{Properties: map[string]any{"blob": make([]byte, 4<<20), "ints": make([]int64, 16<<10), "strings": make([]string, 16<<10), "revision": int64(1)}}
	after := copyNode(before)
	after.Properties["revision"] = int64(2)
	oldEdge, newEdge := &Edge{Properties: before.Properties}, &Edge{Properties: after.Properties}
	version := MVCCVersion{CommitSequence: 2}
	for _, tc := range []struct {
		name    string
		restore func() map[string]any
	}{
		{"node", func() map[string]any { return newMVCCNodeUndo(before, after, version).Restore }},
		{"edge", func() map[string]any { return newMVCCEdgeUndo(oldEdge, newEdge, version).Restore }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			measured := testing.Benchmark(func(b *testing.B) {
				for b.Loop() {
					restore := tc.restore()
					if len(restore) != 1 || restore["revision"] != int64(1) {
						b.Fatal("expected only the previous revision")
					}
				}
			})
			require.Less(t, measured.AllocedBytesPerOp(), int64(16<<10))
		})
	}
}

func TestMVCCUndoOwnsOnlyChangedProperties(t *testing.T) {
	big := make([]byte, 256)
	other := bytes.Clone(big)
	for _, edge := range []bool{false, true} {
		changed := []byte{1, 2}
		old := map[string]any{"kept": big, "changed": changed, "removed": []string{"old"}}
		next := map[string]any{"kept": other, "changed": []byte{9}, "added": "new"}
		var restore map[string]any
		var remove []string

		if edge {
			u := newMVCCEdgeUndo(&Edge{Properties: old}, &Edge{Properties: next}, MVCCVersion{})
			restore, remove = u.Restore, u.Remove
		} else {
			u := newMVCCNodeUndo(&Node{Properties: old}, &Node{Properties: next}, MVCCVersion{})
			restore, remove = u.Restore, u.Remove
		}

		changed[0] = 99
		old["removed"].([]string)[0] = "mutated"
		if len(restore) != 2 || !bytes.Equal(restore["changed"].([]byte), []byte{1, 2}) || restore["removed"].([]string)[0] != "old" || len(remove) != 1 || remove[0] != "added" {
			t.Fatalf("incorrect undo for edge=%v", edge)
		}

	}
}
