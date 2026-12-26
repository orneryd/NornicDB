package util

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const keptMiB = 1 << 20

func (e *sizedTestEntity) row() []any { return []any{e, e.properties["v"]} }

// What rows share counts once, whichever way they hold it, and goes with its
// last holder.
func TestKeptValuesCountSharedOnce(t *testing.T) {
	text := strings.Repeat("x", keptMiB)
	entity := &sizedTestEntity{properties: map[string]any{"v": text}}
	var kept KeptValues
	first, second := kept.Rows(), kept.Rows()
	for range 4 {
		first.Keep([]any{entity}, 0)
	}
	require.InDelta(t, keptMiB, kept.Bytes(), 2000)
	first.Keep([]any{text, []any{entity}, map[string]any{"item": entity}}, 0)
	second.Keep(entity.row(), 0)
	require.InDelta(t, keptMiB, kept.Bytes(), 3000)
	first.Release()
	require.InDelta(t, keptMiB, kept.Bytes(), 1000, "the second set still holds the entity")
	first.Release()
	second.Release()
	require.Zero(t, kept.Bytes())
	require.Empty(t, kept.shares)

	// A part outlives the value it was first seen in.
	first.Keep([]any{entity}, 0)
	second.Keep([]any{text}, 0)
	first.Release()
	require.InDelta(t, keptMiB, kept.Bytes(), 1000)
	second.Release()
	require.Zero(t, kept.Bytes())

	// Equal values that are not shared count each.
	first.Keep([]any{strings.Clone(text), strings.Clone(text)}, 0)
	require.InDelta(t, 2*keptMiB, kept.Bytes(), 1000)
}

type (
	keptTestMap  map[string]any
	keptTestList []keptTestMap
)

// No form of a value counts as a mere reference.
func TestKeptValuesSizeEveryForm(t *testing.T) {
	properties := map[string]any{"v": strings.Repeat("x", keptMiB)}
	entity := sizedTestEntity{properties: properties}
	for _, value := range []any{&entity, entity, []*sizedTestEntity{&entity}, []sizedTestEntity{entity}, keptTestMap(properties),
		keptTestList{properties}, []map[string]any{properties}, make([]int32, keptMiB/4), make([]float64, keptMiB/8), make([]byte, keptMiB)} {
		var kept KeptValues
		rows := kept.Rows()
		rows.Keep([]any{value}, 0)
		require.InDelta(t, keptMiB, kept.Bytes(), 1000, "%T", value)
		rows.Release()
		require.Zero(t, kept.Bytes(), "%T", value)
	}
}

// Rows of numbers and short texts are sized without an allocation.
func TestKeptValuesOfSmallRowsAllocateNothing(t *testing.T) {
	var kept KeptValues
	rows, row := kept.Rows(), []any{int64(1), "a name", 2.5, true, nil}
	require.Zero(t, testing.AllocsPerRun(100, func() { rows.Keep(row, 0) }))
}

func BenchmarkKeptValues(b *testing.B) {
	entity := &sizedTestEntity{properties: map[string]any{"v": strings.Repeat("x", 1000), "k": int64(1)}}
	for name, row := range map[string][]any{"scalars": {int64(1), "a name", 2.5}, "entity": {entity}} {
		b.Run(name, func(b *testing.B) {
			var kept KeptValues
			rows := kept.Rows()
			b.ReportAllocs()
			for range b.N {
				rows.Keep(row, 0)
			}
		})
	}
}
