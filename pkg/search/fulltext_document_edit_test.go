package search

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestFulltextDocumentEditRoundTripAndPromotion(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	old := strings.Repeat("a é\xff", 900)
	for i := range 200 {
		a := r.Intn(len(old) + 1)
		b := a + r.Intn(len(old)-a+1)
		p := []string{old[:a], "", string([]byte{byte(i)}), old[b:]}
		want := strings.Join(p, " ")
		v := composeBM25Text(old, p)
		require.Equal(t, want, v.flat())
		require.Equal(t, len(want), v.size())
		for range 6 {
			x := r.Intn(len(want) + 1)
			y := x + r.Intn(len(want)-x+1)
			require.True(t, v.matches(x, want[x:y]))
		}
		require.True(t, v.equal(bm25TextView{base: want}))
		require.False(t, v.matches(-1, ""))
		require.False(t, v.matches(v.size()+1, ""))
	}
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetIndexFlags(true, false)
	s.SetFulltextProperties([]string{"left", "mid", "right"})
	f := s.fulltext().(*FulltextIndexV2)
	apply := func(x string) {
		t.Helper()
		require.NoError(t, s.IndexNode(&storage.Node{ID: "d", Properties: map[string]any{"left": strings.Repeat("aa ", 1000), "mid": x, "right": strings.Repeat(" bb", 1000)}}))
	}
	apply("first")
	base := f.documents["d"]
	require.NotEmpty(t, base)
	for _, word := range []string{"second", "third", "fourth"} {
		apply(word)
		require.NotNil(t, f.edits["d"])
		v := f.edits["d"].view()
		require.True(t, v.patched())
		require.Equal(t, base, v.base)
		require.Contains(t, v.flat(), word)
	}
	flat, ok := f.GetDocument("d")
	require.True(t, ok)
	v := f.edits["d"].view()
	require.False(t, v.patched())
	require.Equal(t, flat, v.base)
	require.True(t, testing.AllocsPerRun(40, func() { f.GetDocument("d") }) == 0)
	f.Clear()
	require.Empty(t, f.edits)
}

func TestFulltextDocumentEditBoundsSupersededBytes(t *testing.T) {
	prefix := strings.Repeat("a", 16384)
	suffix := strings.Repeat("b", 16384)
	for _, retired := range []int{4096, 4097, 8192} {
		before := prefix + strings.Repeat("x", retired) + suffix
		now := []string{prefix, "ok", suffix}
		v := composeBM25Text(before, now)
		require.Equal(t, strings.Join(now, " "), v.flat())
		if retired > 4096 {
			require.False(t, v.patched(), "superseded backing retained: %d", retired)
		}
	}
}
