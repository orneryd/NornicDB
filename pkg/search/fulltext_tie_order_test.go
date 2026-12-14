package search

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestFulltextPhraseLimitUsesDocumentIDForTies(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	for i := 59; i >= 0; i-- {
		index.Index(fmt.Sprintf("doc-%03d", i), "orbit report", nil, nil, false)
	}
	index.Index("aaa", "later orbit report", nil, nil, false)
	want := make([]indexResult, 20)
	for i := range want {
		want[i] = indexResult{ID: fmt.Sprintf("doc-%03d", i), Score: 1}
	}
	for range 5 {
		require.Equal(t, want, index.PhraseSearch("Orbit Report", 20))
	}
	all := index.PhraseSearch("orbit report", 100)
	require.Len(t, all, 61)
	require.Equal(t, "aaa", all[60].ID)
	require.Less(t, all[60].Score, all[59].Score)
}

func TestFulltextRebuiltPlansPreserveScoresAndTopHit(t *testing.T) {
	// Permuting these frequencies preserves the exact sum, but changing
	// the order of float64 additions can change which document leads.
	f := NewFulltextIndexV2WithAnalyzer(nil)
	add := func(id, text string) { f.IndexFields(id, text, []FulltextField{{Name: "text", Text: text}}) }
	add("doc-x", strings.Repeat("kappa ", 2)+strings.Repeat("sigma ", 3)+strings.Repeat("omega ", 9))
	add("doc-y", strings.Repeat("kappa ", 9)+strings.Repeat("sigma ", 3)+strings.Repeat("omega ", 2))
	for i := range 10 {
		add(fmt.Sprintf("filler-%02d", i), "plain filler text item")
	}
	visible := &visibleFieldCorpus{index: f, version: f.version, docCount: f.docCount, totalLength: f.totalDocLength, masks: make([]uint64, f.docCount)}
	for i := range visible.masks {
		visible.masks[i] = 1
	}
	const query = "kappa sigma omega"
	long := query + strings.Repeat(" zzunknownpadding", 16)
	want := f.Search(query, 2)
	require.Len(t, want, 2)
	for _, tc := range []struct {
		name   string
		search func(string, int) []indexResult
	}{
		{"public", f.Search},
		{"filtered", func(q string, n int) []indexResult { return f.SearchAllowed(q, n, func(string) bool { return true }) }},
		{"visible", visibleBM25Index{visible}.Search},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 50 {
				require.Equal(t, want, tc.search(long, 2))
				require.Equal(t, want[:1], tc.search(long, 1))
			}
		})
	}
}

func TestFulltextPrefixWeightsRespectFieldVisibility(t *testing.T) {
	f := NewFulltextIndexV2WithAnalyzer(nil)
	f.maxPrefixExpansions = 1
	f.minPrefixLength = 3
	f.IndexFields("doc", "alphabet alpine", []FulltextField{
		{Name: "hidden", Text: "alphabet"},
		{Name: "public", Text: "alpine"},
	})
	// The hidden first candidate must not consume the one visible expansion.
	visible := visibleBM25Index{&visibleFieldCorpus{
		index: f, version: f.version, docCount: 1, totalLength: 1, masks: []uint64{2},
	}}
	require.Empty(t, visible.Search("alphabet", 1))
	exact := visible.Search("alpine", 1)
	require.Len(t, exact, 1)
	mixed := visible.Search("alp alpine alp", 1)
	require.Len(t, mixed, 1)
	require.InDelta(t, exact[0].Score*(1+2*bm25PrefixWeight), mixed[0].Score, 1e-12)
}
