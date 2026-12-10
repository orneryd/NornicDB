package search

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestLiveBM25FieldCountsMatchDocumentAnalysis(t *testing.T) {
	service := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetFulltextProperties([]string{"public", "private"})
	index := service.fulltext().(*FulltextIndexV2)
	oracle := NewFulltextIndexV2WithAnalyzer(nil)
	for _, tc := range []struct {
		body   string
		merged bool
	}{
		{strings.Repeat("A b! ", 400), true},
		{strings.Repeat("A ", 65537), true},
		{strings.Repeat(". ", 800), true},
		{strings.Repeat("ßİⅠ ", 300), false},
		{"small", false},
	} {
		node := &storage.Node{ID: "doc", Properties: map[string]any{"public": tc.body, "private": "hidden A shared"}}
		text := service.extractSearchableText(node)
		prepared := nodeFulltext{text: text}
		require.Equal(t, tc.merged, len(text) >= 1024 && prepared.prepareFieldCounts(service, node, index))
		if tc.merged {
			got := map[string]int{}
			for k, v := range prepared.counts {
				got[k] = v
			}
			want := DefaultTextAnalyzer().Analyze(text)
			require.Equal(t, len(want), prepared.fieldTermCount)
			require.Equal(t, termFrequencies(want), got)
			seen := 0
			for range prepared.counts {
				seen++
				break
			}
			require.Equal(t, 1, seen)
		}
		require.NoError(t, service.IndexNode(node))
		oracle.IndexFields("doc", text, service.searchableFieldTexts(node, service.FulltextProperties()))
		a, aok := index.FieldProvenance("doc")
		b, bok := oracle.FieldProvenance("doc")
		require.Equal(t, bok, aok)
		require.Equal(t, b, a)
		require.Equal(t, oracle.docLengths, index.docLengths)
		require.Equal(t, oracle.termIndex, index.termIndex)
		for _, term := range []string{"a", "hidden", "b", "shared"} {
			require.Equal(t, oracle.Search(term, 5), index.Search(term, 5))
		}
	}
}

func TestLargeFieldCountUpdatesPreserveVisibleRanks(t *testing.T) {
	visible := newFineGrainedKeywordNodeCorpus(t, false)
	hidden := newFineGrainedKeywordNodeCorpus(t, true)
	for _, c := range []*fineGrainedKeywordNodeCorpus{visible, hidden} {
		n, err := c.service.engine.GetNode(t.Context(), "one")
		require.NoError(t, err)
		n.Properties["content"] = strings.Repeat("albatross harbor ", 500)
		if c == hidden {
			n.Properties["draft"] = strings.Repeat("secret albatross ", 750)
		}
		require.NoError(t, c.service.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
		require.NoError(t, c.service.IndexNode(n))
	}
	options := &SearchOptions{Limit: 10}
	plain, err := visible.service.Search(t.Context(), "albatross", nil, options)
	require.NoError(t, err)
	got, err := hidden.service.Search(auth.WithFineGrainedRequest(t.Context(), &hidden.reader), "albatross", nil, options)
	require.NoError(t, err)
	require.Len(t, got.Results, 3)
	require.Equal(t, orderedIDs(plain.Results), orderedIDs(got.Results))
	require.Equal(t, keywordScores(plain.Results), keywordScores(got.Results))
}
