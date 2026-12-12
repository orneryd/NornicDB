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
		prepared := nodeFulltext{text: bm25TextView{base: text}}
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

// A live update can preserve the searchable document while changing which
// field owns its terms. Compare the resulting index to a fresh build.
func TestLiveFieldOwnershipMatchesFreshIndex(t *testing.T) {
	svc := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"first", "last"})
	idx := svc.fulltext().(*FulltextIndexV2)
	for _, prefix := range []string{"short", strings.Repeat("large ", 300)} {
		node := &storage.Node{ID: "doc", Properties: map[string]any{"first": prefix + " middle", "last": "end"}}
		require.NoError(t, svc.IndexNode(node))
		before := svc.extractSearchableText(node)
		node.Properties = map[string]any{"first": prefix, "last": "middle end"}
		require.Equal(t, before, svc.extractSearchableText(node))
		require.NoError(t, svc.IndexNode(node))
		oracle := NewFulltextIndexV2WithAnalyzer(nil)
		oracle.IndexFields("doc", before, svc.searchableFieldTexts(node, svc.FulltextProperties()))
		want, ok := oracle.FieldProvenance("doc")
		require.True(t, ok)
		got, ok := idx.FieldProvenance("doc")
		require.True(t, ok)
		require.Equal(t, want, got)
	}
}

func TestLiveFieldOwnershipFollowsReadableProperty(t *testing.T) {
	c := newFineGrainedKeywordNodeCorpus(t, true)
	c.service.SetFulltextProperties([]string{"content", "draft"})
	n, err := c.service.engine.GetNode(t.Context(), "one")
	require.NoError(t, err)
	for _, fields := range []struct {
		content, draft string
		visible        bool
	}{
		{"harbor meadow", "garden", true}, {"harbor", "meadow garden", false}, {"harbor meadow", "garden", true},
	} {
		n.Properties["content"], n.Properties["draft"] = fields.content, fields.draft
		require.NoError(t, c.service.engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
		require.NoError(t, c.service.IndexNode(n))
		got, err := c.service.Search(auth.WithFineGrainedRequest(t.Context(), &c.reader), "meadow", nil, &SearchOptions{Limit: 10})
		require.NoError(t, err)
		if fields.visible {
			require.Equal(t, []string{"one"}, orderedIDs(got.Results))
		} else {
			require.Empty(t, got.Results)
		}
	}
}

func TestBuildIndexesReplacesPriorFieldCheckpoint(t *testing.T) {
	engine := newNamespacedMemoryEngine(t)
	node := &storage.Node{ID: "doc", Properties: map[string]any{"first": "alpha", "last": "beta"}}
	_, err := engine.CreateNode(t.Context(), node)
	require.NoError(t, err)
	snapshot := indexFieldsCheckpoint()
	snapshot.Version = "2.3.0"
	path := writeIndexFieldsCheckpoint(t, snapshot)
	svc := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.SetFulltextProperties([]string{"first", "last"})
	svc.SetIndexFlags(true, false)
	svc.SetPersistenceEnabled(true)
	svc.SetFulltextIndexPath(path)
	require.NoError(t, svc.BuildIndexes(t.Context()))
	got := requireProvenanceFieldNames(t, svc.fulltext().(*FulltextIndexV2), "doc", "\x01property:first", "\x01property:last")
	require.Equal(t, []FieldTermFrequency{{Term: "alpha", Frequency: 1}}, got[0].Terms)
	require.Equal(t, []FieldTermFrequency{{Term: "beta", Frequency: 1}}, got[1].Terms)
}
