package search

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestVerifiedPrefixFieldsMatchFreshDocument(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"first", "middle", "last"})
	idx := s.fulltext().(*FulltextIndexV2)
	a := strings.Repeat("Alpha beta ", 1200)
	cases := [][3]string{
		{a, "secret share", "tail"},
		{a, "changed", "tail"},
		{a + " changed", "", "tail"},
		{a, "first", "renamed"},
		{strings.Repeat("F ", 65536), "more", "overflow"},
		{strings.Repeat("F ", 65536), "new", "overflow"},
		{a + "İ", "Å", "ᵃ"},
		{a, "after unicode", "end"},
	}
	for _, vals := range cases {
		n := &storage.Node{ID: "doc", Properties: map[string]any{"first": vals[0], "middle": vals[1], "last": vals[2]}}
		require.NoError(t, s.IndexNode(n))
		want := NewFulltextIndexV2WithAnalyzer(nil)
		text := s.extractSearchableText(n)
		want.IndexFields("doc", text, s.searchableFieldTexts(n, s.FulltextProperties()))
		actual, ok := idx.FieldProvenance("doc")
		expected, found := want.FieldProvenance("doc")
		require.Equal(t, found, ok)
		require.Equal(t, expected, actual)
		for _, term := range []string{"alpha", "secret", "changed", "f", "å"} {
			require.Equal(t, want.Search(term, 4), idx.Search(term, 4))
		}
	}
}

func TestVerifiedSuffixAfterFieldInsertAndDelete(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"first", "middle", "private", "last"})
	index := s.fulltext().(*FulltextIndexV2)
	trailing := strings.Repeat(" Visible WORD!  ", 512)
	for _, properties := range []map[string]any{
		{"first": "old", "last": trailing},
		{"first": "new", "middle": "extra", "private": "secret", "last": trailing},
		{"first": "different", "private": "secret", "last": trailing},
		{"first": "different", "private": trailing, "last": "secret"},
		{"first": "İ", "private": "secret", "last": trailing},
		{"first": "new", "private": "secret", "last": strings.Repeat("word ", 65536)},
		{"first": "newer", "last": strings.Repeat("word ", 65536)},
	} {
		node := &storage.Node{ID: "doc", Properties: properties}
		require.NoError(t, s.IndexNode(node))
		oracle := NewFulltextIndexV2WithAnalyzer(nil)
		oracle.IndexFields("doc", s.extractSearchableText(node), s.searchableFieldTexts(node, s.FulltextProperties()))
		want, found := oracle.FieldProvenance("doc")
		got, ok := index.FieldProvenance("doc")
		require.Equal(t, found, ok)
		require.Equal(t, want, got)
		for _, word := range []string{"visible", "word", "secret", "extra"} {
			require.Equal(t, oracle.Search(word, 4), index.Search(word, 4))
		}
	}
}
