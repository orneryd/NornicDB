package search

import (
	"fmt"
	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"math/rand"
	"slices"
	"strings"
	"testing"
)

// A change of one property analyzes that property only, whatever the script of the
// others, and a property that takes another's text is not that other property.
func TestLiveWriteAnalyzesOnlyChangedProperties(t *testing.T) {
	var analyzed []string
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"title", "body"})
	index := s.fulltext().(*FulltextIndexV2)
	write := func(title, body string, want ...string) {
		t.Helper()
		analyzed = nil
		index.analyzer = newTextAnalyzer(AnalyzerFingerprint{}, func(word string) string { // one that has met no word yet
			if !slices.Contains(analyzed, word) { // the garbage collector may take what is remembered
				analyzed = append(analyzed, word)
			}
			return word
		}, false)
		n := &storage.Node{ID: "doc", Properties: map[string]any{"title": title, "body": body}}
		require.NoError(t, s.IndexNode(n))
		require.Equal(t, want, analyzed)
		fresh := NewFulltextIndexV2WithAnalyzer(nil)
		fresh.IndexFields("doc", s.extractSearchableText(n), s.searchableFieldTexts(n, s.FulltextProperties()))
		expected, _ := fresh.FieldProvenance("doc")
		got, _ := index.FieldProvenance("doc")
		require.Equal(t, expected, got)
		require.Equal(t, livePostings(fresh), livePostings(index))
	}
	write("a a б", "б c c", "a", "б", "c")
	write("a a б", "б c c")
	write("a б б", "б c c", "a", "б")
	write("б c c", "a б б", "б", "c", "a")
}

// BenchmarkLiveBM25FieldSharing writes eight independently named fields. A
// replacement changes either one or seven of their vocabularies. Fresh mode
// removes the document between writes and measures a cold provenance install.
func BenchmarkLiveBM25FieldSharing(b *testing.B) {
	for _, tc := range []struct {
		name    string
		changed int
		fresh   bool
	}{{"one_changed", 1, false}, {"seven_changed", 7, false}, {"fresh", 8, true}} {
		b.Run(tc.name, func(b *testing.B) {
			e := testfixture.Own(b, testfixture.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			s := NewService(e, 2, nil)
			b.Cleanup(func() { require.NoError(b, s.Close()) })
			s.SetIndexFlags(true, false)
			names := make([]string, 8)
			nodes := [2]*storage.Node{{ID: "doc", Properties: map[string]any{}}, {ID: "doc", Properties: map[string]any{}}}
			for field := range names {
				names[field] = fmt.Sprintf("field%d", field)
				for arm, node := range nodes {
					prefix := 0
					if field < tc.changed {
						prefix = arm
					}
					tokens := make([]string, 512)
					for i := range tokens {
						tokens[i] = fmt.Sprintf("t%d%d%03d", prefix, field, i%383)
					}
					rand.New(rand.NewSource(100+int64(field))).Shuffle(len(tokens), func(i, j int) { tokens[i], tokens[j] = tokens[j], tokens[i] })
					node.Properties[names[field]] = strings.Join(tokens, " ")
				}
			}
			s.SetFulltextProperties(names)
			require.NoError(b, s.IndexNode(nodes[0]))
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				i++
				if tc.fresh {
					if err := s.RemoveNode("doc"); err != nil {
						b.Fatal(err)
					}
				}
				if err := s.IndexNode(nodes[i%2]); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

type retainedFulltextTerms struct{ terms []string }

func (a retainedFulltextTerms) Analyze(string) []string { return a.terms }
func (a retainedFulltextTerms) Fingerprint() AnalyzerFingerprint {
	return DefaultTextAnalyzer().Fingerprint()
}

func TestIndexLeavesTheTermsOfACustomAnalyzer(t *testing.T) {
	source := strings.Repeat("abc", 5)
	custom := retainedFulltextTerms{[]string{source[1:], source[:8], source[1:]}}
	index := NewFulltextIndexV2WithAnalyzer(custom)
	index.IndexFields("doc", "body", []FulltextField{{"field", "body"}})
	words, found := index.FieldProvenance("doc")
	require.True(t, found)
	require.Equal(t, []FieldTermFrequency{{source[:8], 1}, {source[1:], 2}}, words[0].Terms)
	require.Equal(t, []string{source[1:], source[:8], source[1:]}, custom.terms)
}
