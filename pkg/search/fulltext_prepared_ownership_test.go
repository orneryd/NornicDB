package search

import (
	"fmt"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"slices"
	"strings"
	"testing"
)

func TestPreparedFulltextTermOwnership(t *testing.T) {
	fields := []FulltextField{{Name: "title", Text: "Z Å z"}, {Name: "body", Text: "b a b"}}
	text := fields[0].Text + " " + fields[1].Text
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	input := idx.analyze(text)
	old := slices.Clone(input)
	freq := termFrequencies(input)
	for range 2 {
		idx.IndexFieldsPrepared("doc", text, fields, input, freq)
		require.Equal(t, old, input)
		require.Equal(t, termFrequencies(old), freq)
		_, ok := idx.FieldProvenance("doc")
		require.True(t, ok)
	}
	expected, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	ranking := idx.Search("z b", 10)
	idx.indexFieldsPrepared("doc", text, fields, input, freq, true, bm25FieldDocument{})
	require.NotEqual(t, old, input)
	result, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	require.Equal(t, expected, result)
	require.Equal(t, ranking, idx.Search("z b", 10))
	wrong := []FulltextField{fields[0], {Name: "body", Text: "b b a"}}
	idx.indexFieldsPrepared("doc", text, wrong, slices.Clone(old), freq, true, bm25FieldDocument{})
	_, ok = idx.FieldProvenance("doc")
	require.False(t, ok)
	require.Equal(t, ranking, idx.Search("z b", 10))
	repeats := make([]string, 65540)
	for i := range repeats {
		repeats[i] = "again"
	}
	require.Equal(t, []bm25FieldFrequency{{Term: "again", Frequency: 65535}}, fieldTermFrequencies(repeats, true, bm25Terms{}, true).entries())
}

type retainedFulltextTerms struct{ terms []string }

func (a retainedFulltextTerms) Analyze(string) []string { return a.terms }
func (a retainedFulltextTerms) Fingerprint() AnalyzerFingerprint {
	return DefaultTextAnalyzer().Fingerprint()
}

func TestLiveFulltextKeepsCustomAnalyzerTerms(t *testing.T) {
	service := NewService(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), 3, nil)
	t.Cleanup(func() { _ = service.Close() })
	service.SetFulltextProperties([]string{"title", "body"})
	node := &storage.Node{ID: "doc", Properties: map[string]any{"title": "z a z", "body": "y b"}}
	require.NoError(t, service.IndexNode(node))
	idx := service.fulltext().(*FulltextIndexV2)
	original, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	custom := retainedFulltextTerms{[]string{"z", "a", "z", "y", "b"}}
	service.bm25Analyzer = custom
	node.ID = "other"
	require.NoError(t, service.IndexNode(node))
	require.Equal(t, []string{"z", "a", "z", "y", "b"}, custom.terms)
	got, ok := idx.FieldProvenance("other")
	require.True(t, ok)
	require.Equal(t, original, got)
}

func BenchmarkFulltextFieldTokenOwnership(b *testing.B) {
	for _, n := range []int{8, 4096} {
		src := make([]string, n)
		for i := range src {
			src[i] = fmt.Sprintf("term%03d", (n-i)%257)
		}
		text := strings.Join(src, " ")
		fields := []FulltextField{{Name: "body", Text: text}}
		for _, own := range []bool{false, true} {
			b.Run(fmt.Sprintf("n%d/owned%t", n, own), func(b *testing.B) {
				idx := NewFulltextIndexV2WithAnalyzer(nil)
				b.ReportAllocs()
				for b.Loop() {
					terms := idx.analyze(text)
					doc, ok := idx.composeFieldProvenance(fields, terms, own, bm25FieldDocument{})
					if !ok || int(doc.Fields[0].Length) != n {
						b.Fatal("incorrect provenance")
					}
				}
			})
		}
	}
}
