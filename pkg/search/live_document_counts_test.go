package search

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestLivePrivateDocumentCounts(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"title", "body"})
	n := &storage.Node{ID: "doc", Properties: map[string]any{"title": "z a z", "body": "Z b b Å"}}
	doc := nodeFulltext{index: true, text: bm25TextView{base: s.extractSearchableText(n)}}
	doc.prepare(s, n)
	require.Nil(t, doc.frequency, "service-owned tokens must not allocate a duplicate document frequency map")
	require.NoError(t, s.IndexNode(n))
	idx := s.fulltext().(*FulltextIndexV2)
	reference := NewFulltextIndexV2WithAnalyzer(nil)
	reference.IndexFields("doc", doc.text.flat(), s.searchableFieldTexts(n, s.FulltextProperties()))
	want, ok := reference.FieldProvenance("doc")
	require.True(t, ok)
	got, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	require.Equal(t, want, got)
	require.Equal(t, reference.Search("z a b å", 10), idx.Search("z a b å", 10))
	require.Zero(t, s.bm25MetadataBytes, "no limit asks for the size; TestLivePrivateDocumentCountsHonorsExactBudget has it")
}

func TestBudgetedWritesPrepareProvenanceOnlyAfterAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options ServiceOptions
	}{{"text", ServiceOptions{BM25MemoryMaxBytes: 1}}, {"vectors", ServiceOptions{VectorMemoryMaxBytes: 1}}, {"metadata", ServiceOptions{MetadataMemoryMaxBytes: 1}}} {
		t.Run(tc.name, func(t *testing.T) {
			s := NewService(newNamespacedMemoryEngine(t), 2, &tc.options)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			s.SetFulltextProperties([]string{"body"})
			n := &storage.Node{ID: "doc", Properties: map[string]any{"body": "z a a"}}
			doc := nodeFulltext{index: true, text: bm25TextView{base: s.extractSearchableText(n)}}
			doc.prepare(s, n)
			require.Nil(t, doc.sortedFor)
			require.Nil(t, doc.provenance)
			require.Equal(t, []string{"z", "a", "a"}, doc.terms)
			require.Equal(t, map[string]int{"z": 1, "a": 2}, doc.frequency)
		})
	}
}

func TestLivePrivateDocumentCountsHonorsExactBudget(t *testing.T) {
	const metadata = 3 + 16 + len("zabå") + 4*8
	s := NewService(newNamespacedMemoryEngine(t), 2, &ServiceOptions{MetadataMemoryMaxBytes: int64(metadata)})
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetIndexFlags(true, false)
	s.SetFulltextProperties([]string{"title", "body"})
	n := &storage.Node{ID: "doc", Properties: map[string]any{"title": "z a z", "body": "Z b b Å"}}
	require.NoError(t, s.IndexNode(n))
	require.EqualValues(t, metadata, s.bm25MetadataBytes)
	idx := s.fulltext().(*FulltextIndexV2)
	want, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	n.Properties["body"] = "Z b b Å freshterm"
	require.ErrorIs(t, s.IndexNode(n), ErrIndexMemoryBudgetExceeded)
	require.EqualValues(t, metadata, s.bm25MetadataBytes)
	got, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	require.Equal(t, want, got)
	require.Empty(t, idx.Search("freshterm", 10))
}

// Saturation applies to stored posting frequencies after combining fields;
// document and per-field lengths still count every token.
func TestLivePrivateDocumentCountsSaturateAcrossFields(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"title", "body"})
	n := &storage.Node{ID: "doc", Properties: map[string]any{"title": strings.Repeat("same ", 40000), "body": strings.Repeat("same ", 30000)}}
	require.NoError(t, s.IndexNode(n))
	idx := s.fulltext().(*FulltextIndexV2)
	reference := NewFulltextIndexV2WithAnalyzer(nil)
	reference.IndexFields("doc", s.extractSearchableText(n), s.searchableFieldTexts(n, s.FulltextProperties()))
	want, ok := reference.FieldProvenance("doc")
	require.True(t, ok)
	got, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	require.Equal(t, want, got)
	require.EqualValues(t, 70000, idx.docLengths[idx.docIDToNum["doc"]])
	require.EqualValues(t, 65535, idx.termIndex["same"].Postings[0].TF)
	require.Equal(t, reference.Search("same", 10), idx.Search("same", 10))
}

// BenchmarkLiveDocumentCounts replaces the same document through the public
// service, including field provenance, budgets and postings for each write.
func BenchmarkLiveDocumentCounts(b *testing.B) {
	for _, tc := range []struct {
		name          string
		tokens, vocab int
	}{
		{"short", 8, 8}, {"repetitive", 4096, 24}, {"mostly_unique", 4096, 3072},
	} {
		b.Run(tc.name, func(b *testing.B) {
			e := testfixture.Own(b, testfixture.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			s := NewService(e, 2, nil)
			b.Cleanup(func() { require.NoError(b, s.Close()) })
			s.SetIndexFlags(true, false)
			s.SetFulltextProperties([]string{"title", "body"})
			terms := make([]string, tc.tokens)
			for i := range terms {
				terms[i] = fmt.Sprintf("term%04d", i%tc.vocab)
			}
			rand.New(rand.NewSource(37)).Shuffle(len(terms), func(i, j int) { terms[i], terms[j] = terms[j], terms[i] })
			text := strings.Join(terms, " ")
			n := &storage.Node{ID: "doc", Properties: map[string]any{"title": "a", "body": text}}
			require.NoError(b, s.IndexNode(n))
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				i++
				n.Properties["title"] = []string{"a", "b"}[i%2]
				if err := s.IndexNode(n); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
