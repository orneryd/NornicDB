package search

import (
	"fmt"
	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"math/rand"
	"strings"
	"testing"
	"unsafe"
)

func TestLiveBM25SharesOnlyMatchingFieldFrequencies(t *testing.T) {
	s := NewService(newNamespacedMemoryEngine(t), 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetFulltextProperties([]string{"title", "body"})
	n := &storage.Node{ID: "doc", Properties: map[string]any{"title": "a a b", "body": "b c c"}}
	require.NoError(t, s.IndexNode(n))
	idx := s.fulltext().(*FulltextIndexV2)
	old := idx.fieldDocuments["doc"]
	n.Properties["title"] = "a b b"
	n.Properties["body"] = "c b c"
	require.NoError(t, s.IndexNode(n))
	got := idx.fieldDocuments["doc"]
	require.Same(t, &old.Fields[1].Terms.entries()[0], &got.Fields[1].Terms.entries()[0])
	require.NotSame(t, &old.Fields[0].Terms.entries()[0], &got.Fields[0].Terms.entries()[0])
	require.Equal(t, []bm25FieldFrequency{{"a", 1}, {"b", 2}}, got.Fields[0].Terms.entries())
	require.Equal(t, []bm25FieldFrequency{{"a", 2}, {"b", 1}}, old.Fields[0].Terms.entries())
}

// A prior document is only backing storage. Current field order, names and
// exact terms are always established from the current input.
func TestBM25FieldReuseValidatesCurrentInput(t *testing.T) {
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	oldFields := []FulltextField{{"A", "a a b"}, {"B", "b c c"}}
	idx.IndexBatch([]FulltextBatchEntry{{ID: "doc", Text: "a a b b c c", Fields: oldFields}})
	prior := idx.previousFields("doc")
	idx.Clear()
	fields := []FulltextField{{"B", "c b c"}, {"A", "a a b"}, {"C", "a a b"}}
	text := "c b c a a b a a b"
	terms := idx.analyze(text)
	original := append([]string(nil), terms...)
	idx.indexFieldsPrepared("doc", text, fields, terms, termFrequencies(terms), false, prior)
	require.Equal(t, original, terms)
	terms[0] = "changed"
	current := idx.previousFields("doc")
	require.Same(t, &prior.Fields[1].Terms.entries()[0], &current.Fields[0].Terms.entries()[0])
	require.Same(t, &prior.Fields[0].Terms.entries()[0], &current.Fields[1].Terms.entries()[0])
	require.NotSame(t, &prior.Fields[0].Terms.entries()[0], &current.Fields[2].Terms.entries()[0], "a renamed field cannot borrow its old name's array")
	public, ok := idx.FieldProvenance("doc")
	require.True(t, ok)
	public[0].Terms[0].Term = "changed"
	require.Equal(t, "b", current.Fields[0].Terms.entries()[0].Term)
	idx.IndexFieldsPrepared("doc", text, oldFields, original, termFrequencies(original))
	_, ok = idx.FieldProvenance("doc")
	require.False(t, ok, "an old match cannot rescue noncomposable current input")
	require.NotEmpty(t, idx.Search("a", 10))
}

func TestBM25FieldReuseBoundsSpellingRetention(t *testing.T) {
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	// All updates keep the tiny first field and rotate an unrelated large field.
	// A retained field token must not point into any old composed document.
	var kept []bm25FieldFrequency
	for _, suffix := range []string{"one", "two", "three"} {
		body := strings.Repeat("other ", 11000) + suffix
		text := "anchor " + body
		idx.IndexFields("doc", text, []FulltextField{{"small", "anchor"}, {"body", body}})
		doc := idx.previousFields("doc")
		got := doc.Fields[0].Terms.entries()
		require.False(t, unsafe.StringData(text) == unsafe.StringData(got[0].Term))
		if kept != nil {
			require.Same(t, &kept[0], &got[0])
		}
		kept = got
	}
}

func TestBM25FieldReuseAtFrequencyCeiling(t *testing.T) {
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	put := func(a, b int) bm25Field {
		text := strings.Repeat("a ", a) + strings.Repeat("b ", b)
		idx.IndexFields("doc", text, []FulltextField{{"field", text}})
		return idx.previousFields("doc").Fields[0]
	}
	a := put(65535, 65535)
	equal := put(65535, 65535)
	require.Same(t, &a.Terms.entries()[0], &equal.Terms.entries()[0])
	over := put(65536, 65538)
	imprecise := put(65537, 65537)
	require.Equal(t, over.Length, imprecise.Length)
	require.Equal(t, over.Terms, imprecise.Terms)
	require.Same(t, &over.Terms.entries()[0], &imprecise.Terms.entries()[0], "the visible per-field counts and true field length both match")
	longer := put(65538, 65537)
	require.NotSame(t, &over.Terms.entries()[0], &longer.Terms.entries()[0], "saturated counts alone do not establish field length")
	require.EqualValues(t, 65535, imprecise.Terms.entries()[0].Frequency)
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

func TestBM25CustomAnalyzerKeepsFieldSpellings(t *testing.T) {
	source := strings.Repeat("abc", 5)
	custom := retainedFulltextTerms{[]string{source[1:], source[:8]}}
	idx := NewFulltextIndexV2WithAnalyzer(custom)
	fields := []FulltextField{{"field", "body"}}
	idx.IndexFields("doc", "body", fields)
	a := idx.previousFields("doc").Fields[0]
	idx.IndexBatch([]FulltextBatchEntry{{ID: "doc", Text: "body", Fields: fields}})
	b := idx.previousFields("doc").Fields[0]
	require.False(t, b.packed)
	require.NotSame(t, &a.Terms.entries()[0], &b.Terms.entries()[0])
	require.Equal(t, []bm25FieldFrequency{{source[:8], 1}, {source[1:], 1}}, b.Terms.entries())
	require.True(t, unsafe.StringData(b.Terms.entries()[0].Term) == unsafe.StringData(source))
	require.Equal(t, []string{source[1:], source[:8]}, custom.terms)
}
