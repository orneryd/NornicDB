package search

import (
	"fmt"
	"strings"
	"testing"
)

// benchmarkVisibleFieldCorpus builds a restricted policy corpus over one
// fielded index revision. Only the public field is visible; the private field
// shares every prefixed term, so the visible document frequency differs from
// the shared index frequency.
func benchmarkVisibleFieldCorpus(b *testing.B) (*FulltextIndexV2, *visibleFieldCorpus) {
	b.Helper()
	const population = 2000
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.maxPrefixExpansions = 16
	index.minPrefixLength = 3
	var totalLength int64
	for i := 0; i < population; i++ {
		publicTerms := []string{"shared", "harbor", "content", "search", "data"}
		privateTerms := []string{"hidden", "private", "winter", "secret"}
		for term := 0; term < 16; term++ {
			if (i+term)%8 == 0 {
				publicTerms = append(publicTerms, fmt.Sprintf("lighthouse%02d", term))
			}
			privateTerms = append(privateTerms, fmt.Sprintf("lighthouse%02d", term))
		}
		publicText := strings.Join(publicTerms, " ")
		privateText := strings.Join(privateTerms, " ")
		index.IndexFields(fmt.Sprintf("doc-%05d", i), publicText+" "+privateText, []FulltextField{
			{Name: "public", Text: publicText},
			{Name: "private", Text: privateText},
		})
		totalLength += int64(len(publicTerms))
	}
	masks := make([]uint64, population)
	for i := range masks {
		masks[i] = 1
	}
	return index, &visibleFieldCorpus{
		index:       index,
		version:     index.version,
		masks:       masks,
		docCount:    population,
		totalLength: totalLength,
	}
}

// BenchmarkVisibleFieldRestrictedSearch measures repeated restricted searches
// over the same immutable corpus and index revision, including the TermIDF read
// a match-bearing request performs after ranking.
func BenchmarkVisibleFieldRestrictedSearch(b *testing.B) {
	_, corpus := benchmarkVisibleFieldCorpus(b)
	ranked := visibleBM25Index{corpus: corpus}
	for _, scenario := range []struct {
		name  string
		query string
	}{
		{name: "exact", query: "lighthouse03"},
		{name: "prefix", query: "lighth"},
	} {
		b.Run(scenario.name, func(b *testing.B) {
			if results := ranked.Search(scenario.query, 10); len(results) == 0 {
				b.Fatal("expected restricted search results")
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if results := ranked.Search(scenario.query, 10); len(results) == 0 {
					b.Fatal("expected restricted search results")
				}
				if ranked.TermIDF(scenario.query) < 0 {
					b.Fatal("negative term IDF")
				}
			}
		})
	}
}
