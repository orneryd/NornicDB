package search

import (
	"fmt"
	"strings"
	"testing"
)

// BenchmarkFulltextFieldRemoval measures the live-refresh removal owner with
// field provenance already present. One survivor holds the same vocabulary so
// removal measures posting retirement rather than deleting the whole lexicon.
// Re-indexing the target is excluded from both time and allocation accounting.
func BenchmarkFulltextFieldRemoval(b *testing.B) {
	for _, terms := range []int{64, 4096, 32768} {
		for _, overlap := range []bool{false, true} {
			b.Run(fmt.Sprintf("terms=%d/overlap=%t", terms, overlap), func(b *testing.B) {
				b.StopTimer()
				fields := make([]FulltextField, 2)
				for field := range fields {
					words := make([]string, terms)
					for i := range words {
						value := i
						if !overlap {
							value += field * terms
						}
						words[i] = fmt.Sprintf("term%08d", value)
					}
					fields[field] = FulltextField{Name: fmt.Sprintf("field%d", field), Text: strings.Join(words, " ")}
				}
				text := fields[0].Text + "\n" + fields[1].Text
				index := NewFulltextIndexV2WithAnalyzer(nil)
				index.IndexFields("survivor", text, fields)
				if _, found := index.FieldProvenance("survivor"); !found {
					b.Fatal("fixture must exercise provenance-based removal")
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					index.IndexFields("target", text, fields)
					b.StartTimer()
					index.Remove("target")
					b.StopTimer()
				}
				if index.Count() != 1 {
					b.Fatal("removing the target changed the surviving population")
				}
				if _, found := index.FieldProvenance("target"); found {
					b.Fatal("removed document retained field provenance")
				}
				if hits := index.Search("term00000000", 10); len(hits) != 1 || hits[0].ID != "survivor" {
					b.Fatal("removal changed the surviving posting")
				}
			})
		}
	}
}
