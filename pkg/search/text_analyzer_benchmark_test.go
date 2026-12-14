package search

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
)

var benchmarkAnalyzerSink []string

const benchmarkAnalyzerText = "mangeons hablar huizen україною 检索 mangeons hablar huizen україною 检索"

func BenchmarkTextAnalyzerStemmerSingleFallback(b *testing.B) {
	analyzer := NewStemmedTextAnalyzer(stemmer.Registration{
		APIVersion: stemmer.APIVersion,
		ID:         "bench.single",
		Version:    "1.0.0",
		Digest:     strings.Repeat("e", 64),
		Stem: func(token string) string {
			return token
		},
	})
	for i := 0; i < b.N; i++ {
		benchmarkAnalyzerSink = analyzer.Analyze(benchmarkAnalyzerText)
	}
}

func BenchmarkTextAnalyzerStemmerBatch(b *testing.B) {
	analyzer := NewStemmedTextAnalyzer(stemmer.Registration{
		APIVersion: stemmer.APIVersion,
		ID:         "bench.batch",
		Version:    "1.0.0",
		Digest:     strings.Repeat("f", 64),
		Stem: func(token string) string {
			return token
		},
		StemTokens: func(tokens []string) []string {
			return tokens
		},
	})
	for i := 0; i < b.N; i++ {
		benchmarkAnalyzerSink = analyzer.Analyze(benchmarkAnalyzerText)
	}
}

// BenchmarkBM25Tokenization covers short queries and indexed property text.
func BenchmarkBM25Tokenization(b *testing.B) {
	for _, tc := range []struct{ name, text string }{
		{"query", "product-id: 741"},
		{"ascii", strings.Repeat("view_text ABC-123, graph42 ", 1024)},
		{"lower", strings.Repeat("chunked search text ", 1024)},
		{"unicode", strings.Repeat("Straße 東京 e\u0301 ½ ", 1024)},
		{"longWord", strings.Repeat("a", 32768)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			analyzer := DefaultTextAnalyzer()
			b.SetBytes(int64(len(tc.text)))
			b.ReportAllocs()
			for b.Loop() {
				benchmarkAnalyzerSink = analyzer.Analyze(tc.text)
			}
		})
	}
}
