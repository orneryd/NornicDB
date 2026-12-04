package search

import (
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

type countingRemovalAnalyzer struct {
	Analyzer
	calls atomic.Int64
}

func (a *countingRemovalAnalyzer) Analyze(text string) []string {
	a.calls.Add(1)
	return a.Analyzer.Analyze(text)
}

func TestFulltextRemovalReusesCompleteFieldProvenance(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("with-fields", "alpha beta alpha", []FulltextField{
		{Name: "first", Text: "alpha beta"},
		{Name: "second", Text: "alpha"},
	})
	_, ok := index.FieldProvenance("with-fields")
	require.True(t, ok, "test needs complete field provenance")
	analyzer := &countingRemovalAnalyzer{Analyzer: index.analyzer}
	index.analyzer = analyzer
	index.Remove("with-fields")
	require.Zero(t, analyzer.calls.Load(), "removing an indexed document should reuse its already analyzed terms")
	require.Zero(t, index.Count())
	require.Empty(t, index.termIndex)

	index.Index("without-fields", "alpha beta", nil, nil, false)
	analyzer.calls.Store(0)
	index.Remove("without-fields")
	require.Positive(t, analyzer.calls.Load(), "documents without provenance still require the analyzer")
	require.Zero(t, index.Count())

	index.IndexFields("persisted", "alpha beta alpha", []FulltextField{
		{Name: "first", Text: "alpha beta"},
		{Name: "second", Text: "alpha"},
	})
	path := filepath.Join(t.TempDir(), "bm25.snapshot")
	require.NoError(t, index.Save(path))
	reloaded := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, reloaded.Load(path))
	_, ok = reloaded.FieldProvenance("persisted")
	require.True(t, ok)
	reloadedAnalyzer := &countingRemovalAnalyzer{Analyzer: reloaded.analyzer}
	reloaded.analyzer = reloadedAnalyzer
	reloaded.Remove("persisted")
	require.Zero(t, reloadedAnalyzer.calls.Load(), "reloaded field provenance must also avoid reanalysis")
	require.Zero(t, reloaded.Count())
}
