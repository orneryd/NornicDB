package search

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/stretchr/testify/require"
)

// newVisibleFieldCorpusForTest builds one fielded revision whose private field
// is hidden from the visible corpus. doc-3 is entirely hidden, so its public
// and private terms must not affect statistics or ranking.
func newVisibleFieldCorpusForTest(t *testing.T) (*FulltextIndexV2, *visibleFieldCorpus) {
	t.Helper()
	docs := []struct {
		id      string
		public  string
		private string
	}{
		{id: "doc-1", public: "alpha alpha beta", private: "alpha gamma"},
		{id: "doc-2", public: "alpha beta gamma", private: "beta beta"},
		{id: "doc-3", public: "gamma", private: "alpha alpha alpha"},
	}
	index := NewFulltextIndexV2WithAnalyzer(nil)
	masks := make([]uint64, len(docs))
	var docCount int
	var totalLength int64
	for i, doc := range docs {
		index.IndexFields(doc.id, doc.public+" "+doc.private, []FulltextField{
			{Name: "public", Text: doc.public},
			{Name: "private", Text: doc.private},
		})
		if i == len(docs)-1 {
			continue
		}
		masks[i] = 1 // only the public field is visible
		docCount++
		totalLength += int64(len(strings.Fields(doc.public)))
	}
	return index, &visibleFieldCorpus{
		index:       index,
		version:     index.version,
		masks:       masks,
		docCount:    docCount,
		totalLength: totalLength,
	}
}

func visibleDocumentFrequencySnapshot(v *visibleFieldCorpus) (map[string]int, int64) {
	v.documentFrequencies.mu.RLock()
	defer v.documentFrequencies.mu.RUnlock()
	counts := make(map[string]int, len(v.documentFrequencies.counts))
	for term, count := range v.documentFrequencies.counts {
		counts[term] = count
	}
	return counts, v.documentFrequencies.bytes
}

func TestVisibleFieldCorpusDocumentFrequencyCachePreservesRankingAndTermIDF(t *testing.T) {
	_, corpus := newVisibleFieldCorpusForTest(t)
	ranked := visibleBM25Index{corpus: corpus}

	first := ranked.Search("alpha beta", 10)
	require.Len(t, first, 2)
	require.Equal(t, "doc-1", first[0].ID)
	require.Equal(t, "doc-2", first[1].ID)
	require.False(t, corpus.stale.Load())

	alphaIDF := ranked.TermIDF("alpha")
	require.InDelta(t, math.Log(1+(2-2+0.5)/(2+0.5)), alphaIDF, 1e-12)
	require.InDelta(t, math.Log(1+(2-1+0.5)/(1+0.5)), ranked.TermIDF("gamma"), 1e-12)
	require.Zero(t, ranked.TermIDF("absent"))

	counts, _ := visibleDocumentFrequencySnapshot(corpus)
	require.Equal(t, map[string]int{"alpha": 2, "beta": 2, "gamma": 1}, counts,
		"only visible document frequencies of indexed terms are retained")

	// The raw query with unseen terms is not a cache key, and unseen terms do
	// not retain query text.
	require.Equal(t, first, ranked.Search("alpha beta absent", 10))
	counts, _ = visibleDocumentFrequencySnapshot(corpus)
	require.Equal(t, map[string]int{"alpha": 2, "beta": 2, "gamma": 1}, counts)

	allowed := func(id string) bool { return id == "doc-2" }
	allowedFirst := ranked.SearchAllowed("alpha beta", 10, allowed)
	require.Len(t, allowedFirst, 1)
	require.Equal(t, "doc-2", allowedFirst[0].ID)
	for range 50 {
		require.Equal(t, first, ranked.Search("alpha beta", 10))
		require.Equal(t, allowedFirst, ranked.SearchAllowed("alpha beta", 10, allowed))
		require.Equal(t, alphaIDF, ranked.TermIDF("alpha"))
	}
}

func TestVisibleFieldCorpusDocumentFrequencyCacheIsUsedBySearchAndTermIDF(t *testing.T) {
	_, corpus := newVisibleFieldCorpusForTest(t)
	ranked := visibleBM25Index{corpus: corpus}
	first := ranked.Search("alpha", 10)
	require.Len(t, first, 2)
	require.Greater(t, ranked.TermIDF("alpha"), 0.0)

	corpus.documentFrequencies.mu.Lock()
	corpus.documentFrequencies.counts["alpha"] = 1
	corpus.documentFrequencies.mu.Unlock()

	require.InDelta(t, math.Log(1+(2-1+0.5)/(1+0.5)), ranked.TermIDF("alpha"), 1e-12)
	poisoned := ranked.Search("alpha", 10)
	require.NotEqual(t, first, poisoned, "search must read the retained document frequency")

	corpus.documentFrequencies.mu.Lock()
	corpus.documentFrequencies.counts["alpha"] = 2
	corpus.documentFrequencies.mu.Unlock()
	require.Equal(t, first, ranked.Search("alpha", 10))
}

func TestVisibleFieldCorpusDocumentFrequencyCacheBounded(t *testing.T) {
	const termCount = visibleDocumentFrequencyMaxEntries * 2
	terms := make([]string, termCount)
	for i := range terms {
		terms[i] = fmt.Sprintf("term%05d", i)
	}
	text := strings.Join(terms, " ")
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("doc", text, []FulltextField{{Name: "public", Text: text}})
	corpus := &visibleFieldCorpus{
		index:       index,
		version:     index.version,
		masks:       []uint64{1},
		docCount:    1,
		totalLength: int64(len(terms)),
	}
	for _, term := range terms {
		require.Equal(t, 1, corpus.visibleDocumentFrequencyLocked(term))
	}
	require.Zero(t, corpus.visibleDocumentFrequencyLocked("absent"))
	counts, bytes := visibleDocumentFrequencySnapshot(corpus)
	require.NotEmpty(t, counts)
	require.NotContains(t, counts, terms[0])
	require.LessOrEqual(t, len(counts), visibleDocumentFrequencyMaxEntries)
	require.LessOrEqual(t, bytes, int64(visibleDocumentFrequencyMaxBytes))
	require.Equal(t, 1, corpus.visibleDocumentFrequencyLocked(terms[0]),
		"evicted counts are recomputed correctly")
	counts, bytes = visibleDocumentFrequencySnapshot(corpus)
	require.LessOrEqual(t, len(counts), visibleDocumentFrequencyMaxEntries)
	require.LessOrEqual(t, bytes, int64(visibleDocumentFrequencyMaxBytes))
}

func TestVisibleFieldCorpusDocumentFrequencyCacheSkipsOversizedTerm(t *testing.T) {
	term := strings.Repeat("a", visibleDocumentFrequencyMaxBytes+1)
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("doc", term, []FulltextField{{Name: "public", Text: term}})
	corpus := &visibleFieldCorpus{
		index:       index,
		version:     index.version,
		masks:       []uint64{1},
		docCount:    1,
		totalLength: 1,
	}
	require.Equal(t, 1, corpus.visibleDocumentFrequencyLocked(term))
	counts, bytes := visibleDocumentFrequencySnapshot(corpus)
	require.Empty(t, counts)
	require.Zero(t, bytes)
}

func TestVisibleFieldCorpusDocumentFrequencyCachePreservesStaleness(t *testing.T) {
	index, corpus := newVisibleFieldCorpusForTest(t)
	ranked := visibleBM25Index{corpus: corpus}
	require.NotEmpty(t, ranked.Search("alpha", 10))
	require.Greater(t, ranked.TermIDF("alpha"), 0.0)
	require.False(t, corpus.stale.Load())

	index.IndexFields("doc-2", "beta gamma alpha alpha", []FulltextField{
		{Name: "public", Text: "beta gamma"},
		{Name: "private", Text: "alpha alpha"},
	})
	require.Nil(t, ranked.Search("alpha", 10))
	require.True(t, corpus.stale.Load())
	require.Zero(t, ranked.TermIDF("alpha"))

	fresh := &visibleFieldCorpus{
		index:       index,
		version:     index.version,
		masks:       corpus.masks,
		docCount:    2,
		totalLength: 5,
	}
	freshRanked := visibleBM25Index{corpus: fresh}
	require.InDelta(t, math.Log(1+(2-1+0.5)/(1+0.5)), freshRanked.TermIDF("alpha"), 1e-12)
	require.NotEmpty(t, freshRanked.Search("alpha", 10))
	require.False(t, fresh.stale.Load())
}

func TestVisibleFieldCorpusDocumentFrequencyCacheConcurrent(t *testing.T) {
	_, expectedCorpus := newVisibleFieldCorpusForTest(t)
	expected := visibleBM25Index{corpus: expectedCorpus}
	wantSearch := expected.Search("alpha beta gamma", 10)
	wantAlpha := expected.TermIDF("alpha")
	wantGamma := expected.TermIDF("gamma")

	_, sharedCorpus := newVisibleFieldCorpusForTest(t)
	shared := visibleBM25Index{corpus: sharedCorpus}
	const workers = 8
	const iterations = 64
	var wg sync.WaitGroup
	failures := make(chan string, 1)
	report := func(format string, args ...any) {
		select {
		case failures <- fmt.Sprintf(format, args...):
		default:
		}
	}
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range iterations {
				if got := shared.Search("alpha beta gamma", 10); !slices.Equal(got, wantSearch) {
					report("restricted search mismatch: got %v want %v", got, wantSearch)
					return
				}
				if got := shared.TermIDF("alpha"); got != wantAlpha {
					report("alpha IDF mismatch: got %v want %v", got, wantAlpha)
					return
				}
				if got := shared.TermIDF("gamma"); got != wantGamma {
					report("gamma IDF mismatch: got %v want %v", got, wantGamma)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	counts, _ := visibleDocumentFrequencySnapshot(sharedCorpus)
	require.Equal(t, map[string]int{"alpha": 2, "beta": 2, "gamma": 1}, counts)
}

func TestRestrictedKeywordSearchReusesDocumentFrequenciesOnPublicPath(t *testing.T) {
	corpus := newFineGrainedKeywordNodeCorpus(t, true)
	corpus.reader.Fingerprint = "reader-policy"
	ctx := auth.WithFineGrainedRequest(t.Context(), &corpus.reader)
	options := &SearchOptions{Limit: 10}
	const query = "Albatross!"

	first, err := corpus.service.Search(ctx, query, nil, options)
	require.NoError(t, err)
	require.Len(t, first.Results, 3)

	corpus.service.visibleCorpora.mu.Lock()
	var view *visibleFieldCorpus
	for key, entry := range corpus.service.visibleCorpora.entries {
		if !key.relationships && len(entry.masks) > 0 {
			view = entry
		}
	}
	corpus.service.visibleCorpora.mu.Unlock()
	require.NotNil(t, view, "restricted search must retain its visible policy corpus")
	counts, _ := visibleDocumentFrequencySnapshot(view)
	require.Equal(t, map[string]int{"albatross": 3}, counts,
		"the public search path must cache analyzed term counts, not the raw query")

	second, err := corpus.service.Search(ctx, query, nil, options)
	require.NoError(t, err)
	require.Equal(t, orderedIDs(first.Results), orderedIDs(second.Results))
	require.Equal(t, keywordScores(first.Results), keywordScores(second.Results))
	repeated, _ := visibleDocumentFrequencySnapshot(view)
	require.Equal(t, counts, repeated)
}
