package search

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/stretchr/testify/require"
)

// A stemmer that can stem one word is asked for each different word once, also if it can
// take many at once. One that can only take many gets all words of a text.
func TestTextAnalyzerAsksForOneWordWhereItCan(t *testing.T) {
	var single, batches []string
	registration := stemmer.Registration{
		APIVersion: stemmer.APIVersion, ID: "test.batch", Version: "1.0.0", Digest: strings.Repeat("a", 64),
		Stem: func(token string) string {
			single = append(single, token)
			return token + "-single"
		},
		StemTokens: func(tokens []string) []string {
			batches = append(batches, strings.Join(tokens, " "))
			for i := range tokens {
				tokens[i] += "-batch"
			}
			return tokens
		},
	}
	require.Equal(t, []string{"alpha-single", "beta-single", "alpha-single"}, NewStemmedTextAnalyzer(registration).Analyze("alpha beta alpha"))
	require.Equal(t, []string{"alpha", "beta"}, single)
	require.Empty(t, batches)

	registration.Stem = nil
	require.Equal(t, []string{"alpha-batch", "beta-batch", "alpha-batch"}, NewStemmedTextAnalyzer(registration).Analyze("Alpha beta alpha"))
	require.Equal(t, []string{"alpha beta alpha"}, batches)
	require.Len(t, single, 2)
}

// A plugin with both forms was asked through StemTokens, which returns empty stems too: a
// Snowball stemmer has none for an Arabic vowel mark by itself. An index saved then and one
// built now have the same words, places and scores.
func TestPluginWithBothFormsHasTheWordsOfStemTokens(t *testing.T) {
	stem := func(word string) string { return strings.Trim(word, "\u064b\u064e\u0651s") }
	index := func(reg stemmer.Registration) *FulltextIndexV2 {
		index := NewFulltextIndexV2WithAnalyzer(NewStemmedTextAnalyzer(reg))
		for i, title := range []string{"\u064b \u064e \u0651 cats", "cats running", "the \u064e dogs"} {
			index.IndexFields(string(rune('a'+i)), title+" running dogs", []FulltextField{{Name: "title", Text: title}, {Name: "body", Text: "running dogs"}})
		}
		return index
	}
	then := index(stemmer.Registration{StemTokens: stemEach(stem)})
	now := index(stemmer.Registration{Stem: stem, StemTokens: stemEach(stem)})
	require.Contains(t, livePostings(then), "")
	require.Equal(t, livePostings(then), livePostings(now))
	for _, id := range []string{"a", "b", "c"} {
		want, stored := then.FieldProvenance(id)
		got, storedNow := now.FieldProvenance(id)
		require.Equal(t, want, got, id)
		require.Equal(t, stored, storedNow, id)
	}
	require.NotEmpty(t, now.Search("cats", 10))
	for _, query := range []string{"cats", "running cats", "\u064e dogs", "\u0651"} {
		require.Equal(t, then.Search(query, 10), now.Search(query, 10), query)
	}
	require.NotContains(t, livePostings(index(stemmer.Registration{Stem: stem})), "", "a plugin with Stem alone: such a word is left out, as before")
}

func TestStemmedAnalyzerAppliesMultilingualFixturesToBM25(t *testing.T) {
	tests := []struct {
		name    string
		id      string
		indexed string
		query   string
		stems   map[string]string
	}{
		{
			name:    "ukrainian",
			id:      "test.ukrainian",
			indexed: "Україною",
			query:   "України",
			stems:   map[string]string{"україна": "україн", "україни": "україн", "україною": "україн"},
		},
		{
			name:    "chinese",
			id:      "test.chinese",
			indexed: "检索",
			query:   "搜索",
			stems:   map[string]string{"检索": "搜", "搜索": "搜"},
		},
		{
			name:    "french",
			id:      "test.french",
			indexed: "mangeons",
			query:   "manger",
			stems:   map[string]string{"mangeons": "mang", "manger": "mang"},
		},
		{
			name:    "spanish",
			id:      "test.spanish",
			indexed: "hablando",
			query:   "hablar",
			stems:   map[string]string{"hablando": "habl", "hablar": "habl"},
		},
		{
			name:    "dutch",
			id:      "test.dutch",
			indexed: "huizen",
			query:   "huis",
			stems:   map[string]string{"huizen": "huis", "huis": "huis"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			analyzer := NewStemmedTextAnalyzer(stemmer.Registration{
				APIVersion: stemmer.APIVersion,
				ID:         test.id,
				Version:    "1.0.0",
				Digest:     strings.Repeat("b", 64),
				Stem: func(token string) string {
					if stemmed, ok := test.stems[token]; ok {
						return stemmed
					}
					return token
				},
			})

			index := NewFulltextIndexV2WithAnalyzer(analyzer)
			index.Index("doc", test.indexed, nil, nil, false)
			require.Len(t, index.Search(test.query, 10), 1)
			defaultIndex := NewFulltextIndexV2WithAnalyzer(nil)
			defaultIndex.Index("doc", test.indexed, nil, nil, false)
			require.Empty(t, defaultIndex.Search(test.query, 10))
		})
	}
}
