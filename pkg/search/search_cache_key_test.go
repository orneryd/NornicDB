package search

import (
	"maps"
	"slices"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Each pair asks for something else and once had one key.
func TestSearchCacheKeyKeepsNamesAndValuesApart(t *testing.T) {
	filters := func(values map[string][]string) SearchOptions { return SearchOptions{Filters: values} }
	for name, pair := range map[string][2]SearchOptions{
		"a value with a comma":            {filters(map[string][]string{"city": {"Boston,London"}}), filters(map[string][]string{"city": {"Boston", "London"}})},
		"a value that reads as a filter":  {filters(map[string][]string{"a": {"1;b=2"}}), filters(map[string][]string{"a": {"1"}, "b": {"2"}})},
		"a name with an equals sign":      {filters(map[string][]string{"a=b": {"c"}}), filters(map[string][]string{"a": {"b=c"}})},
		"no value and an empty one":       {filters(map[string][]string{"a": {}}), filters(map[string][]string{"a": {""}})},
		"a label with a bar":              {{Types: []string{"A|B"}}, {Types: []string{"A", "B"}}},
		"an included name with a bar":     {{IncludeProperties: []string{"a|b"}}, {IncludeProperties: []string{"a", "b"}}},
		"an excluded name with a bar":     {{ExcludeProperties: []string{"a|b"}}, {ExcludeProperties: []string{"a", "b"}}},
		"a list and the one after it":     {{IncludeProperties: []string{"a"}}, {ExcludeProperties: []string{"a"}}},
		"a list that holds a zero byte":   {{IncludeProperties: []string{"a\x00b"}}, {IncludeProperties: []string{"a"}, ExcludeProperties: []string{"b"}}},
		"the properties that a hit reads": {{HitProperties: []string{"a", "b"}}, {HitProperties: []string{"a b"}}},
	} {
		require.NotEqual(t, searchCacheKey("q", nil, &pair[0]), searchCacheKey("q", nil, &pair[1]), name)
	}
	first := SearchOptions{Types: []string{"A", "B"}, Filters: map[string][]string{"x": {"1", "2"}, "y": {"3"}}, IncludeProperties: []string{"p", "q"}}
	second := SearchOptions{Types: []string{"B", "A"}, Filters: map[string][]string{"y": {"3"}, "x": {"2", "1"}}, IncludeProperties: []string{"q", "p"}}
	require.Equal(t, searchCacheKey("q", nil, &first), searchCacheKey("q", nil, &second), "their order means nothing")
	require.Equal(t, []string{"B", "A"}, second.Types, "the options are not changed")

	embedding := make([]float32, 2048)
	key := searchCacheKey("q", embedding, &first)
	require.Less(t, len(key), 500, "the embedding is not in the key as a whole")
	for _, place := range []int{0, 1023, 2047} {
		other := slices.Clone(embedding)
		other[place] = 1e-30
		require.NotEqual(t, key, searchCacheKey("q", other, &first))
	}
	require.NotEqual(t, key, searchCacheKey("q", embedding[:2047], &first))
}

// The answer to a filter is not given to the next question with another filter.
func TestCachedSearchIsNotGivenForAnotherFilter(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	for id, city := range map[storage.NodeID]string{"both": "Boston,London", "boston": "Boston", "rome": "Rome"} {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Office"}, Properties: map[string]any{"city": city, "content": "common text"}})
		require.NoError(t, err)
	}
	for _, order := range [][]string{{"one value", "two values"}, {"two values", "one value"}} {
		service := NewService(engine, 3, nil)
		t.Cleanup(func() { _ = service.Close() })
		require.NoError(t, service.BuildIndexes(t.Context()))
		for _, name := range order {
			values, want := []string{"Boston,London"}, "both"
			if name == "two values" {
				values, want = []string{"Boston", "London"}, "boston"
			}
			options := DefaultSearchOptions()
			options.Filters = map[string][]string{"city": values}
			response, err := service.Search(t.Context(), "common", nil, options)
			require.NoError(t, err)
			require.Len(t, response.Results, 1, name)
			require.Equal(t, want, response.Results[0].ID, "%s, asked in the order %v", name, order)
		}
	}
}

// Nor to one that asks for other properties.
func TestCachedSearchIsNotGivenForOtherProperties(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "n", Labels: []string{"Office"}, Properties: map[string]any{"content": "common", "a": 1, "b": 2, "a|b": 3}})
	require.NoError(t, err)
	service := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = service.Close() })
	require.NoError(t, service.BuildIndexes(t.Context()))
	for _, names := range [][]string{{"a|b"}, {"a", "b"}, {"a|b"}} {
		options := DefaultSearchOptions()
		options.IncludeProperties = names
		response, err := service.Search(t.Context(), "common", nil, options)
		require.NoError(t, err)
		require.Len(t, response.Results, 1)
		require.ElementsMatch(t, names, slices.Collect(maps.Keys(response.Results[0].Properties)))
	}
}

func BenchmarkSearchCacheKey(b *testing.B) {
	embedding, options := make([]float32, 1024), DefaultSearchOptions()
	options.Types, options.Filters = []string{"Document", "Note"}, map[string][]string{"city": {"Boston", "London"}}
	b.ReportAllocs()
	for b.Loop() {
		searchCacheKey("what do the offices have in common", embedding, options)
	}
}
