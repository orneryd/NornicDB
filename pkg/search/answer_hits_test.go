package search

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnswerHits(t *testing.T) {
	// Each ranking names other hits; a negative one is no hit any more, and -1 is one that
	// the next ranking names again.
	for name, test := range map[string]struct {
		rankings [][]int
		page     int
		all      bool // the last ranking names all that match
		want     []int
		asked    int
	}{
		"full":                       {rankings: [][]int{{1, 2, 3}}, page: 2, want: []int{1, 2}, asked: 1},
		"filled from the next ranks": {rankings: [][]int{{1, -2, 3, -4, 5, 6}}, page: 3, want: []int{1, 3, 5}, asked: 1},
		"asked again":                {rankings: [][]int{{1, -2}, {1, 3}}, page: 2, want: []int{1, 3}, asked: 2},
		"nothing else matches":       {rankings: [][]int{{1, -2}, {1, 3}}, page: 2, all: true, want: []int{1}, asked: 1},
		"named again":                {rankings: [][]int{{1, -1}, {1, 3}}, page: 2, want: []int{1}, asked: 1},
		"short from the beginning":   {rankings: [][]int{{1}, {1, 3}}, page: 2, want: []int{1}, asked: 1},
		"none wanted":                {rankings: [][]int{{1}}, page: 0, asked: 1},
		"never enough":               {rankings: [][]int{{-2}}, page: 1, asked: MaxRankings},
	} {
		t.Run(name, func(t *testing.T) {
			var got, hits []int
			asked := 0
			require.NoError(t, AnswerHits(func(attempt int) (RankedPage, error) {
				require.Equal(t, asked, attempt)
				hits, got = test.rankings[min(asked, len(test.rankings)-1)], nil
				asked++
				return RankedPage{Hits: len(hits), Page: test.page, More: !test.all}, nil
			}, func(start, end int) (kept, gone int, err error) {
				for _, hit := range hits[start:end] {
					switch {
					case hit >= 0:
						got, kept = append(got, hit), kept+1
					case hit != -1:
						gone++
					}
				}
				return kept, gone, nil
			}))
			require.Equal(t, test.want, got)
			require.Equal(t, test.asked, asked)
		})
	}
	failure := errors.New("not read")
	require.ErrorIs(t, AnswerHits(func(int) (RankedPage, error) { return RankedPage{}, failure }, nil), failure)
	require.ErrorIs(t, AnswerHits(func(int) (RankedPage, error) { return RankedPage{Hits: 1, Page: 1}, nil },
		func(int, int) (int, int, error) { return 0, 0, failure }), failure)
}
