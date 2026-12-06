package search

import (
	"math/rand"
	"sort"
	"testing"
)

func TestTopKScoreRowStackCapacity(t *testing.T) {
	rng := rand.New(rand.NewSource(19))
	for _, n := range []int{1, 9, 512, 2048} {
		for _, k := range []int{1, 10, 128, 256, 257, 512} {
			row := make([]float32, n)
			order := make([]int, n)
			for i := range row {
				row[i] = float32(rng.Intn(17))
				order[i] = i
			}
			sort.Slice(order, func(i, j int) bool {
				if row[order[i]] == row[order[j]] {
					return order[i] < order[j]
				}
				return row[order[i]] > row[order[j]]
			})
			ids, ds := topKScoreRow(row, k)
			if len(ids) != min(k, n) {
				t.Fatal("length")
			}
			for i := range ids {
				if int(ids[i]) != order[i] || ds[i] != 1-row[order[i]] {
					t.Fatal("ranking")
				}
			}
		}
	}
}
