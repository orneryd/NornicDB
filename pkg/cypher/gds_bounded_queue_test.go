package cypher

import (
	"cmp"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// simpleQueue is GDS's bounded priority queue as it is written there: one sorted
// array, a binary search, and an insertion that moves everything behind it.
func simpleQueue[T any](items []T, limit int, order func(a, b T) int) []T {
	kept := make([]T, 0, min(len(items), limit)+1)
	for _, item := range items {
		if len(kept) == limit && order(item, kept[limit-1]) >= 0 {
			continue
		}
		place, end := 0, len(kept)
		for place < end {
			middle := (place + end - 1) / 2
			difference := order(kept[middle], item)
			if difference == 0 {
				place = middle
				break
			}
			if difference < 0 {
				place = middle + 1
			} else {
				end = middle
			}
		}
		kept = slices.Insert(kept, place, item)
		kept = kept[:min(len(kept), limit)]
	}
	return kept
}

// The queue in blocks keeps the same items in the same order as the simple one,
// whatever ties there are and wherever the limit lies.
func TestBoundedQueueAsTheSimpleOne(t *testing.T) {
	random := rand.New(rand.NewSource(431))
	work, memory := algorithmWorkFor(t.Context()), memoryAccount{}
	blocks := 0
	for number := 0; number < 6000; number++ {
		size := 1 + random.Intn(200)
		if number%20 == 0 {
			size = 1 + random.Intn(8*boundedQueueBlock)
		}
		limit := 1 + random.Intn(size+size/4+1)
		switch number % 7 {
		case 0:
			limit = 1
		case 1:
			limit = size + 1 + random.Intn(3)
		case 2:
			limit = min(10, size)
		}
		scores := 1 + random.Intn(1+[]int{0, 3, 50, size}[random.Intn(4)]) // from one score for all to hardly a tie
		items := make([]similarityScore, size)
		for i := range items {
			items[i] = similarityScore{target: i, similarity: float64(random.Intn(scores)) / float64(scores)}
		}
		order := func(a, b similarityScore) int { return cmp.Compare(b.similarity, a.similarity) }
		if number%2 == 1 {
			order = func(a, b similarityScore) int { return cmp.Compare(a.similarity, b.similarity) }
		}
		queue := boundedQueue[similarityScore]{limit: limit, order: order}
		for round := 0; round < 2; round++ { // the second time in a queue that was cleared
			queue.clear()
			for _, item := range items {
				require.NoError(t, queue.offer(&work, &memory, item))
			}
			got, want := slices.Collect(queue.all), simpleQueue(items, limit, order)
			if !slices.Equal(want, got) {
				t.Fatalf("case %d: size %d, limit %d, %d scores, round %d", number, size, limit, scores, round)
			}
			blocks = max(blocks, len(queue.blocks))
		}
	}
	require.Greater(t, blocks, 5, "the large cases fill several blocks")
}
