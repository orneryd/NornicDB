package cypher

import "slices"

// boundedQueue keeps the first limit of the items offered to it, as GDS's bounded
// priority queues do, whose rule for equal items shows in the results. An item
// goes where a binary search among the kept ones ends, which for an equal one is
// wherever the search meets it. The last one makes room, and an item that is not
// before it stays out. The kept ones lie in blocks, so that an insertion moves
// no more than one block.
type boundedQueue[T any] struct {
	limit     int
	itemBytes int64
	order     func(a, b T) int

	blocks  [][]T // none is empty, except the only one
	starts  []int // the place of each block's first item
	size    int
	counted int // the items for which memory was counted
}

// boundedQueueBlock is the number of items at which a block is split in two.
const boundedQueueBlock = 1024

// clear empties the queue for new items.
func (q *boundedQueue[T]) clear() {
	if q.size > 0 {
		q.blocks, q.starts, q.size = q.blocks[:1], q.starts[:1], 0
		q.blocks[0] = q.blocks[0][:0]
	}
}

// offer gives the queue an item, and reports the caller's cancellation.
func (q *boundedQueue[T]) offer(work *algorithmWork, memory *memoryAccount, item T) error {
	if err := work.charge(); err != nil {
		return err
	}
	if q.size == q.limit && q.order(item, *q.at(q.size - 1)) >= 0 {
		return nil
	}
	place, end := 0, q.size
	for place < end {
		middle := (place + end - 1) / 2
		difference := q.order(*q.at(middle), item)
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
	if q.size == q.limit {
		q.dropLast()
	}
	q.insert(place, item)
	if q.size <= q.counted {
		return nil
	}
	q.counted = q.size
	return memory.grow(q.itemBytes)
}

// all gives the kept items in order.
func (q *boundedQueue[T]) all(yield func(T) bool) {
	for _, block := range q.blocks {
		for _, item := range block {
			if !yield(item) {
				return
			}
		}
	}
}

// at is the item at a place.
func (q *boundedQueue[T]) at(place int) *T {
	if len(q.blocks) == 1 {
		return &q.blocks[0][place]
	}
	block := q.blockOf(place)
	return &q.blocks[block][place-q.starts[block]]
}

// blockOf is the block that has a place, the last one for the place after all.
func (q *boundedQueue[T]) blockOf(place int) int {
	block, first := slices.BinarySearch(q.starts, place)
	if !first {
		block--
	}
	return block
}

func (q *boundedQueue[T]) insert(place int, item T) {
	if len(q.blocks) == 0 {
		q.blocks, q.starts = [][]T{nil}, []int{0}
	}
	number := q.blockOf(place)
	block := slices.Insert(q.blocks[number], place-q.starts[number], item)
	q.blocks[number] = block
	for later := number + 1; later < len(q.starts); later++ {
		q.starts[later]++
	}
	q.size++
	if len(block) < boundedQueueBlock {
		return
	}
	const half = boundedQueueBlock / 2
	q.blocks[number] = block[:half]
	q.blocks = slices.Insert(q.blocks, number+1, append(make([]T, 0, boundedQueueBlock), block[half:]...))
	q.starts = slices.Insert(q.starts, number+1, q.starts[number]+half)
}

func (q *boundedQueue[T]) dropLast() {
	last := len(q.blocks) - 1
	q.blocks[last] = q.blocks[last][:len(q.blocks[last])-1]
	if len(q.blocks[last]) == 0 && last > 0 {
		q.blocks, q.starts = q.blocks[:last], q.starts[:last]
	}
	q.size--
}
