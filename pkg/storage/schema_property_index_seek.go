package storage

import (
	"context"
	"sort"
)

// propertyIndexKeyPosition is the one binary search over a sorted key view: the
// index of the first key that follows target in compareSchemaIndexValues order,
// or at target itself when includeEqual is set.
func propertyIndexKeyPosition(keys []interface{}, target interface{}, includeEqual bool) int {
	return sort.Search(len(keys), func(i int) bool {
		order := compareSchemaIndexValues(keys[i], target)
		return order > 0 || order == 0 && includeEqual
	})
}

// sortedKeyRangeLocked returns the sorted non-null keys of idx that bounds
// allows, as a view of the shared cache the caller must not modify.
// Caller holds idx.mu as sortedKeysViewLocked requires.
func (idx *PropertyIndex) sortedKeyRangeLocked(ctx context.Context, bounds PropertyIndexBounds) ([]interface{}, error) {
	keys, err := idx.sortedKeysViewLocked(ctx)
	if err != nil {
		return nil, err
	}
	return propertyIndexKeyRange(ctx, keys, bounds)
}

// propertyIndexKeyRange narrows a sorted key view to bounds. A key of another
// type than a bound never falls within it (PropertyIndexBounds), so a side
// without a bound ends where the type of the other side's bound does, and two
// bounds of different types leave nothing. Neither does NaN, which nothing
// compares with, although it has its place in the order.
func propertyIndexKeyRange(ctx context.Context, keys []interface{}, bounds PropertyIndexBounds) ([]interface{}, error) {
	if !bounds.bounded() {
		return keys, ctx.Err()
	}
	rank := indexValueRank(bounds.Lower)
	if !bounds.HasLower {
		rank = indexValueRank(bounds.Upper)
	}
	if rank == indexRankNaN || bounds.HasLower && bounds.HasUpper && rank != indexValueRank(bounds.Upper) {
		return nil, ctx.Err()
	}
	var low, high int
	if bounds.HasLower {
		low = propertyIndexKeyPosition(keys, bounds.Lower, bounds.LowerInclusive)
	} else {
		low = sort.Search(len(keys), func(i int) bool { return indexValueRank(keys[i]) >= rank })
	}
	if bounds.HasUpper {
		high = propertyIndexKeyPosition(keys, bounds.Upper, !bounds.UpperInclusive)
	} else {
		high = sort.Search(len(keys), func(i int) bool { return indexValueRank(keys[i]) > rank })
	}
	return keys[low:max(low, high)], ctx.Err()
}
