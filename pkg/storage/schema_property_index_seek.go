package storage

import (
	"context"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"reflect"
	"sort"
)

// propertyIndexKeyKinds records which kinds of key a property index's sorted
// keys hold, and so whether binary search finds a bound in the order
// compareSchemaIndexValues sorted them in (sortedKeyRangeLocked). That order
// agrees with Cypher's comparison within one kind: strings by code point, and
// numbers by exact value (compareConstraintNumbers), as Cypher compares stored
// numbers (compareCypherNumbersExactly), integers beyond 2^53 and floats
// included. A string and a number, a boolean or NaN don't compare
// consistently, and an index holding them is never narrowed.
type propertyIndexKeyKinds struct {
	strings   bool // every key is a string
	numbers   bool // every key is a number other than NaN
	hasKeys   bool
	unordered bool // nonnull memberships the index cannot value-order
}

func newPropertyIndexKeyKinds(keys []interface{}) propertyIndexKeyKinds {
	kinds := propertyIndexKeyKinds{strings: true, numbers: true, hasKeys: len(keys) > 0}
	for _, key := range keys {
		kinds.unordered = kinds.unordered || unorderedIndexMembership(key)
		isString, isNumber := indexValueKinds(key)
		kinds.strings = kinds.strings && isString
		kinds.numbers = kinds.numbers && isNumber
	}
	return kinds
}

// indexValueKinds classifies one index key or range bound.
func indexValueKinds(value interface{}) (isString, isNumber bool) {
	switch typed := value.(type) {
	case string:
		return true, false
	case bool:
		return false, false
	case float32:
		return false, !math.IsNaN(float64(typed))
	case float64:
		return false, !math.IsNaN(typed)
	}
	reflected := reflect.ValueOf(value)
	return false, reflected.CanInt() || reflected.CanUint()
}

// seekable reports whether a bound can be found by binary search in keys of
// these kinds.
func (kinds propertyIndexKeyKinds) seekable(bound interface{}) bool {
	if !kinds.hasKeys {
		return false
	}
	isString, isNumber := indexValueKinds(bound)
	return kinds.strings && isString || kinds.numbers && isNumber
}

// propertyIndexKeyPosition is the one binary search over a sorted key view: the
// index of the first key that follows target in compareSchemaIndexValues order,
// or at target itself when includeEqual is set. Views of unorderable mixed
// kinds are never searched; callers that must advance through them scan in walk
// order instead.
func propertyIndexKeyPosition(keys []interface{}, target interface{}, includeEqual bool) int {
	return sort.Search(len(keys), func(i int) bool {
		order := compareSchemaIndexValues(keys[i], target)
		return order > 0 || order == 0 && includeEqual
	})
}

// sortedKeyRangeLocked returns the sorted non-null keys of idx that bounds
// allows, as a view of the shared cache the caller must not modify. A bound
// is found by binary search when the keys and the bound are of one kind
// (propertyIndexKeyKinds); otherwise it isn't applied, and narrowed is false
// for it. Keys outside the returned range fail the bound; the caller still
// tests the bound on the keys returned when narrowed is false.
// Caller holds idx.mu as sortedKeysViewLocked requires.
func (idx *PropertyIndex) sortedKeyRangeLocked(ctx context.Context, bounds PropertyIndexBounds) (keys []interface{}, narrowed bool, err error) {
	keys, kinds, err := idx.sortedKeysViewLocked(ctx)
	if err != nil {
		return nil, false, err
	}
	return propertyIndexKeyRange(ctx, keys, kinds, bounds)
}

// propertyIndexKeyRange is shared by cached committed keys and a private
// committed/pending key union. Only comparable homogeneous kinds can narrow.
func propertyIndexKeyRange(ctx context.Context, keys []interface{}, kinds propertyIndexKeyKinds, bounds PropertyIndexBounds) ([]interface{}, bool, error) {
	low, high := 0, len(keys)
	lowerApplied, upperApplied := !bounds.HasLower, !bounds.HasUpper
	if bounds.HasLower && kinds.seekable(bounds.Lower) {
		low = propertyIndexKeyPosition(keys, bounds.Lower, bounds.LowerInclusive)
		lowerApplied = true
	}
	if bounds.HasUpper && kinds.seekable(bounds.Upper) {
		high = propertyIndexKeyPosition(keys, bounds.Upper, !bounds.UpperInclusive)
		upperApplied = true
	}
	if high < low {
		high = low
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	return keys[low:high], lowerApplied && upperApplied, nil
}
