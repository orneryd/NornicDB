package storage

import "context"

// largestExactInteger is the largest number up to which every integer has a float64 of its own.
const largestExactInteger = 1 << 53

// storedValueLocked is the value that the store holds for every node filed under key in an index on
// one property, and the one place that says which values an index can tell: texts, truth values, and
// integers, for which the key is the same as for a fraction of their value, as long as no fraction was
// ever filed (fileValueLocked). It reports false for any other key, and the records tell those: one
// key can stand for values that are stored apart, such as 1 and 1.0 or points with 0 and -0. The
// caller holds idx.mu.
func (idx *CompositeIndex) storedValueLocked(key any) (any, bool) {
	switch key := key.(type) {
	case string, bool:
		return key, true
	case float64:
		if !idx.fractions && key >= -largestExactInteger && key <= largestExactInteger {
			return int64(key), true
		}
	}
	return nil, false
}

// filingKey is the key that a value of an index on one property is filed under, with what the index
// has to know of the value beside it. Only keyToFile makes one, so nobody files a value without that.
type filingKey struct {
	key      any
	fraction bool // a number that is of no integer type
}

// keyToFile makes the key of a value that is going to be filed. Null has none. Lookups use
// indexValueKey.
func keyToFile(ctx context.Context, value any) (filingKey, bool, error) {
	key, ok, err := indexNonNilMembershipKey(ctx, value)
	made := filingKey{key: key}
	if _, number := key.(float64); number {
		switch value.(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		default:
			made.fraction = true
		}
	}
	return made, ok, err
}
