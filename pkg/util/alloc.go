package util

const (
	maxIntValue        = int(^uint(0) >> 1)
	MaxPreallocHintCap = 1 << 16
	maxLimitHintCap    = 1000
)

// SafeIntProduct multiplies two positive ints and reports whether the result fits in int.
func SafeIntProduct(a, b int) (int, bool) {
	if a < 0 || b < 0 {
		return 0, false
	}
	if a == 0 || b == 0 {
		return 0, true
	}
	if a > maxIntValue/b {
		return 0, false
	}
	return a * b, true
}

// SafeIntAdd adds two non-negative ints and reports whether the result fits in int.
func SafeIntAdd(a, b int) (int, bool) {
	if a < 0 || b < 0 {
		return 0, false
	}
	if a > maxIntValue-b {
		return 0, false
	}
	return a + b, true
}

// SafeIntSum adds non-negative ints and reports whether the result fits in int.
func SafeIntSum(values ...int) (int, bool) {
	total := 0
	for _, value := range values {
		next, ok := SafeIntAdd(total, value)
		if !ok {
			return 0, false
		}
		total = next
	}
	return total, true
}

// SaturatingAdd is a+b, or the largest int if the sum of two positive ints does
// not fit: the end of a page that a request may put as far away as it likes.
func SaturatingAdd(a, b int) int {
	if a > 0 && b > maxIntValue-a {
		return maxIntValue
	}
	return a + b
}

// SafePreallocCap bounds slice capacity hints by caller-provided limits and a hard ceiling.
// It is intended for make(..., 0, cap) sites where correctness does not depend on the exact hint.
func SafePreallocCap(requested int, bounds ...int) int {
	if requested <= 0 {
		return 0
	}
	capHint := requested
	for _, bound := range bounds {
		if bound < 0 {
			continue
		}
		if capHint > bound {
			capHint = bound
		}
	}
	if capHint > MaxPreallocHintCap {
		capHint = MaxPreallocHintCap
	}
	return capHint
}

// LimitCap is the room to reserve for the results of a request that asks for at
// most limit of them (LIMIT, SKIP plus LIMIT, k, count). How many come is not
// known yet, so the number asked for reserves no more than a small first room,
// and the list grows with what comes. bounds are numbers of results known to be
// the most that can come.
func LimitCap(limit int, bounds ...int) int {
	return SafePreallocCap(min(limit, maxLimitHintCap), bounds...)
}

// SafePreallocProduct multiplies two non-negative ints for a capacity hint and clamps the result.
func SafePreallocProduct(a, b int, bounds ...int) int {
	if product, ok := SafeIntProduct(a, b); ok {
		return SafePreallocCap(product, bounds...)
	}
	return SafePreallocCap(maxIntValue, bounds...)
}

// SafePreallocSum adds two non-negative ints for a capacity hint and clamps the result.
func SafePreallocSum(a, b int, bounds ...int) int {
	if sum, ok := SafeIntAdd(a, b); ok {
		return SafePreallocCap(sum, bounds...)
	}
	return SafePreallocCap(maxIntValue, bounds...)
}
