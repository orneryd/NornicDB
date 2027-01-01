//go:build !race

package embed

// The race detector makes allocations larger, so their limits are not checked with it.
const embedRaceEnabled = false
