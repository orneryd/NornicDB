//go:build !linux || nommap

package search

// vectorPageInMemory is nil where the system is not asked what is in memory: exact
// searches read the vectors themselves.
var vectorPageInMemory func(data []byte, at int) bool
