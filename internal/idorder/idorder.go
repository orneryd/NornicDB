// Package idorder orders many identifiers without comparing their text each time.
package idorder

import (
	"encoding/binary"
	"strings"
)

// Prefixes returns the text every one of count identifiers starts with, and for
// each the next eight bytes as a number. Two identifiers whose numbers differ
// are ordered as their numbers are; with equal numbers their text decides.
// Identifiers of one kind share a long prefix, or differ early, so a sort by
// these numbers seldom reads the text again.
func Prefixes(count int, at func(index int) string) (shared string, numbers []uint64) {
	if count == 0 {
		return "", nil
	}
	shared = at(0)
	for index := 1; index < count && shared != ""; index++ {
		id := at(index)
		if strings.HasPrefix(id, shared) {
			continue
		}
		common := 0
		for common < min(len(shared), len(id)) && shared[common] == id[common] {
			common++
		}
		shared = shared[:common]
	}
	numbers = make([]uint64, count)
	for index := range numbers {
		var next [8]byte
		copy(next[:], at(index)[len(shared):])
		numbers[index] = binary.BigEndian.Uint64(next[:])
	}
	return shared, numbers
}
