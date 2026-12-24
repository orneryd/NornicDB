package idorder

import (
	"cmp"
	"fmt"
	"math/rand"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

// Sorting by the numbers, and by the text where they are equal, is sorting by
// the text.
func TestPrefixesOrderAsTheText(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	numbered, spread := make([]string, 500), make([]string, 500)
	for index := range numbered {
		numbered[index] = fmt.Sprintf("db:passage-%d", random.Intn(3000))
		spread[index] = fmt.Sprintf("%08x-%x", random.Uint32(), random.Uint64())
	}
	for name, ids := range map[string][]string{
		"none":                  nil,
		"one":                   {"a"},
		"same":                  {"a", "a", "a"},
		"a prefix of the other": {"abcdefghij", "abc", "abcdefghijk", "abc\x00", "abd", ""},
		"zero bytes":            {"x\x00\x00", "x", "x\x00", "x\x00\x00\x00\x00\x00\x00\x00\x00\x01"},
		"high bytes":            {"\xff\xff", "\xff", "~", "\xc3\xa4"},
		"numbered":              numbered,
		"spread":                spread,
	} {
		t.Run(name, func(t *testing.T) {
			shared, numbers := Prefixes(len(ids), func(index int) string { return ids[index] })
			order := make([]int, len(ids))
			for index := range order {
				order[index] = index
				require.Equal(t, shared, ids[index][:len(shared)])
			}
			slices.SortFunc(order, func(left, right int) int {
				if byNumber := cmp.Compare(numbers[left], numbers[right]); byNumber != 0 {
					return byNumber
				}
				return cmp.Compare(ids[left], ids[right])
			})
			got := make([]string, len(ids))
			for position, index := range order {
				got[position] = ids[index]
			}
			want := slices.Sorted(slices.Values(ids))
			require.ElementsMatch(t, want, got)
			require.True(t, slices.IsSorted(got))
		})
	}
}
