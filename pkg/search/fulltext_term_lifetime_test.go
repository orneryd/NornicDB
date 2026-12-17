package search

import (
	"strings"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/require"
)

func TestTermKeyDoesNotRetainRemovedDocument(t *testing.T) {
	idx := NewFulltextIndexV2WithAnalyzer(nil)
	first := strings.Repeat("shared ", 4096)
	idx.Index("a", first, nil, nil, false)
	idx.Index("b", "shared", nil, nil, false)
	idx.Remove("a")
	require.Len(t, idx.Search("shared", 10), 1)
	for term := range idx.termIndex {
		require.Equal(t, "shared", term)
		addr := uintptr(unsafe.Pointer(unsafe.StringData(term)))
		base := uintptr(unsafe.Pointer(unsafe.StringData(first)))
		require.False(t, addr >= base && addr < base+uintptr(len(first)), "shared term pins removed source text")
	}
}
