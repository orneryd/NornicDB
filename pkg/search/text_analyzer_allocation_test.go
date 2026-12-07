package search

import (
	"strings"
	"testing"
	"unicode"

	"github.com/stretchr/testify/require"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

func TestBM25TokenizationMatchesPersistedContract(t *testing.T) {
	var ascii strings.Builder
	for c := byte(0); c < 128; c++ {
		ascii.WriteByte('A')
		ascii.WriteByte(c)
		ascii.WriteByte('9')
	}
	analyzer := DefaultTextAnalyzer()
	for _, input := range []string{"", "   ", "aB_32...C", ascii.String(), "é\u0301 ½ ＡK ß 東京", "x\xffY", ascii.String() + "ß"} {
		want := strings.FieldsFunc(cases.Fold().String(norm.NFKC.String(input)), func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r) && !unicode.IsMark(r)
		})
		require.Equal(t, want, analyzer.Analyze(input))
	}
}

func TestBM25LowercaseDocumentAllocatesOnlyTokenSlice(t *testing.T) {
	input := strings.Repeat("name_value 42 ", 1024)
	analyzer := DefaultTextAnalyzer()
	var words []string
	allocs := testing.AllocsPerRun(10, func() { words = analyzer.Analyze(input) })
	require.Len(t, words, 3072)
	require.LessOrEqual(t, allocs, 1.0)
}
