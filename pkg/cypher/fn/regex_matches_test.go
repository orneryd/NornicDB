package fn

import (
	"regexp"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRegexMatcherFind(t *testing.T) {
	for _, tc := range []struct{ pattern, text, replacement, want string }{
		{"a*", "abc", "X", "XXbXcX"},
		{"(a)?(b)?", "abc", "<$1$2>", "<ab><>c<>"},
		{"(?<a>a)?", "ab", "<${a}>", "<a><>b<>"},
		{"^|a*", "abc", "X", "XaXbXcX"},
		{`\b|a`, "abc", "X", "XabcX"},
		{"a*", "aé", "X", "XXéX"},
		{"a*", "", "X", "X"},
		{"b$", "ab\r\n", "X", "aX\r\n"},
		{"^|$", "abc\n", "X", "XabcX\nX"},
		{`\$`, "a$\n", "X", "aX\n"},
		{"^.*$", "a\r\n", "X", "X\r\n"},
		{"(?s:.)", "a\r\n", "X", "XXX"},
		{"[.]|b.", "a.b\r", "X", "aXb\r"},
		{"(a).", "ab\u2028", "$1", "a\u2028"},
		{"a.", "a\u0085", "$7", "a\u0085"},
		{"a?", "ba", "X", "XbXX"},
	} {
		t.Run(tc.pattern+"/"+tc.text, func(t *testing.T) {
			re := regexp.MustCompile(tc.pattern)
			got, err := RegexReplace(re, tc.text, tc.replacement)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.pattern, re.String())
		})
	}
	_, err := RegexReplace(regexp.MustCompile("a*"), "b", "$9")
	require.Error(t, err)
}

func TestRegexSplitFields(t *testing.T) {
	for _, tc := range []struct {
		pattern, text string
		fields        []string
	}{
		{"a*", "abc", []string{"", "", "b", "c", ""}},
		{"^|$", "ab\r\n", []string{"ab", "\r\n", ""}},
		{"x+", "αxxβx", []string{"α", "β", ""}},
		{"a?", "é", []string{"é", ""}},
		{"a+", "b", []string{"b"}},
	} {
		got, err := RegexSplit(regexp.MustCompile(tc.pattern), tc.text)
		require.NoError(t, err)
		require.Equal(t, tc.fields, got)
	}
}
