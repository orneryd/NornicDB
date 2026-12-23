package text

import (
	"strings"
	"testing"
)

// TestN15268RegexConvenienceSignatures keeps the legacy exported Split and
// Replace signatures available while the checked variants carry malformed
// patterns to registered query calls as function errors.
func TestN15268RegexConvenienceSignatures(t *testing.T) {
	if got := strings.Join(Split("a1b2c", "[0-9]"), "|"); got != "a|b|c" {
		t.Fatalf("Split = %q, want a|b|c", got)
	}
	if got := strings.Join(Split("a,,b,", ","), "|"); got != "a||b" {
		t.Fatalf("Split trailing empties = %q, want a||b", got)
	}
	if got := Replace("a1b2", "([0-9])", "[$1]"); got != "a[1]b[2]" {
		t.Fatalf("Replace = %q, want a[1]b[2]", got)
	}
	if parts, err := SplitChecked("a1b2c", "["); err == nil || parts != nil {
		t.Fatalf("SplitChecked invalid pattern = %v, %v; want nil parts and an error", parts, err)
	}
	if value, err := ReplaceChecked("abc", "[", "X"); err == nil || value != "" {
		t.Fatalf("ReplaceChecked invalid pattern = %q, %v; want empty value and an error", value, err)
	}
	if len(Split("a1b2c", "[")) != 0 || Replace("abc", "[", "X") != "" {
		t.Fatal("unchecked adapters must not return partial malformed-pattern results")
	}
}

func TestReplaceCheckedMatcherGroups(t *testing.T) {
	for _, tc := range []struct {
		input, pattern, replacement, want string
		invalid                           bool
	}{
		{"a1", "([0-9])", "$10", "a10", false},
		{"a1", "([0-9])", "$1abc", "a1abc", false},
		{"a1", "([0-9])", "\\$1", "a$1", false},
		{"a1", "(?<d>[0-9])", "${d}", "a1", false},
		{"a1", "x", "$9", "a1", false},
		{"a1", "([0-9])", "$2", "", true},
	} {
		got, err := ReplaceChecked(tc.input, tc.pattern, tc.replacement)
		if (err != nil) != tc.invalid || got != tc.want {
			t.Errorf("%q %q got %q, %v; want %q, invalid=%v", tc.pattern, tc.replacement, got, err, tc.want, tc.invalid)
		}
	}
}
