package saga

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Only correct a complete definition target. Keep identifiers with digits
// exact, and require enough characters to survive a transposition.
func glossaryTypoTarget(term string) string {
	for _, article := range []string{"a ", "an ", "the "} {
		if rest, ok := strings.CutPrefix(term, article); ok {
			term = rest
			break
		}
	}
	if len(term) > 96 || utf8.RuneCountInString(term) < 8 ||
		strings.Count(term, " ") >= 6 || strings.IndexFunc(term, unicode.IsDigit) >= 0 {
		return ""
	}
	return term
}

// Trigram overlap only selects candidates. Verify a single letter edit
// in one word; a shared suffix alone is insufficient.
func glossaryNear(target, term string) bool {
	if len(term) > 96 || strings.IndexFunc(term, unicode.IsDigit) >= 0 {
		return false
	}
	a, b := strings.Fields(target), strings.Fields(term)
	if len(a) != len(b) {
		return false
	}
	changed := false
	for i := range a {
		if a[i] == b[i] {
			continue
		}
		if changed || !oneLetterEdit([]rune(a[i]), []rune(b[i])) {
			return false
		}
		changed = true
	}
	return changed
}

func oneLetterEdit(a, b []rune) bool {
	if len(a) > len(b) {
		a, b = b, a
	}
	if len(a) < 4 || len(b)-len(a) > 1 {
		return false
	}
	for len(a) > 0 && a[0] == b[0] {
		a, b = a[1:], b[1:]
	}
	if len(a) < len(b) {
		return slices.Equal(a, b[1:])
	}
	return len(a) > 0 && (slices.Equal(a[1:], b[1:]) ||
		len(a) > 1 && a[0] == b[1] && a[1] == b[0] && slices.Equal(a[2:], b[2:]))
}
