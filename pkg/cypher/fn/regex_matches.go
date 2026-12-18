package fn

import (
	"regexp"
	"regexp/syntax"
	"strings"
	"unicode/utf8"
)

// Java Matcher.find retries at the end of a consuming match, even if the
// next match is empty. Go's FindAll, Split and ReplaceAll suppress that
// match. Use the standard library fast path when this distinction cannot
// arise. The compiled regex may be shared by concurrent queries.
type regexMatches struct {
	re           *regexp.Regexp
	text         string
	finalBreak   int
	needsContext bool
}

func newRegexMatches(re *regexp.Regexp, text string) (regexMatches, error) {
	pattern := re.String()
	m := regexMatches{re: re, text: text, finalBreak: len(text)}
	if strings.Contains(pattern, ".") && strings.ContainsAny(text, "\r\u0085\u2028\u2029") {
		tree, err := syntax.Parse(pattern, syntax.Perl)
		if err != nil {
			return m, err
		}
		if javaDots(tree) {
			m.re, err = regexp.Compile(tree.String())
			if err != nil {
				return m, err
			}
		}
	}
	if strings.Contains(pattern, "$") && len(text) > 0 {
		last, width := utf8.DecodeLastRuneInString(text)
		if strings.ContainsRune("\r\n\u0085\u2028\u2029", last) {
			tree, err := syntax.Parse(pattern, syntax.Perl)
			if err != nil {
				return m, err
			}
			if hasDollar(tree) {
				m.finalBreak -= width
				if strings.HasSuffix(text, "\r\n") {
					m.finalBreak--
				}
			}
		}
	}
	m.needsContext = strings.Contains(pattern, "^") || strings.Contains(pattern, `\A`) || strings.Contains(pattern, `\b`) || strings.Contains(pattern, `\B`)
	return m, nil
}

// Transform parsed wildcards only. Escaped dots, character classes and
// dot-all groups retain their original meaning.
func javaDots(r *syntax.Regexp) bool {
	if r.Op == syntax.OpAnyCharNotNL {
		r.Op = syntax.OpCharClass
		r.Rune = []rune{0, 9, 11, 12, 14, 0x84, 0x86, 0x2027, 0x202a, utf8.MaxRune}
		return true
	}
	changed := false
	for _, sub := range r.Sub {
		changed = javaDots(sub) || changed
	}
	return changed
}

func hasDollar(r *syntax.Regexp) bool {
	if r.Op == syntax.OpEndText && r.Flags&syntax.WasDollar != 0 {
		return true
	}
	for _, sub := range r.Sub {
		if hasDollar(sub) {
			return true
		}
	}
	return false
}

func (m regexMatches) standard() bool {
	return m.finalBreak == len(m.text) && !m.re.MatchString("") && !strings.Contains(m.re.String(), `\b`)
}

func (m regexMatches) each(visit func([]int) error) error {
	var after *regexp.Regexp
	for pos := 0; pos <= len(m.text); {
		start := pos
		re := m.re
		if pos > 0 && m.needsContext {
			// Include one preceding rune to preserve ^ and word boundaries when
			// searching a suffix. The noncapturing prefix leaves group numbers intact.
			if after == nil {
				tree, err := syntax.Parse(re.String(), syntax.Perl)
				if err != nil {
					return err
				}
				after, err = regexp.Compile(`(?s:.)(?:` + tree.String() + `)`)
				if err != nil {
					return err
				}
			}
			_, width := utf8.DecodeLastRuneInString(m.text[:pos])
			start -= width
			re = after
		}
		match := re.FindStringSubmatchIndex(m.text[start:])
		// Java's $ also matches immediately before a final line terminator.
		if pos <= m.finalBreak && m.finalBreak < len(m.text) && (match == nil || start+match[1] >= m.finalBreak) {
			if alt := re.FindStringSubmatchIndex(m.text[start:m.finalBreak]); alt != nil && (match == nil || alt[0] < match[0]) {
				match = alt
			}
		}
		if match == nil {
			return nil
		}
		for i, v := range match {
			if v >= 0 {
				match[i] += start
			}
		}
		if re == after {
			_, width := utf8.DecodeRuneInString(m.text[match[0]:])
			match[0] += width
		}
		if err := visit(match); err != nil {
			return err
		}
		pos = match[1]
		if pos == match[0] {
			if pos == len(m.text) {
				break
			}
			_, width := utf8.DecodeRuneInString(m.text[pos:])
			pos += width
		}
	}
	return nil
}

// RegexSplit splits at Java-style match boundaries, retaining trailing
// empty fields for the caller to apply its own split limit.
func RegexSplit(re *regexp.Regexp, text string) ([]string, error) {
	m, err := newRegexMatches(re, text)
	if err != nil {
		return nil, err
	}
	if m.standard() {
		return m.re.Split(text, -1), nil
	}
	var fields []string
	end := 0
	err = m.each(func(match []int) error {
		if match[1] != 0 {
			fields = append(fields, text[end:match[0]])
			end = match[1]
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return append(fields, text[end:]), nil
}
