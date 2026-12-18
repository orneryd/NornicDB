package fn

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// RegexReplace applies Java Matcher replacement syntax to a compiled
// expression. Cypher string.regexReplace and APOC share the expansion rules,
// including rejecting invalid group references only on a match.
func RegexReplace(re *regexp.Regexp, text, replacement string) (string, error) {
	m, err := newRegexMatches(re, text)
	if err != nil {
		return "", err
	}
	re = m.re
	if !m.standard() {
		var out []byte
		var template string
		end := -1
		err = m.each(func(match []int) error {
			if end < 0 {
				var e error
				template, e = javaReplacementTemplate(replacement, re)
				if e != nil {
					return e
				}
				end = 0
			}
			out = append(out, text[end:match[0]]...)
			out = re.ExpandString(out, template, text, match)
			end = match[1]
			return nil
		})
		if err != nil {
			return "", err
		}
		if end < 0 {
			return text, nil
		}
		return string(append(out, text[end:]...)), nil
	}
	if !strings.ContainsAny(replacement, "$\\") {
		return re.ReplaceAllLiteralString(text, replacement), nil
	}
	if !re.MatchString(text) {
		return text, nil
	}
	template, err := javaReplacementTemplate(replacement, re)
	if err != nil {
		return "", err
	}
	return re.ReplaceAllString(text, template), nil
}

// javaReplacementTemplate turns a Java Matcher replacement into a Go
// Regexp.Expand template: $n takes as many digits as name an existing group
// (Java's rule), ${name} a named group, a backslash escapes the next
// character, and a literal $ is written $$. A reference Java rejects (no
// such group, a $ naming nothing, a trailing backslash) is Neo4j's
// ExecutionFailed with Java's message.
func javaReplacementTemplate(replacement string, re *regexp.Regexp) (string, error) {
	fail := func(message localization.Message) (string, error) {
		return "", localization.NewLocalizedError(string(message.ID), message, nil)
	}
	var template strings.Builder
	for index := 0; index < len(replacement); index++ {
		character := replacement[index]
		switch {
		case character == '\\':
			if index++; index >= len(replacement) {
				return fail(localization.CypherCoreRegexReplacementEscapeMissing())
			}
			if replacement[index] == '$' {
				template.WriteString("$$")
			} else {
				template.WriteByte(replacement[index])
			}
		case character != '$':
			template.WriteByte(character)
		case index+1 >= len(replacement):
			return fail(localization.CypherCoreRegexReplacementGroupIndexMissing())
		case replacement[index+1] == '{':
			end := strings.IndexByte(replacement[index:], '}')
			if end < 0 {
				return fail(localization.CypherCoreRegexReplacementNamedGroupUnterminated())
			}
			name := replacement[index+2 : index+end]
			if re.SubexpIndex(name) < 0 {
				return fail(localization.CypherCoreRegexReplacementNoNamedGroup(name))
			}
			template.WriteString("${" + name + "}")
			index += end
		case replacement[index+1] >= '0' && replacement[index+1] <= '9':
			group := int(replacement[index+1] - '0')
			if group > re.NumSubexp() {
				return fail(localization.CypherCoreRegexReplacementNoGroup(group))
			}
			end := index + 2
			for end < len(replacement) && replacement[end] >= '0' && replacement[end] <= '9' {
				next := group*10 + int(replacement[end]-'0')
				if next > re.NumSubexp() {
					break
				}
				group = next
				end++
			}
			template.WriteString("${" + strconv.Itoa(group) + "}")
			index = end - 1
		default:
			return fail(localization.CypherCoreRegexReplacementIllegalGroupReference())
		}
	}
	return template.String(), nil
}
