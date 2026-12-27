package cypher

import (
	"strings"

	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// A bracket in endpoint position refers to an edge. It does not declare
// the intervening relationship, whose type, direction and variable are independent.
func edgeEndpointName(text string) (string, bool) {
	name, end := edgeEndpointAt(text, 0)
	return name, end >= 0 && end == len(text)-1
}

// edgeEndpointAt accepts one bracketed variable and returns its closing
// offset. Lists, subscripts and connector details are separate productions.
func edgeEndpointAt(text string, open int) (string, int) {
	if open < 0 || open >= len(text) || text[open] != '[' {
		return "", -1
	}
	name, ok := cyphertext.ScanIdentifier(text, queryGapEnd(text, open+1))
	if !ok {
		return "", -1
	}
	end := queryGapEnd(text, name.End)
	if end >= len(text) || text[end] != ']' {
		return "", -1
	}
	return name.Value, end
}

func patternEndpointEnd(text string, at int) int {
	if at >= 0 && at < len(text) {
		switch text[at] {
		case '(':
			return findMatchingParen(text, at)
		case '[':
			return findMatchingBracket(text, at)
		}
	}
	return -1
}

// A bare [r] is also a list expression. Only collect references in a
// connected pattern, never a bracket in the middle of a connector.
func edgeEndpointVariables(text string) []string {
	if !strings.Contains(text, "[") || !strings.Contains(text, "-") {
		return nil
	}
	var vars []string
	for i := 0; i < len(text); i++ {
		if end, opaque := skipCypherLexicalToken(text, i); opaque {
			i = end - 1
			continue
		}
		if text[i] != '[' {
			continue
		}
		if relationshipBracketAt(text, 0, i) {
			if end := findMatchingBracket(text, i); end > i {
				i = end
			}
			continue
		}
		name, end := edgeEndpointAt(text, i)
		if end < 0 {
			continue
		}
		left := trimRightIndex(text, 0, i)
		right := queryGapEnd(text, end+1)
		if left > 0 && (text[left-1] == '-' || strings.HasSuffix(text[:left], "->")) ||
			strings.HasPrefix(text[right:], "<-") || strings.HasPrefix(text[right:], "--") || strings.HasPrefix(text[right:], "-[") {
			vars = append(vars, name)
		}
		i = end
	}
	return vars
}

func edgeEndpointTypeError(variable string) error {
	return newSemanticError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", "["+variable+"] requires a bound relationship")
}
