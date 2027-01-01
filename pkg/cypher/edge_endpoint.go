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

// startsPattern distinguishes an implicit MATCH from an expression list.
// The caller supplies the first non-gap byte of the candidate.
func startsPattern(text string) bool {
	if strings.HasPrefix(text, "(") {
		return true
	}
	_, end := edgeEndpointAt(text, 0)
	if end < 0 {
		return false
	}
	at := queryGapEnd(text, end+1)
	return at < len(text) && (text[at] == '-' || text[at] == '<' || startsQuantifiedPath(text, at))
}

func startsQuantifiedPath(text string, at int) bool {
	if at >= len(text) || text[at] != '(' {
		return false
	}
	open, _, _, found := nextQuantifiedGroup(text, at)
	return found && open == at
}

func patternEndpointEnd(text string, at int) int {
	if at >= 0 && at < len(text) {
		switch text[at] {
		case '(':
			return findMatchingParen(text, at)
		case '[':
			_, end := edgeEndpointAt(text, at)
			return end
		}
	}
	return -1
}

// connectorTarget reads a complete arrow after a closing endpoint. The
// canonicalizer calls this on raw predicates before their gaps are removed.
func connectorTarget(text string, after int) int {
	i := queryGapEnd(text, after)
	incoming := i < len(text) && text[i] == '<'
	if incoming {
		i = queryGapEnd(text, i+1)
	}
	if i >= len(text) || text[i] != '-' {
		return -1
	}
	firstDash := i
	i = queryGapEnd(text, i+1)
	// In expressions two separate minus tokens denote subtraction and
	// unary negation unless an arrowhead disambiguates the connector.
	// Pattern clauses compact their own gaps before expression analysis.
	if !incoming && i > firstDash+1 && i < len(text) && text[i] == '-' {
		head := queryGapEnd(text, i+1)
		if head >= len(text) || text[head] != '>' {
			return -1
		}
	}
	if i < len(text) && text[i] == '[' {
		close := findMatchingBracket(text, i)
		if close < 0 {
			return -1
		}
		i = queryGapEnd(text, close+1)
	}
	if i >= len(text) || text[i] != '-' {
		return -1
	}
	i = queryGapEnd(text, i+1)
	if i < len(text) && text[i] == '>' {
		i = queryGapEnd(text, i+1)
	}
	if i >= len(text) || text[i] != '(' && text[i] != '[' {
		return -1
	}
	return i
}

// A bare [r] is also a list expression. Only collect references in a
// connected pattern, never a bracket in the middle of a connector.
func edgeEndpointVariables(text string) []string {
	if !strings.Contains(text, "[") || !strings.Contains(text, "-") {
		return nil
	}
	var vars []string
	// An endpoint immediately after a connector is not itself a connector.
	// Carry that role forward instead of rediscovering the entire prefix.
	lastConnectorEnd := -1
	for i := 0; i < len(text); i++ {
		if end, opaque := skipCypherLexicalToken(text, i); opaque {
			i = end - 1
			continue
		}
		if text[i] != '[' {
			continue
		}
		left := trimRightIndex(text, 0, i)
		if left > 0 && text[left-1] == '-' {
			prev := trimRightIndex(text, 0, left-1)
			if prev != lastConnectorEnd && (prev == 0 || text[prev-1] != '-') {
				if end := findMatchingBracket(text, i); end > i {
					lastConnectorEnd = end + 1
					i = end
				}
				continue
			}
		}
		name, end := edgeEndpointAt(text, i)
		if end < 0 {
			continue
		}
		right := queryGapEnd(text, end+1)
		if left > 0 && (text[left-1] == '-' || strings.HasSuffix(text[:left], "->")) ||
			connectorTarget(text, end+1) >= 0 ||
			startsQuantifiedPath(text, right) || followsQuantifiedPath(text, left) {
			vars = append(vars, name)
		}
		i = end
	}
	return vars
}

func edgeEndpointTypeError(variable string) error {
	return newSemanticError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", "["+variable+"] requires a bound relationship")
}
