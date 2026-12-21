package cypher

import (
	"strings"

	"github.com/orneryd/nornicdb/internal/cyphertext"
)

// endpointStart recognizes the EDGE prefix at a pattern endpoint. EDGE
// elsewhere stays a legal identifier. The grammar owns delimiter admission.
func endpointStart(text string, open int) int {
	prefix := strings.TrimRightFunc(text[:open], cyphertext.IsWhitespace)
	if len(prefix) >= 4 && strings.EqualFold(prefix[len(prefix)-4:], "EDGE") && (len(prefix) == 4 || !cyphertext.NamePartAt(text, len(prefix)-5)) {
		return len(prefix) - 4
	}
	return open
}

func edgeEndpointOpen(text string, at int) int {
	if at+4 > len(text) || !strings.EqualFold(text[at:at+4], "EDGE") {
		return -1
	}
	open := queryGapEnd(text, at+4)
	if open >= len(text) || text[open] != '(' {
		return -1
	}
	return open
}

func edgeEndpointName(text string) (string, bool) {
	open := edgeEndpointOpen(text, 0)
	if open < 0 {
		return "", false
	}
	name, ok := cyphertext.ScanIdentifier(text, queryGapEnd(text, open+1))
	if !ok {
		return "", false
	}
	end := queryGapEnd(text, name.End)
	return name.Value, end+1 == len(text) && text[end] == ')'
}

// A pattern endpoint touches an arrow on at least one side. In particular
// RETURN edge(x) is a function call, and quoted text cannot add a binding.
func edgePatternAt(text string, at, open int) bool {
	if at > 0 && cyphertext.NamePartAt(text, at-1) {
		return false
	}
	left := strings.TrimSpace(text[:at])
	if strings.HasSuffix(left, ">") || strings.HasSuffix(left, "-") {
		return true
	}
	close := findMatchingParen(text, open)
	if close < 0 {
		return false
	}
	right := strings.TrimSpace(text[close+1:])
	return strings.HasPrefix(right, "-") || strings.HasPrefix(right, "<-")
}

func edgeEndpointVariables(text string) []string {
	if indexASCIIFold(text, "edge") < 0 {
		return nil
	}
	var vars []string
	for i := 0; i < len(text); i++ {
		if end, opaque := skipCypherLexicalToken(text, i); opaque {
			i = end - 1
			continue
		}
		open := edgeEndpointOpen(text, i)
		if open < 0 || !edgePatternAt(text, i, open) {
			continue
		}
		if name, ok := cyphertext.ScanIdentifier(text, queryGapEnd(text, open+1)); ok {
			vars = append(vars, name.Value)
			i = name.End - 1
		}
	}
	return vars
}

func edgeEndpointTypeError(variable string) error {
	return newSemanticError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", "EDGE("+variable+") requires a bound relationship")
}
