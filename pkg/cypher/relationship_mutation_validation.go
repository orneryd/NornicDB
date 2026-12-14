package cypher

import (
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

type relationshipMutationPurpose uint8

const (
	createRelationshipMutation relationshipMutationPurpose = iota
	mergeRelationshipMutation
)

// validateRelationshipMutation owns the declaration boundary for CREATE and
// MERGE. CREATE additionally requires one explicit direction; MERGE permits
// its existing undirected shape. Dynamic token cardinality is checked per row.
func validateRelationshipMutation(pattern string, purpose relationshipMutationPurpose) error {
	// A later bare hop must be rejected before any earlier hop can write.
	// The two endpoints of a single relationship need no segmentation.
	if strings.Count(pattern, "(") > 2 {
		if segments := mergePathSegments(pattern); len(segments) > 1 {
			for _, segment := range segments {
				if err := validateMutationHop(segment, purpose); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return validateMutationHop(pattern, purpose)
}

func validateMutationHop(pattern string, purpose relationshipMutationPurpose) error {
	clause, verb := "CREATE", "created"
	if purpose == mergeRelationshipMutation {
		clause, verb = "MERGE", "merged"
	}
	open, close := readRelationshipBracket(pattern, 0, requireClosedRelationship)
	if purpose == createRelationshipMutation {
		var incoming, outgoing bool
		if open < 0 {
			// Bare hops have no bracket offsets. Read arrowheads only
			// between endpoints, never from text inside a property value.
			_, body := parseCreatePathAssignment(pattern)
			if end := findMatchingParen(body, 0); end >= 0 {
				if connector, _, ok := strings.Cut(body[end+1:], "("); ok {
					_, incoming, outgoing = relationshipArrows(strings.TrimSpace(connector))
				}
			}
		} else {
			incoming = strings.HasSuffix(strings.TrimSpace(pattern[:open]), "<-")
			outgoing = strings.HasPrefix(strings.TrimSpace(pattern[close+1:]), "->")
		}
		if incoming == outgoing {
			return newSemanticError("Neo.ClientError.Statement.SyntaxError", "RequiresDirectedRelationship", "Only directed relationships are supported in CREATE")
		}
	}
	if open < 0 || close < 0 {
		return newSemanticError("Neo.ClientError.Statement.SyntaxError", "NoSingleRelationshipType", clause+" relationships require exactly one relationship type")
	}
	content := pattern[open+1 : close]
	declaration := relationshipDeclarationOf(content)
	if declaration.hasLength {
		return newSemanticError(
			"Neo.ClientError.Statement.SyntaxError",
			"CreatingVarLength",
			"variable-length relationships cannot be "+verb,
		)
	}
	if declaration.hasColon && hasDynamicToken(declaration.typeText) {
		return nil
	}
	if declaration.hasColon && indexByteOutsideBackticks(declaration.typeText, '|') >= 0 {
		return singleRelationshipTypeError(clause)
	}
	if declaration.invalidType != "" {
		return &classifiedCypherError{
			cause:  localizedError(localization.CypherMutationsInvalidRelationshipType(declaration.invalidType), nil),
			code:   "Neo.ClientError.Statement.SyntaxError",
			detail: "InvalidRelationshipType",
		}
	}
	if len(declaration.types) != 1 {
		return newSemanticError(
			"Neo.ClientError.Statement.SyntaxError",
			"NoSingleRelationshipType",
			clause+" relationships require exactly one relationship type",
		)
	}
	return nil
}
