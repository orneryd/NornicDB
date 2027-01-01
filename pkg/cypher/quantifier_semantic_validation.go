package cypher

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
)

// validateStaticQuantifierTypes rejects predicates that apply numeric
// operators to statically non-numeric list elements. This is a compile-time
// Cypher type error rather than a null-producing runtime expression.
func validateStaticQuantifierTypes(ctx context.Context, cypher string) error {
	options := defaultKeywordScanOpts()
	options.SkipParens = false
	options.SkipBrackets = false
	options.SkipBraces = false
	for _, name := range []string{"all", "any", "none", "single"} {
		for from := 0; from < len(cypher); {
			index := keywordIndexFrom(ctx, cypher, name, from, options)
			if index < 0 {
				break
			}
			from = index + len(name)
			open := queryGapEnd(cypher, index+len(name))
			if open >= len(cypher) || cypher[open] != '(' {
				continue
			}
			close := findMatchingParen(cypher, open)
			if close < 0 {
				continue
			}
			if err := validateStaticQuantifierCall(ctx, cypher[open+1:close]); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateStaticQuantifierCall(ctx context.Context, inner string) error {
	inner = StripComments(inner)
	inIndex := findKeywordIndexInContext(ctx, inner, "IN")
	if inIndex <= 0 {
		return nil
	}
	rest := inner[inIndex+len("IN"):]
	whereIndex := findKeywordIndexInContext(ctx, rest, "WHERE")
	if whereIndex < 0 {
		return nil
	}
	variable := strings.TrimSpace(StripComments(inner[:inIndex]))
	listExpression := strings.TrimSpace(StripComments(rest[:whereIndex]))
	predicate := strings.TrimSpace(rest[whereIndex+len("WHERE"):])
	if !cyphertext.IsIdentifier(variable) || !quantifierPredicateRequiresNumbers(predicate, variable) {
		return nil
	}
	list, ok := parseLiteralValueForPipeline(listExpression)
	if !ok {
		return nil
	}
	// A mixed list (including a null alongside another type) has no
	// single static operand type. Let the predicate check only the items
	// it actually visits, respecting short-circuit evaluation.
	items := toAnySlice(list)
	if len(items) == 0 || items[0] == nil {
		return nil
	}
	if _, numeric := toFloat64(items[0]); numeric {
		return nil
	}
	kind := neo4jValueTypeName(items[0])
	for _, item := range items[1:] {
		if item == nil || neo4jValueTypeName(item) != kind {
			return nil
		}
	}
	return newSemanticError(
		"Neo.ClientError.Statement.SyntaxError",
		"InvalidArgumentType",
		fmt.Sprintf("quantifier predicate applies a numeric operator to %T", items[0]),
	)
}

func quantifierPredicateRequiresNumbers(predicate, variable string) bool {
	var previous byte
	for index := 0; index < len(predicate); index++ {
		switch cypherLexicalByte(predicate[index]) {
		case cypherQuoteClass:
			previous = predicate[index]
			index = skipQuotedSemanticText(predicate, index) - 1
			continue
		case '/':
			if end := queryCommentEnd(predicate, index); end >= 0 {
				index = end - 1
				continue
			}
		}
		if cyphertext.FindIdentifier(predicate, variable, index, cyphertext.IdentifierExactAt) != index {
			if !cyphertext.IsWhitespaceAt(predicate, index) {
				previous = predicate[index]
			}
			continue
		}
		after := queryGapEnd(predicate, index+len(variable))
		if isNumericOnlyOperatorByte(previous) || after < len(predicate) && isNumericOnlyOperatorByte(predicate[after]) {
			return true
		}
		previous = predicate[index+len(variable)-1]
		index += len(variable) - 1
	}
	return false
}

func isNumericOnlyOperatorByte(character byte) bool {
	switch character {
	case '%', '*', '/', '-':
		return true
	default:
		return false
	}
}
