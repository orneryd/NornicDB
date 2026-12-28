package cypher

import (
	"context"
	"fmt"
	"strings"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

type paginationExpression struct {
	keyword string
	value   string
}

// extractPaginationExpressions consumes the same semantic effect owner as
// execution, including prefixes, UNION branches and every nested expression.
func extractPaginationExpressions(ctx context.Context, cypher string) []paginationExpression {
	if !containsFold(cypher, "SKIP") && !containsFold(cypher, "LIMIT") {
		return nil
	}
	effects, err := pipelineStatementEffectsFor(ctx, cypher)
	if err != nil {
		return nil
	}
	return effects.pagination
}

// validateStaticPaginationExpression checks one SKIP / LIMIT expression when
// the statement is compiled. Reject row variables, invalid static types
// and invalid literal bounds before execution. WITH, RETURN and a
// procedure call's YIELD share it.
func (e *StorageExecutor) validateStaticPaginationExpressions(ctx context.Context, expressions ...paginationExpression) error {
	for _, pagination := range expressions {
		keyword, expression := pagination.keyword, pagination.value
		if expression == "" {
			return paginationCompileTypeError(keyword, nil)
		}
		// The shared structural classifier rejects graph-dependent scalar
		// arguments before the pagination validator can evaluate any expression.
		shape, err := describeScalarExpression(ctx, expression)
		if failure := ctx.Err(); failure != nil {
			return failure
		}
		if err != nil {
			return paginationCompileTypeError(keyword, expression)
		}
		if shape.forbidden || len(shape.aggregates) != 0 {
			return paginationCompileTypeError(keyword, expression)
		}
		if paginationExpressionUsesRowVariable(ctx, expression) {
			return newSemanticError(
				"Neo.ClientError.Statement.SyntaxError",
				"NonConstantExpression",
				keyword+" requires an expression independent of row variables",
			)
		}
		if shape.hasParameter {
			continue
		}
		if shape.runtimePagination(expression) {
			if shape.hasFunction {
				if err := validateKnownFunctions(ctx, expression); err != nil {
					return err
				}
			}
			checker := staticOperatorChecker{scope: staticTypeScope{cypher25: cypherVersionFromContext(ctx) == "25"}}
			operand, err := checker.check(ctx, expression)
			if err != nil {
				return err
			}
			if operand.excludes(isIntegerOrNumberTypeName) {
				return paginationCompileTypeError(keyword, expression)
			}
			continue
		}
		value, evaluated, err := e.evaluateRowValue(ctx, expression, pipelineRow{})
		if err != nil {
			return err
		}
		if !evaluated {
			return paginationCompileTypeError(keyword, value)
		}
		integer, valid := cypherIntegerValue(value)
		if !valid {
			return paginationCompileTypeError(keyword, value)
		}
		if integer < 0 {
			return paginationCompileNegativeError(keyword)
		}
	}
	return nil
}

// Calls, lookups, CASE and computed nulls need a runtime value. A bare null (even
// parenthesized) is rejected as a literal during compilation.
func (shape scalarExpressionSyntax) runtimePagination(expression string) bool {
	return shape.hasFunction || shape.hasComputedValue || (shape.hasNull && !strings.EqualFold(unwrapOuterParens(expression), "null"))
}

// stablePagination permits speculative evaluation only when repeating
// the expression cannot change the window. Use the same catalog and plugin
// ownership checks as predicate pushdown.
func stablePagination(ctx context.Context, expression string) bool {
	return !strings.Contains(expression, "(") || chainConjunctIsStable(ctx, expression)
}

// stableWindow is stablePagination for a clause's SKIP and LIMIT alone. A hint
// about the window asks it first: the clause takes the only sample of a
// volatile one.
func stableWindow(ctx context.Context, clause string) bool {
	return stablePagination(ctx, pipelinePaginationExpression(ctx, clause, "SKIP")) &&
		stablePagination(ctx, pipelinePaginationExpression(ctx, clause, "LIMIT"))
}

// validateRuntimePaginationClause checks only the projection operator opening
// now. Nested subqueries and later clauses keep their own runtime boundary.
func (e *StorageExecutor) validateRuntimePaginationClause(ctx context.Context, clause string) error {
	if !containsFold(clause, "SKIP") && !containsFold(clause, "LIMIT") {
		return nil
	}
	for _, keyword := range []string{"SKIP", "LIMIT"} {
		if topLevelKeywordIndex(ctx, clause, keyword) >= 0 {
			if err := e.validateRuntimePaginationExpressions(ctx, paginationExpression{keyword: keyword, value: pipelinePaginationExpression(ctx, clause, keyword)}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *StorageExecutor) validateRuntimePaginationExpressions(ctx context.Context, expressions ...paginationExpression) error {
	for _, pagination := range expressions {
		shape, err := describeScalarExpression(ctx, pagination.value)
		if err != nil {
			return err
		}
		if !shape.hasParameter && !shape.runtimePagination(pagination.value) {
			continue
		}
		if shape.hasFunction && !stablePagination(ctx, pagination.value) {
			continue // The projection must take the only sample.
		}
		if shape.hasParameter && len(getParamsFromContext(ctx)) == 0 {
			continue // Statement binding reports missing parameters.
		}
		values := e.parameterRow(ctx)
		value, evaluated, err := e.evaluateRowValue(ctx, pagination.value, values)
		if err != nil {
			return err
		}
		if !evaluated && shape.hasParameter {
			params := getParamsFromContext(ctx)
			if missing := statementMissingParameters(pagination.value, func(name string) bool {
				_, present := params[name]
				return present
			}); len(missing) > 0 {
				continue // Statement binding reports missing parameters.
			}
		}
		if _, err := checkedPaginationValue(pagination.keyword, value, evaluated); err != nil {
			return err
		}
	}
	return nil
}

func checkedPaginationValue(keyword string, value any, evaluated bool) (int, error) {
	integer, valid := cypherIntegerValue(value)
	if !evaluated || !valid || int64(int(integer)) != integer {
		code := "Neo.ClientError.Statement.ArgumentError"
		// A non-integer number is an invalid argument. A non-number is a
		// type error regardless of how the expression was written.
		if _, numeric := valueconvert.ReadNumber(value); !numeric {
			code = "Neo.ClientError.Statement.TypeError"
		}
		return 0, newSemanticError(code, "InvalidArgumentType", fmt.Sprintf("%s requires an INTEGER, got %T", keyword, value))
	}
	if integer < 0 {
		return 0, newSemanticError("Neo.ClientError.Statement.ArgumentError", "NegativeIntegerArgument", keyword+" requires a non-negative INTEGER")
	}
	return int(integer), nil
}

// paginationExpressionUsesRowVariable reports whether a SKIP / LIMIT
// expression reads a variable. Parameters and their properties ($p.n), map
// keys, function names and variables the expression binds itself (list
// comprehensions, reduce) are not variables; expressionFreeVariables is the
// one scanner that knows them (#829).
func paginationExpressionUsesRowVariable(ctx context.Context, expression string) bool {
	return len(expressionFreeVariables(ctx, expression)) > 0
}

func paginationCompileTypeError(keyword string, value interface{}) error {
	return newSemanticError(
		"Neo.ClientError.Statement.SyntaxError",
		"InvalidArgumentType",
		fmt.Sprintf("%s requires an INTEGER, got %T", keyword, value),
	)
}

func paginationCompileNegativeError(keyword string) error {
	return newSemanticError(
		"Neo.ClientError.Statement.SyntaxError",
		"NegativeIntegerArgument",
		keyword+" requires a non-negative INTEGER",
	)
}
