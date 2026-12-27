package cypher

import (
	"context"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// validateStaticPropertySubscripts type-checks every subscript in text
// (receiver[key], receiver[from..to]), wherever it appears, with scope's
// static types. The rules are staticOperatorChecker.checkPostfix's.
func validateStaticPropertySubscripts(ctx context.Context, text string, scope staticTypeScope) error {
	// The scan reads raw text, local variables included ([x IN l | x[0]]),
	// so it can't tell an undefined variable.
	scope.complete = false
	checker := staticOperatorChecker{scope: scope, params: scope.params}
	for index := 0; index < len(text); index++ {
		if isCypherQuoteByte(text[index]) {
			index = skipCypherQuotedText(text, index, text[index]) - 1
			continue
		}
		if text[index] != '[' {
			continue
		}
		end := cyphertext.FindMatchingDelimiter(text, index, '[', ']', cyphertext.OpeningDelimiter)
		if end < 0 {
			return nil
		}
		if _, endpoint := edgeEndpointName(text[index : end+1]); endpoint && followsQuantifiedPath(text, trimRightIndex(text, 0, index)) {
			continue
		}
		start := rowSubscriptReceiverStart(text, index)
		if start < 0 {
			continue
		}
		receiver := strings.TrimSpace(text[start:index])
		// A bracket after a keyword (RETURN [..], x IN [..]) opens a list,
		// not a subscript; true, false and null are values.
		if !expressionTextAccepted(ctx, receiver, expressionTextOperand) || (isCypherKeyword(receiver) && !isLiteralKeyword(receiver)) {
			continue
		}
		if _, err := checker.checkPostfix(ctx, receiver, text[index+1:end], true); err != nil {
			// The subscript may read a variable an enclosing expression
			// binds itself ([r IN l | r[0]]), not the clause's.
			local, shadowed := withoutLocalVariables(scope, text, index)
			if !shadowed {
				return err
			}
			if _, err := (staticOperatorChecker{scope: local, params: scope.params}).checkPostfix(ctx, receiver, text[index+1:end], true); err != nil {
				return err
			}
		}
	}
	return nil
}

func (e *StorageExecutor) validateRowSubscriptTypes(ctx context.Context, expression string, row pipelineRow) error {
	return e.validateRowSubscriptPlan(ctx, compileRowSubscriptValidationPlan(ctx, expression), row)
}

// rowSubscriptValidationPlan holds the row-independent form of a trailing
// postfix subscript expression and its receiver chain. Its shape and static
// operand checks are fixed by the expression text; evaluation of the receiver,
// index and slice bounds, and their runtime type checks, still run per row.
type rowSubscriptValidationPlan struct {
	baseExpression  string
	indexExpression string
	sliceFrom       string
	sliceTo         string
	slice           bool
	rangeReceiver   bool
	base            *rowSubscriptValidationPlan
}

func compileRowSubscriptValidationPlan(ctx context.Context, expression string) *rowSubscriptValidationPlan {
	expression = strings.TrimSpace(expression)
	if !strings.HasSuffix(expression, "]") {
		return nil
	}
	// The subscript is the bracket group that closes the expression; a list
	// literal or comprehension that is the whole expression ([x IN l | …])
	// is not one.
	open := closingBracketGroupStart(expression)
	if open <= 0 {
		return nil
	}
	receiverStart := rowSubscriptReceiverStart(expression, open)
	if receiverStart < 0 || receiverStart >= open {
		return nil
	}
	baseExpression := strings.TrimSpace(expression[receiverStart:open])
	// The trailing bracket must be a postfix access, not a list following
	// an operator or clause keyword. Validate syntax before evaluating it.
	if !expressionTextAccepted(ctx, baseExpression, expressionTextOperand) || (isCypherKeyword(baseExpression) && !isLiteralKeyword(baseExpression)) {
		return nil
	}
	indexExpression := strings.TrimSpace(expression[open+1 : len(expression)-1])
	from, to, slice := staticSliceBounds(indexExpression)
	_, _, rangeReceiver := rangeOperandCall(baseExpression)
	return &rowSubscriptValidationPlan{
		baseExpression:  baseExpression,
		indexExpression: indexExpression,
		sliceFrom:       from,
		sliceTo:         to,
		slice:           slice,
		rangeReceiver:   rangeReceiver,
		base:            compileRowSubscriptValidationPlan(ctx, baseExpression),
	}
}

func (e *StorageExecutor) validateRowSubscriptPlan(ctx context.Context, plan *rowSubscriptValidationPlan, row pipelineRow) error {
	if plan == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := e.validateRowSubscriptPlan(ctx, plan.base, row); err != nil {
		return err
	}
	var base interface{}
	var baseOK bool
	var err error
	if plan.rangeReceiver {
		base, baseOK, err = e.evaluateRowRangeOperand(ctx, plan.baseExpression, row, e.evaluateRowValue)
	} else {
		base, baseOK, err = e.evaluateRowValue(ctx, plan.baseExpression, row)
	}
	if err != nil {
		return err
	}
	if !baseOK {
		return nil
	}
	if plan.slice {
		if base == nil {
			return nil
		}
		// A value that isn't a list is sliced as a list of it
		// (cypherListSlice); a type known before the statement runs is
		// checked statically.
		for _, boundExpression := range []string{plan.sliceFrom, plan.sliceTo} {
			if boundExpression == "" {
				continue
			}
			bound, ok, err := e.evaluateRowValue(ctx, boundExpression, row)
			if err != nil {
				return err
			}
			if ok && bound != nil && !isCypherInteger(bound) {
				return invalidSubscriptTypeError("list slice bound requires an INTEGER", bound)
			}
		}
		return nil
	}
	index, indexOK, err := e.evaluateRowValue(ctx, plan.indexExpression, row)
	if err != nil {
		return err
	}
	if !indexOK || base == nil || index == nil {
		return nil
	}

	if object, isMap := toStringAnyMap(base); isMap {
		_ = object
		if _, valid := index.(string); !valid {
			return mapElementAccessByNonStringError(index)
		}
		return nil
	}
	switch base.(type) {
	case *storage.Node, *storage.Edge, storage.RemoteEntityValue:
		if _, valid := index.(string); !valid {
			return invalidSubscriptTypeError("entity subscript requires a STRING property key", index)
		}
		return nil
	}

	if key, isKey := index.(string); isKey && (isRuntimeTemporal(base) || isRuntimeDuration(base)) {
		// A temporal value's or duration's fields read like properties:
		// d['year'] is d.year, and a field it doesn't have is a TypeError.
		if _, _, supported := evaluateTemporalProperty(base, key); !supported {
			return temporalNoSuchFieldError(key)
		}
		return nil
	}
	if _, rangeValue := base.(cypherRange); !rangeValue {
		if _, list := valueconvert.ReadList(base); !list {
			return subscriptReceiverError(base, index)
		}
	}
	if !isCypherInteger(index) {
		return invalidSubscriptTypeError("list subscript requires an INTEGER index", index)
	}
	return nil
}

// rowSubscriptStart returns where the subscript or slice that ends expr
// starts (expr[open:] is [key] or [from..to] applied to expr[:open]), or -1:
// the bracket group that closes expr (its key may hold brackets of its own:
// m[r[k]], m[l[0].id]) on a receiver that is the whole rest of expr. The one
// reader of the form, for the row evaluator (evaluateRowValueText) and its
// compiled programs (rowValueCompiler.compile).
func rowSubscriptStart(expr string) int {
	if open := closingBracketGroupStart(expr); open > 0 && rowSubscriptReceiverStart(expr, open) == 0 {
		return open
	}
	return -1
}

// closingBracketGroupStart returns where the [ … ] group that ends
// expression starts, reading brackets outside string literals and quoted
// names; -1 when expression doesn't end with a balanced group.
func closingBracketGroupStart(expression string) int {
	return cyphertext.FindMatchingDelimiter(expression, len(expression)-1, '[', ']', cyphertext.ClosingDelimiter)
}

// rowSubscriptReceiverStart finds the primary expression immediately to the
// left of a postfix subscript. It prevents validators from treating a whole
// lower-precedence expression such as `3 IN values[0..1]` as the slice
// receiver while retaining chained, parenthesized, literal, and property
// receivers.
func rowSubscriptReceiverStart(expression string, open int) int {
	end, quotedStart := expressionPredecessor(expression, open)
	if end < 0 {
		return -1
	}
	if !isRowReceiverIdentifierAt(expression, end) && !strings.ContainsRune(")]}", rune(expression[end])) && !isCypherQuoteByte(expression[end]) {
		return -1
	}
	start := end
	switch expression[end] {
	case ']':
		start = cyphertext.FindMatchingDelimiter(expression, end, '[', ']', cyphertext.ClosingDelimiter)
		// A bracket group after an operator or a comma is a list literal,
		// the whole receiver (... + [5, 6][1]).
		before, _ := expressionPredecessor(expression, start)
		if before >= 0 && !isRowReceiverIdentifierAt(expression, before) && !strings.ContainsRune(")]}", rune(expression[before])) && !isCypherQuoteByte(expression[before]) {
			return start
		}
		if start > 0 {
			receiverStart := rowSubscriptReceiverStart(expression, start)
			if receiverStart >= 0 {
				if name, ok := cyphertext.ScanIdentifier(expression, receiverStart); ok &&
					queryGapEnd(expression[:start], name.End) == start && !name.Quoted &&
					isNonFunctionSemanticKeyword(lowerASCII(name.Value)) {
					return start
				}
				return receiverStart
			}
		}
		return start
	case ')':
		start = cyphertext.FindMatchingDelimiter(expression, end, '(', ')', cyphertext.ClosingDelimiter)
		if start < 0 {
			return -1
		}
		return callableReceiverStart(expression, start)
	case '}':
		open := cyphertext.FindMatchingDelimiter(expression, end, '{', '}', cyphertext.ClosingDelimiter)
		if open < 0 {
			return -1
		}
		wordEnd, _ := expressionPredecessor(expression, open)
		word := wordEnd
		for word >= 0 && isRowReceiverIdentifierAt(expression, word) {
			word--
		}
		// EXISTS / COUNT / COLLECT { … }: the receiver starts at its keyword.
		if _, keywordOpen, ok := subqueryExpressionKeywordAt(expression, word+1); ok && keywordOpen == open {
			return word + 1
		}
		// A map projection (n {.k}) starts at its variable; a map literal
		// ({b: true}[k], RETURN {b: true}[k]) at its brace.
		if word < wordEnd && !isCypherKeyword(expression[word+1:wordEnd+1]) {
			return word + 1
		}
		return open
	default:
		if isCypherStringQuoteByte(expression[end]) {
			return quotedStart
		}
		// A quoted name is one postfix step of its own (m.`a b`[0]): its extent
		// is the whole token, so the receiver starts at its opening quote and
		// the walk below continues through the qualification that name ends.
		if quotedStart >= 0 && isCypherBacktickByte(expression[quotedStart]) {
			before, _ := expressionPredecessor(expression, quotedStart)
			if before >= 0 && isPropertyDotAt(expression, before) {
				return rowSubscriptReceiverStart(expression, before)
			}
			return quotedStart
		}
		for start > 0 && isRowReceiverIdentifierAt(expression, start-1) {
			start--
		}
		// A dotted name left of the subscript continues a postfix chain of
		// its own when a group closes before the dot (pages[i].ends[0],
		// l[0].a[0], f(x).y[0], {a: 1}.a[0]): the receiver starts where that
		// chain's primary does. The dot stands where the subscript's
		// preceding expression ends, so the group's closing delimiter is the
		// token this reader itself classifies next.
		if start > 0 && isPropertyDotAt(expression, start) && strings.ContainsRune(")]}", rune(expression[start-1])) {
			return rowSubscriptReceiverStart(expression, start)
		}
		return start
	}
}

func isRowReceiverIdentifierAt(text string, index int) bool {
	return cyphertext.NamePartAt(text, index) || text[index] == '.' || isCypherBacktickByte(text[index])
}

func isCypherInteger(value interface{}) bool {
	return valueconvert.IsInteger(value)
}

func invalidSubscriptTypeError(message string, value interface{}) error {
	return newSemanticError(
		"Neo.ClientError.Statement.TypeError",
		"InvalidArgumentType",
		fmt.Sprintf("%s, got %s", message, cypherTypeName(value)),
	)
}

func mapElementAccessByNonStringError(value interface{}) error {
	return newSemanticError(
		"Neo.ClientError.Statement.TypeError",
		"MapElementAccessByNonString",
		fmt.Sprintf("map subscript requires a STRING key, got %T", value),
	)
}

func (e *StorageExecutor) validatePipelineSizeArguments(ctx context.Context, rows []pipelineRow, clause pipelineClause, keyword string) error {
	return e.validatePipelineSizeExpressions(ctx, rows, projectionExpressions(ctx, clause, keyword))
}

// pipelineSizeValidationPlan holds the expression-only checks of one
// projection item for the size() argument validator. The static pattern
// predicate error is recorded and raised by the validation step, keeping the
// same error timing relative to the rows and the clauses that call it.
type pipelineSizeValidationPlan struct {
	patternError bool
	evaluate     bool
	rangeOperand bool
	argument     string
}

func compilePipelineSizeValidationPlan(ctx context.Context, expression string) pipelineSizeValidationPlan {
	var callFacts functionCallFacts
	functionCall := inspectFunctionCall(expression, qualifiedFunctionCall, "", &callFacts)
	name, argument := callFacts.name, callFacts.inner
	if !functionCall || !strings.EqualFold(name, "size") {
		return pipelineSizeValidationPlan{}
	}
	argument = strings.TrimSpace(argument)
	if containsRelationshipPattern(argument) && strings.HasPrefix(argument, "(") {
		return pipelineSizeValidationPlan{patternError: true}
	}
	// Aggregates have no value in an input row. Their argument is checked
	// by the aggregate projection after its group has been evaluated.
	if containsAggregateFunc(argument) || needsRowStatementContext(ctx, argument) {
		return pipelineSizeValidationPlan{}
	}
	_, _, rangeOperand := rangeOperandCall(argument)
	return pipelineSizeValidationPlan{evaluate: true, rangeOperand: rangeOperand, argument: argument}
}

func compilePipelineSizeValidationPlans(ctx context.Context, expressions []string) []pipelineSizeValidationPlan {
	if len(expressions) == 0 {
		return nil
	}
	plans := make([]pipelineSizeValidationPlan, len(expressions))
	for index, expression := range expressions {
		plans[index] = compilePipelineSizeValidationPlan(ctx, expression)
	}
	return plans
}

func (e *StorageExecutor) validatePipelineSizePlan(ctx context.Context, rows []pipelineRow, plan *pipelineSizeValidationPlan) error {
	if plan.patternError {
		return newSemanticError(
			"Neo.ClientError.Statement.SyntaxError",
			"UnexpectedSyntax",
			"size() does not accept a pattern predicate; use a pattern comprehension",
		)
	}
	if !plan.evaluate {
		return nil
	}
	for _, row := range rows {
		var value interface{}
		var ok bool
		var err error
		if plan.rangeOperand {
			value, ok, err = e.evaluateRowRangeOperand(ctx, plan.argument, row, e.evaluateRowValue)
		} else {
			value, ok, err = e.evaluateRowValue(ctx, plan.argument, row)
		}
		if err != nil {
			return err
		}
		if !ok || value == nil {
			continue
		}
		if path, isMap := toStringAnyMap(value); isMap {
			if _, isPath := path["_pathResult"]; isPath {
				return sizeArgumentError(value)
			}
		}
	}
	return nil
}

func (e *StorageExecutor) validatePipelineSizeValidationPlans(ctx context.Context, rows []pipelineRow, plans []pipelineSizeValidationPlan) error {
	for index := range plans {
		if err := e.validatePipelineSizePlan(ctx, rows, &plans[index]); err != nil {
			return err
		}
	}
	return nil
}

func (e *StorageExecutor) validatePipelineSizeExpressions(ctx context.Context, rows []pipelineRow, expressions []string) error {
	return e.validatePipelineSizeValidationPlans(ctx, rows, compilePipelineSizeValidationPlans(ctx, expressions))
}
