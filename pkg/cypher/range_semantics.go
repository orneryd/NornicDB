package cypher

import (
	"context"
	"fmt"
	"iter"
	"math"
	"strings"
	"unicode"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// Bound a single eager range result even when transaction budgeting is off.
const maxMaterializedRangeBytes = 64 << 20

func evaluateCypherRange(ctx context.Context, arguments []interface{}) ([]interface{}, error) {
	sequence, err := newCypherRange(arguments)
	if err != nil {
		return nil, err
	}
	return sequence.materialize(ctx)
}

func (sequence cypherRange) materialize(ctx context.Context) ([]interface{}, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	length, overflow := sequence.cardinality()
	const bytesPerValue = valueSlotBytes + 8 // interface slot and boxed integer
	const listOverhead = valueSlotBytes + sliceHeaderBytes
	if overflow || length > (math.MaxInt64-listOverhead)/bytesPerValue {
		return nil, rangeMaterializationLimitError(math.MaxInt64)
	}
	bytes := int64(length)*bytesPerValue + listOverhead
	if bytes > maxMaterializedRangeBytes {
		return nil, rangeMaterializationLimitError(bytes)
	}
	scope := memoryScopeFromContext(ctx)
	if err := scope.grow(bytes); err != nil {
		return nil, err
	}
	values := make([]interface{}, int(length))
	index := 0
	for value := range sequence.values() {
		if index%readProjectionCancellationInterval == 0 {
			if err := ctx.Err(); err != nil {
				if scope != nil {
					scope.give(bytes)
				}
				return nil, err
			}
		}
		values[index] = value
		index++
	}
	if scope != nil && len(values) >= knownListMin {
		scope.tracker.noteList(values, bytes)
	}
	return values, nil
}

func rangeMaterializationLimitError(bytes int64) error {
	return memoryLimitExceededError(transactionMemoryLimitCode, bytes, maxMaterializedRangeBytes, 0, "range() materialization")
}

type cypherRange struct{ start, end, step int64 }

// Unsigned subtraction preserves the distance between signed bounds. The only
// overflowing cardinality is a progression spanning all 2^64 integer values.
func (sequence cypherRange) cardinality() (count uint64, overflow bool) {
	if sequence.step > 0 {
		if sequence.start > sequence.end {
			return 0, false
		}
		count = (uint64(sequence.end) - uint64(sequence.start)) / uint64(sequence.step)
	} else {
		if sequence.start < sequence.end {
			return 0, false
		}
		count = (uint64(sequence.start) - uint64(sequence.end)) / (0 - uint64(sequence.step))
	}
	return count + 1, count == math.MaxUint64
}

func (sequence cypherRange) at(index int64) interface{} {
	length, overflow := sequence.cardinality()
	offset := uint64(index)
	if index < 0 {
		offset += length
	}
	if !overflow && offset >= length {
		return nil
	}
	return int64(uint64(sequence.start) + offset*uint64(sequence.step))
}

func (sequence cypherRange) contains(value interface{}) interface{} {
	length, overflow := sequence.cardinality()
	if length == 0 && !overflow {
		return false
	}
	integer, ok := rangeBound(value)
	if !ok {
		if cypherValueKindOf(value) == valueKindNull {
			return nil
		}
		return false
	}
	if cypherEquality(value, integer) != true {
		return false
	}
	if sequence.step > 0 {
		return integer >= sequence.start && integer <= sequence.end &&
			(uint64(integer)-uint64(sequence.start))%uint64(sequence.step) == 0
	}
	return integer <= sequence.start && integer >= sequence.end &&
		(uint64(sequence.start)-uint64(integer))%(0-uint64(sequence.step)) == 0
}

func (sequence cypherRange) scalar(function string) (interface{}, error) {
	switch function {
	case "head":
		return sequence.at(0), nil
	case "last":
		return sequence.at(-1), nil
	}
	length, overflow := sequence.cardinality()
	if overflow || length > math.MaxInt64 {
		return nil, newSemanticError("Neo.ClientError.Statement.ArgumentError", "NumberOutOfRange", "range() size exceeds the INTEGER limit")
	}
	return int64(length), nil
}

func newCypherRange(arguments []interface{}) (cypherRange, error) {
	if len(arguments) != 2 && len(arguments) != 3 {
		return cypherRange{}, invalidRangeArgumentType("range() requires two or three INTEGER arguments", nil)
	}
	// Neo4j validates a zero step before reading nullable bounds.
	step := int64(1)
	if len(arguments) == 3 {
		var ok bool
		step, ok = rangeBound(arguments[2])
		if !ok {
			return cypherRange{}, invalidRangeArgumentType("range() step must be an INTEGER", arguments[2])
		}
	}
	if step == 0 {
		return cypherRange{}, newSemanticError(
			"Neo.ClientError.Statement.ArgumentError",
			"NumberOutOfRange",
			"range() step must not be zero",
		)
	}

	start, ok := rangeBound(arguments[0])
	if !ok {
		return cypherRange{}, invalidRangeArgumentType("range() start must be an INTEGER", arguments[0])
	}
	end, ok := rangeBound(arguments[1])
	if !ok {
		return cypherRange{}, invalidRangeArgumentType("range() end must be an INTEGER", arguments[1])
	}
	return cypherRange{start: start, end: end, step: step}, nil
}

// next only mutates a local iterator copy. A zero step marks exhaustion.
func (sequence *cypherRange) next() (int64, bool) {
	value := sequence.start
	if !((sequence.step > 0 && value <= sequence.end) || (sequence.step < 0 && value >= sequence.end)) {
		return 0, false
	}
	next := value + sequence.step
	if (sequence.step > 0 && next < value) || (sequence.step < 0 && next > value) {
		sequence.step = 0
	} else {
		sequence.start = next
	}
	return value, true
}

func (sequence cypherRange) values() iter.Seq[int64] {
	return func(yield func(int64) bool) {
		cursor := sequence
		for value, ok := cursor.next(); ok; value, ok = cursor.next() {
			if !yield(value) {
				return
			}
		}
	}
}

func cypherIntegerValue(value interface{}) (int64, bool) {
	return valueconvert.IntegerValue(value)
}

// rangeBound is a range() start, end or step: an integer, or a float
// truncated toward zero (range(n.f, 3) for n.f = 1.5 is [1, 2, 3], -1.5 is
// -1), as Neo4j reads a float from a property; a float literal is the
// static check's SyntaxError first. Anything else isn't a bound.
func rangeBound(value interface{}) (int64, bool) {
	return valueconvert.Int64(value, valueconvert.IntegerFloat)
}

func invalidRangeArgumentType(message string, value interface{}) error {
	return newSemanticError(
		"Neo.ClientError.Statement.TypeError",
		"InvalidArgumentType",
		fmt.Sprintf("%s, got %T", message, value),
	)
}

func namedFunctionArguments(expression, function string) []string {
	lower := lowerASCII(expression)
	function = lowerASCII(function)
	arguments := make([]string, 0)
	for index := 0; index < len(lower); {
		if isCypherQuoteByte(lower[index]) {
			index = skipCypherQuotedText(expression, index, expression[index])
			continue
		}
		if lower[index] == '/' {
			if end := queryCommentEnd(expression, index); end >= 0 {
				index = end
				continue
			}
		}
		if !strings.HasPrefix(lower[index:], function) || !functionNameStartsAt(expression, index) {
			index++
			continue
		}
		open := index + len(function)
		if open < len(lower) && cyphertext.NamePartAt(lower, open) {
			index++
			continue
		}
		for open < len(lower) && cyphertext.IsWhitespaceAt(lower, open) {
			open++
		}
		if open >= len(lower) || lower[open] != '(' {
			index++
			continue
		}
		close := cyphertext.FindMatchingDelimiter(expression, open, '(', ')', cyphertext.OpeningDelimiter)
		if close < 0 {
			return arguments
		}
		arguments = append(arguments, expression[open+1:close])
		index = close + 1
	}
	return arguments
}

// rangeOperandCall recognizes a standalone range whose consuming expression
// can use the progression directly. The offset keeps diagnostics attached to
// the original arguments when a caller records source positions.
func rangeOperandCall(expression string) (functionCallFacts, int, bool) {
	trimmed := strings.TrimLeftFunc(expression, unicode.IsSpace)
	offset := len(expression) - len(trimmed)
	expression = strings.TrimRightFunc(trimmed, unicode.IsSpace)
	for inner, enclosed := stripEnclosingExpressionParentheses(expression); enclosed; inner, enclosed = stripEnclosingExpressionParentheses(expression) {
		offset += len(expression) - len(strings.TrimLeftFunc(expression[1:], unicode.IsSpace))
		expression = inner
	}
	if len(expression) < len("range()") || !equalFoldASCII(expression[:len("range")], "range") {
		return functionCallFacts{}, 0, false
	}
	var call functionCallFacts
	if !inspectFunctionCall(expression, qualifiedFunctionCall, "", &call) || !equalFoldASCII(call.name, "range") {
		return functionCallFacts{}, 0, false
	}
	return call, offset, true
}

// The lazy representation stays inside a consumer. Returned or stored
// Cypher lists use materialize and retain their existing representation.
func (e *StorageExecutor) evaluateRowRangeOperand(ctx context.Context, expression string, values map[string]interface{}, evaluate rowValueEvaluator) (interface{}, bool, error) {
	if _, bound := values[strings.TrimSpace(expression)]; !bound {
		if call, offset, ok := rangeOperandCall(expression); ok {
			if saved, advanced := advanceRowExpressionOrigin(values, offset+call.argumentStart, rowExpressionOrigin(values)); advanced {
				defer restoreRowExpressionOrigin(values, saved)
			}
			sequence, resolved, err := e.evaluateRowRange(ctx, call.inner, values, evaluate)
			if err != nil || !resolved {
				return nil, resolved, err
			}
			return sequence, true, nil
		}
	}
	return evaluate(ctx, expression, values)
}

func (e *StorageExecutor) evaluateRowRange(ctx context.Context, argument string, values map[string]interface{}, evaluate rowValueEvaluator) (cypherRange, bool, error) {
	origin := rowExpressionOrigin(values)
	var parts rowValuePartList
	if origin.had {
		var buffer [8]expressionFragment
		parts.spans = appendExpressionParts(buffer[:0], argument, false)
	} else {
		parts.texts = e.splitFunctionArgs(argument)
	}
	var local [3]interface{}
	arguments := local[:0]
	for index := 0; index < parts.count(); index++ {
		part, start := parts.at(index)
		saved, bound := advanceRowExpressionOrigin(values, start, origin)
		value, resolved, err := evaluate(ctx, strings.TrimSpace(part), values)
		if bound {
			restoreRowExpressionOrigin(values, saved)
		}
		if err != nil || !resolved {
			return cypherRange{}, resolved, err
		}
		arguments = append(arguments, value)
	}
	sequence, err := newCypherRange(arguments)
	return sequence, err == nil, err
}

func (c *rowValueCompiler) compileRangeOperand(ctx context.Context, part expressionFragment) (rowValueNode, rowValueInfo) {
	if _, _, ok := rangeOperandCall(part.text); ok {
		text := strings.TrimSpace(part.text)
		start := part.start + len(part.text) - len(strings.TrimLeftFunc(part.text, unicode.IsSpace))
		return bound(text, c.sourceValue(start, &rowRangeOperandNode{text: text}), impureRowValue())
	}
	return c.compile(ctx, part)
}

type rowRangeOperandNode struct{ text string }

func (n *rowRangeOperandNode) eval(ctx context.Context, e *StorageExecutor, values map[string]interface{}, _ [][]rowValueMemo) (interface{}, bool, error) {
	return e.evaluateRowRangeOperand(ctx, n.text, values, e.evaluateRowValue)
}

func rowRangeItems(sequence cypherRange) iter.Seq[interface{}] {
	return func(yield func(interface{}) bool) {
		for value := range sequence.values() {
			if !yield(value) {
				return
			}
		}
	}
}

// rowListCursor keeps list-loop state on the stack. Its range arm walks the
// same progression as UNWIND and its slice arm borrows the existing items.
type rowListCursor struct {
	items       []interface{}
	progression cypherRange
}

func rowListItems(list interface{}) rowListCursor {
	if sequence, lazy := list.(cypherRange); lazy {
		return rowListCursor{progression: sequence}
	}
	return rowListCursor{items: coerceToUnwindItems(list)}
}

func (cursor *rowListCursor) next() (interface{}, bool) {
	if len(cursor.items) > 0 {
		item := cursor.items[0]
		cursor.items = cursor.items[1:]
		return item, true
	}
	if cursor.progression.step == 0 {
		return nil, false
	}
	value, ok := cursor.progression.next()
	if !ok {
		return nil, false
	}
	return value, true
}

func materializeRowList(ctx context.Context, list interface{}) (interface{}, bool, error) {
	if sequence, lazy := list.(cypherRange); lazy {
		items, err := sequence.materialize(ctx)
		return items, err == nil, err
	}
	return list, true, nil
}

// A streaming consumer never charges for an input list it didn't build.
// Charge output values as comprehensions and list-producing reductions keep them.
type rangeResultBudget struct {
	scope *memoryScope
	bytes int64
}

func newRangeResultBudget(ctx context.Context) *rangeResultBudget {
	return &rangeResultBudget{scope: memoryScopeFromContext(ctx)}
}

func (b *rangeResultBudget) grow(bytes int64) error {
	if bytes > maxMaterializedRangeBytes-b.bytes {
		return rangeMaterializationLimitError(bytes)
	}
	if err := b.scope.grow(bytes); err != nil {
		return err
	}
	b.bytes += bytes
	return nil
}

func (b *rangeResultBudget) noteList(values []interface{}) {
	if b.scope != nil && len(values) >= knownListMin {
		b.scope.tracker.noteList(values, b.bytes)
	}
}

// The context evaluator keeps its entity and path bindings in its callback;
// only the direct operand is allowed to return a private range value.
func (e *StorageExecutor) evaluateContextRangeOperand(ctx context.Context, operand string, evaluate func(string) interface{}) interface{} {
	value, _, err := e.evaluateRowRangeOperand(ctx, operand, valueBindingsFromContext(ctx),
		func(_ context.Context, part string, _ map[string]interface{}) (interface{}, bool, error) {
			value := evaluate(part)
			return value, true, getExpressionFailure(ctx)
		})
	if err != nil {
		recordExpressionFailure(ctx, err)
		return nil
	}
	return value
}
