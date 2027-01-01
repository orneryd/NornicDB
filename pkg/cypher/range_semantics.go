package cypher

import (
	"context"
	"fmt"
	"iter"
	"math"
	"strings"
	"unicode"
	"unsafe"

	"github.com/orneryd/nornicdb/internal/cyphertext"
	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/memory"
)

// Keep the 64 MiB fast path. Larger eager results reserve at most half the
// runtime headroom they would leave without their own retained allocation.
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
		if ceiling := rangeCeiling(0); bytes > ceiling {
			return nil, memoryLimitExceededError(transactionMemoryLimitCode, bytes, ceiling, 0, "range() materialization")
		}
	}
	budget := newRangeResultBudget(ctx)
	scope := budget.scope
	if err := budget.hold(bytes, bytes); err != nil {
		return nil, err
	}
	values := make([]interface{}, int(length))
	index := 0
	for value := range sequence.values() {
		if index%readProjectionCancellationInterval == 0 {
			if err := ctx.Err(); err != nil {
				if scope != nil {
					budget.close()
				}
				return nil, err
			}
		}
		values[index] = value
		index++
	}
	budget.identity = listValueIdentity(values)
	if scope != nil && len(values) >= knownListMin {
		scope.tracker.noteList(values, bytes)
	}
	return values, nil
}

func rangeMaterializationLimitError(bytes int64) error {
	return memoryLimitExceededError(transactionMemoryLimitCode, bytes, rangeCeiling(0), 0, "range() materialization")
}

// rangeCeilingFor is overflow-safe admission arithmetic. Capping the credit
// at half the runtime limit avoids over-crediting owned estimates that a GC
// has not yet included in its live-heap sample. An absent limit keeps 64 MiB.
func rangeCeilingFor(owned, headroom, limit int64) int64 {
	if headroom < 0 || limit == math.MaxInt64 {
		return maxMaterializedRangeBytes
	}
	owned = max(owned, 0)
	ceiling := headroom/2 + owned/2 + (headroom%2+owned%2)/2
	return max(maxMaterializedRangeBytes, min(ceiling, limit/2))
}
func rangeCeiling(owned int64) int64 {
	headroom := memory.RuntimeLiveHeapHeadroom()
	if headroom < 0 {
		return maxMaterializedRangeBytes
	}
	return rangeCeilingFor(owned, headroom, memory.RuntimeBudget().Limit)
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
	return valueconvert.Int64(value, valueconvert.IntegerFloat|valueconvert.IntegerSaturate)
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
	open := strings.IndexByte(expression, '(')
	if open <= 0 {
		return functionCallFacts{}, 0, false
	}
	if name, ok := canonicalCallableName(expression[:open]); !ok || !equalFoldASCII(name, "range") {
		return functionCallFacts{}, 0, false
	}
	var call functionCallFacts
	if !inspectFunctionCall(expression, qualifiedFunctionCall, "", &call) {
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

// rangeResultBudget counts a loop's retained result. The fixed ceiling counts
// newly retained payloads; values borrowed from live inputs keep their owner.
type rangeResultBudget struct {
	scope            *memoryScope
	frame            *listExpressionMemory
	bytes            int64
	own              int64
	spare            int64
	bounded          bool
	ceiling          int64
	borrowed         listBorrowedValues
	borrowedReady    bool
	identity         unsafe.Pointer
	parameterContext context.Context
	sourceBindings   map[string]interface{}
}

func newRangeResultBudget(ctx context.Context, bounded ...bool) *rangeResultBudget {
	scope := memoryScopeFromContext(ctx)
	limit := len(bounded) == 0 || bounded[0]
	if scope == nil && !limit {
		return nil
	}
	frame, _ := ctx.Value(listExpressionMemoryKey{}).(*listExpressionMemory)
	b := &rangeResultBudget{scope: scope, frame: frame, bounded: limit, ceiling: maxMaterializedRangeBytes, parameterContext: ctx}
	if len(getParamsFromContext(ctx)) == 0 {
		b.borrowedReady = true
		b.parameterContext = nil
	}
	if frame != nil {
		frame.budgets = append(frame.budgets, b)
	}
	return b
}
func (b *rangeResultBudget) close() {
	if b.scope != nil && b.bytes > 0 {
		b.scope.give(b.bytes)
	}
	b.bytes = 0
}
func (b *rangeResultBudget) hold(bytes, own int64) error {
	if b.bounded && own > b.ceiling {
		ceiling := rangeCeiling(b.own)
		if own > ceiling {
			return memoryLimitExceededError(transactionMemoryLimitCode, own-b.own, max(ceiling, b.own), b.own, "range() materialization")
		}
		// Re-observe pressure after no more than another 64 MiB of growth.
		b.ceiling = min(ceiling, own+maxMaterializedRangeBytes)
	}
	if delta := bytes - b.bytes; delta > 0 {
		if err := b.scope.grow(delta); err != nil {
			return err
		}
	} else if delta < 0 && b.scope != nil {
		b.scope.give(-delta)
	}
	b.bytes, b.own = bytes, own
	return nil
}
func (b *rangeResultBudget) noteList(values []interface{}) {
	b.identity = listValueIdentity(values)
	if b.scope != nil && len(values) >= knownListMin {
		b.scope.tracker.noteList(values, estimateOwnedValueBytes(values, 0, nil))
	}
}
func (b *rangeResultBudget) borrowTracked(value interface{}) {
	if b == nil || b.frame == nil {
		return
	}
	identity := listValueIdentity(value)
	for _, owner := range b.frame.budgets {
		if owner != b && identity != nil && owner.identity == identity {
			b.borrow(value)
			return
		}
	}
}

// borrowBindings keeps the immutable outer scope, never the loop's mutable locals.
// Its graph is visited only when the loop actually retains a reference value.
func (b *rangeResultBudget) borrowBindings(sources ...map[string]interface{}) {
	if b != nil && len(sources) > 0 && len(sources[0]) > 0 {
		b.sourceBindings = sources[0]
	}
}
func (b *rangeResultBudget) initializeBorrowed(value interface{}) {
	if b.sourceBindings != nil && listValueIdentity(value) != nil {
		if !b.borrowedReady {
			b.borrowed.parameters = parameterReferenceValues(b.parameterContext)
			b.borrowedReady = true
			b.parameterContext = nil
		}
		for _, source := range b.sourceBindings {
			if _, borrowed := b.borrowed.valueBytes(source); borrowed || listValueIdentity(source) == nil {
				continue
			}
			if b.borrowed.local == nil {
				b.borrowed.local = &listReferenceSet{}
			}
			b.borrowed.local.add(source, 0)
		}
		if b.borrowed.local != nil {
			b.borrowed.local.prepare()
		}
		b.sourceBindings = nil
	}

	if !b.borrowedReady && listValueIdentity(value) != nil {
		b.borrowed.parameters = parameterReferenceValues(b.parameterContext)
		b.borrowedReady = true
		b.parameterContext = nil
	}
}
func (b *rangeResultBudget) borrow(value interface{}) {
	if b != nil {
		b.initializeBorrowed(value)
		if b.borrowedReady {
			if b.borrowed.local == nil {
				b.borrowed.local = &listReferenceSet{}
			}
			b.borrowed.local.add(value, 0)
			b.borrowed.local.prepare()
		}
	}
}
func (b *rangeResultBudget) addValue(value interface{}, spread bool) error {
	b.initializeBorrowed(value)
	if spread {
		if list, ok := valueconvert.ReadList(value); ok {
			bytes := int64(0)
			for i := 0; i < list.Len(); i++ {
				bytes += estimateOwnedValueBytes(list.At(i), 0, &b.borrowed) + 8
			}
			return b.hold(b.bytes+bytes, b.own+bytes)
		}
	}
	bytes := estimateOwnedValueBytes(value, 0, &b.borrowed) + 8
	return b.hold(b.bytes+bytes, b.own+bytes)
}
func (b *rangeResultBudget) holdValue(value interface{}) error {
	b.initializeBorrowed(value)
	bytes := estimateOwnedValueBytes(value, 0, &b.borrowed)
	b.spare = 0
	if list, ok := value.([]interface{}); ok {
		if _, borrowed := b.borrowed.valueBytes(value); !borrowed {
			b.spare = int64(cap(list)-len(list)) * valueSlotBytes
		}
	}
	return b.hold(bytes, bytes)
}

// copyBudget admits a new list backing array before allocation. Payloads
// referenced by its elements keep their existing parameter/source owners.
func (b *rangeResultBudget) copyBudget(values []interface{}, capacity int) (int64, error) {
	bytes := int64(valueSlotBytes+sliceHeaderBytes) + int64(capacity-len(values))*valueSlotBytes
	for _, value := range values {
		bytes += estimateOwnedValueBytes(value, 0, &b.borrowed) + 8
	}
	// Scope charges include overlapping arrays; the result ceiling already
	// reserves headroom for a copy, so it counts the retained result once.
	return bytes, b.hold(b.bytes+bytes, bytes)
}
func (b *rangeResultBudget) resizeSpare(values []interface{}) error {
	spare := int64(cap(values)-len(values)) * valueSlotBytes
	if err := b.hold(b.bytes+spare-b.spare, b.own+spare-b.spare); err != nil {
		return err
	}
	b.spare = spare
	return nil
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
