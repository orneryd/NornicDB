package cypher

import (
	"context"
	"strings"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// evaluateCypherSubscript owns receiver/index evaluation order and subscript
// value checks for row, compiled fallback and context evaluators. Even a null
// receiver evaluates its index; an index error must not disappear into null.
func (e *StorageExecutor) evaluateCypherSubscript(ctx context.Context, baseExpression, subscript string, evaluate func(string) (interface{}, bool, error)) (interface{}, bool, error) {
	base, ok, err := evaluate(baseExpression)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	if from, to, slice := staticSliceBounds(subscript); slice {
		return evaluateCypherListSlice(base, strings.TrimSpace(from), strings.TrimSpace(to), evaluate)
	}
	indexValue, ok, err := evaluate(subscript)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	if base == nil || indexValue == nil {
		return nil, true, nil
	}
	if sequence, lazy := base.(cypherRange); lazy {
		const policy = valueconvert.IntegerFloat | valueconvert.IntegerWholeFloat
		if index, ok := valueconvert.Int64(indexValue, policy); ok {
			return sequence.at(index), true, nil
		}
		if _, overflow := valueconvert.Int64(indexValue, policy|valueconvert.IntegerClampBounds); overflow {
			return nil, true, nil
		}
		// Preserve the ordinary error for a small list. Large sequences
		// cannot be rendered in an error message without materializing it.
		length, overflow := sequence.cardinality()
		if !overflow && length <= 32 {
			items, err := sequence.materialize(ctx)
			if err != nil {
				return nil, false, err
			}
			return nil, false, listSubscriptIndexError(items, indexValue)
		}
		return nil, false, invalidSubscriptTypeError("list index requires an INTEGER", indexValue)
	}
	_, isNode := base.(*storage.Node)
	_, isRelationship := base.(*storage.Edge)
	_, isRemote := base.(storage.RemoteEntityValue)
	if _, isObject := toStringAnyMap(base); isObject || isNode || isRelationship || isRemote {
		// A dynamic property access: n[key] is n.key.
		key, isString := indexValue.(string)
		if !isString {
			return nil, false, mapElementAccessByNonStringError(indexValue)
		}
		// n[key] reads the property n.key reads, and a deleted entity has no
		// property to read (#907).
		if err := deletedEntityReadFailure(ctx, base, deletedEntityPropertyValue); err != nil {
			return nil, false, err
		}
		value, ok := rowPropertyValue(e.queryVisibleValue(base), key)
		return value, ok, nil
	}
	if key, isKey := indexValue.(string); isKey && (isRuntimeTemporal(base) || isRuntimeDuration(base)) {
		// d['year'] reads the field d.year does.
		value, _, supported := evaluateTemporalProperty(base, key)
		if !supported {
			return nil, false, temporalNoSuchFieldError(key)
		}
		return value, true, nil
	}
	// Only a list is indexed by an integer: n.big[0] on a number is a
	// TypeError wherever it is read, a WHERE included (#907).
	items, isList := valueconvert.ReadList(base)
	if !isList {
		return nil, false, subscriptReceiverError(base, indexValue)
	}
	index, ok := rowSubscriptIndex(indexValue)
	if !ok {
		return nil, false, listSubscriptIndexError(base, indexValue)
	}
	if index < 0 {
		index += items.Len()
	}
	if index < 0 || index >= items.Len() {
		return nil, true, nil
	}
	return items.At(index), true, nil
}

func listSubscriptIndexError(base, index interface{}) error {
	if isRuntimeNumber(index) {
		return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", localization.CypherCoreListIndexNonInteger(neo4jValueRepr(index)))
	}
	// Indexing reads a list value, including the context literal reader's
	// homogeneous Go slices; render its items as Neo4j's virtual List.
	items, _ := cypherListValue(base)
	parts := make([]string, len(items))
	for i, item := range items {
		parts[i] = neo4jValueRepr(item)
	}
	list, value := "List{"+strings.Join(parts, ", ")+"}", neo4jValueRepr(index)
	message := localization.CypherCoreListIndexNonNumber(list, value)
	if boolean, ok := index.(bool); ok {
		message = localization.CypherCoreListIndexBoolean(list, value, boolean)
	}
	return localizedStatusError("Neo.ClientError.Statement.TypeError", "InvalidArgumentType", message)
}

func evaluateCypherListSlice(base interface{}, lowerExpression, upperExpression string, evaluate func(string) (interface{}, bool, error)) (interface{}, bool, error) {
	bound := func(expression string) (interface{}, bool, error) {
		if expression == "" {
			return nil, true, nil
		}
		return evaluate(expression)
	}
	lower, ok, err := bound(lowerExpression)
	if err != nil || !ok {
		return nil, false, err
	}
	upper, ok, err := bound(upperExpression)
	if err != nil || !ok {
		return nil, false, err
	}
	// Evaluate both bounds before null propagation so arithmetic failures
	// remain visible, but a null slice needs no runtime bound-type check.
	if base == nil || lowerExpression != "" && lower == nil || upperExpression != "" && upper == nil {
		return nil, true, nil
	}
	for _, value := range []interface{}{lower, upper} {
		if value != nil && !isCypherInteger(value) {
			return nil, false, invalidSubscriptTypeError("list slice bound requires an INTEGER", value)
		}
	}
	value, ok := cypherListSlice(base, lower, upper, lowerExpression != "", upperExpression != "")
	return value, ok, nil
}

// A row program can keep the receiver syntax across iterations. Resolve
// bindings, including a precomputed whole receiver, in the current row only.
type rowSubscriptNode struct {
	base, index     string
	variable, chain string
	rangeReceiver   bool
}

func prepareRowSubscript(base, index string) *rowSubscriptNode {
	base = strings.TrimSpace(base)
	variable, chain, _ := rowPropertyChainShape(base)
	_, _, rangeReceiver := rangeOperandCall(base)
	if rangeReceiver {
		_, _, slice := staticSliceBounds(index)
		rangeReceiver = !slice
	}
	return &rowSubscriptNode{base: base, index: index, variable: variable, chain: chain, rangeReceiver: rangeReceiver}
}

func (n *rowSubscriptNode) eval(ctx context.Context, e *StorageExecutor, values map[string]interface{}, _ [][]rowValueMemo) (interface{}, bool, error) {
	source, bound := values[n.variable]
	_, precomputed := values[n.base]
	borrow := n.variable != "" && bound && !precomputed
	rangeReceiver := n.rangeReceiver
	return e.evaluateCypherSubscript(ctx, n.base, n.index, func(part string) (interface{}, bool, error) {
		if rangeReceiver {
			rangeReceiver = false
			return e.evaluateRowRangeOperand(ctx, part, values, e.evaluateRowValue)
		}
		if !borrow {
			return e.evaluateRowValue(ctx, part, values)
		}
		// Only the receiver (the first operand) may borrow a typed list.
		borrow = false
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		value, ok, err := readRowPropertyChain(ctx, source, n.chain, e, false, deletedEntityPropertyValue, true)
		if err == nil && !ok {
			return nil, false, rowPropertyChainTypeError(source, n.chain)
		}
		return runtimeRowResult(value, ok, err)
	})
}
