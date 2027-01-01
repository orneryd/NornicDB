package cypher

import (
	"context"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/storage"
)

type expressionFailureKey struct{}

// expressionOperandFailureKey isolates only errors while preserving the
// statement's map ordering and REVEAL metadata in expressionFailureKey.
type expressionOperandFailureKey struct{}

// rowFallbackExpressionKey records dispatch ownership independently of the
// result/error contract, so context-only functions evaluate their children
// without handing the same whole expression back to the row evaluator.
type rowFallbackExpressionKey struct{}

// A fallback may call back into the row evaluator through a legacy reader.
// Carry its depth with its existing dispatch state, so a non-progressing read
// fails through the checked contract instead of exhausting the goroutine stack.
type rowFallbackState struct {
	text  string
	depth int
}

const maxRowFallbackDepth = 64

// handedOverRowExpression is the one writer of the row evaluator's dispatch
// state: the row evaluator hands expr to the shared evaluator, which owns it
// from here on. Every handoff route records it — the value fallback and the
// relationship-pattern fallback alike — so the shared evaluator never hands the
// same text back (handedBackByRowEvaluator) and the two evaluators cannot pass
// one text to each other without end.
//
// exhausted reports that the dispatch already carries the deepest bounded
// fallback: the caller fails the read through the checked contract instead of
// growing the goroutine stack.
func handedOverRowExpression(ctx context.Context, expr string) (handoff context.Context, exhausted bool) {
	state, _ := ctx.Value(rowFallbackExpressionKey{}).(rowFallbackState)
	if state.depth >= maxRowFallbackDepth {
		return ctx, true
	}
	return context.WithValue(ctx, rowFallbackExpressionKey{}, rowFallbackState{text: expr, depth: state.depth + 1}), false
}

// handedBackByRowEvaluator reports whether the row evaluator handed this exact
// expression to the shared evaluator for the dispatch in progress.
func handedBackByRowEvaluator(ctx context.Context, expr string) bool {
	state, _ := ctx.Value(rowFallbackExpressionKey{}).(rowFallbackState)
	return state.text != "" && logicalOperandKey(state.text) == logicalOperandKey(expr)
}

// deferredExpressionValue adapts a context evaluator to the logical fold's
// explicit error contract. A later deciding operand can discard this error.
func deferredExpressionValue(ctx context.Context, evaluate func(context.Context) interface{}) (interface{}, bool, error) {
	return deferredExpressionResult(ctx, func(ctx context.Context) (interface{}, bool, error) {
		return evaluate(ctx), true, nil
	})
}

// operandContext is the context of one evaluation of an operand: it keeps the
// operand's errors apart, and is its parent for everything else.
type operandContext struct {
	context.Context
	failure expressionFailure
}

func (c *operandContext) Value(key any) any {
	if _, own := key.(expressionOperandFailureKey); own {
		return &c.failure
	}
	return c.Context.Value(key)
}

// statementPart is ctx without the operands it is evaluated for: what is the same
// for every row that reaches the same place of a statement. It is also without the
// values of the row, which a body replaces with its own.
func statementPart(ctx context.Context) context.Context {
	for {
		switch layer := ctx.(type) {
		case *operandContext:
			ctx = layer.Context
		case *readAttemptContext:
			ctx = layer.Context
		case *valueBindingsContext:
			ctx = layer.Context
		default:
			return ctx
		}
	}
}

func deferredExpressionResult(ctx context.Context, evaluate func(context.Context) (interface{}, bool, error)) (interface{}, bool, error) {
	ctx = &operandContext{Context: ctx}
	value, ok, err := evaluate(ctx)
	if err == nil {
		err = getExpressionFailure(ctx)
	}
	return value, ok, err
}

// withExpressionFailureSlot gives ctx a slot that collects the first
// expression error of the statement (recordExpressionFailure), unless it
// has one: the running statement's own slot when there is one (no
// allocation), else a new one.
func withExpressionFailureSlot(ctx context.Context) context.Context {
	if ctx.Value(expressionFailureKey{}) != nil {
		return ctx
	}
	if statement, ok := ctx.Value(statementContextKey{}).(*statementContext); ok {
		statement.failure.active.Store(true)
		return ctx
	}
	return context.WithValue(ctx, expressionFailureKey{}, &expressionFailure{})
}

// expressionFailure carries the statement's first expression error, its map key
// ordering, and the reveal lease owner it recorded. readScopes is the opaque
// handle captured from the statement's actual context, not that context itself,
// so reveal metadata does not retain the owning request context.
type expressionFailure struct {
	mu              sync.Mutex
	err             error
	readScopeEngine *storage.BadgerEngine
	readScopes      storage.RevealScopes
	mapKeyOrders    map[uintptr][]string
	// noMapKeyOrders is set once the rows go to a consumer that does not read
	// the orders (dropMapKeyOrders).
	noMapKeyOrders bool
	active         atomic.Bool // The running statement has exposed this slot.
}

// dropMapKeyOrders forgets the statement's map orders and records no more. A
// transport that takes rows while they are made reads only their values; the
// orders of all of them would outlive every row.
func dropMapKeyOrders(ctx context.Context) {
	if failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure); ok && failure != nil {
		failure.mu.Lock()
		failure.mapKeyOrders, failure.noMapKeyOrders = nil, true
		failure.mu.Unlock()
	}
}

func (failure *expressionFailure) recordMapKeyOrder(value map[string]interface{}, keys []string) {
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if failure.noMapKeyOrders {
		return
	}
	if failure.mapKeyOrders == nil {
		failure.mapKeyOrders = make(map[uintptr][]string)
	}
	failure.mapKeyOrders[uintptr(reflect.ValueOf(value).UnsafePointer())] = keys
}

// transferMapKeyOrder rebinds one observed map's order to its owned copy.
// Source and destination may be the same statement metadata map.
func transferMapKeyOrder(sourceOrders, targetOrders map[uintptr][]string, source, copied map[string]interface{}) {
	if keys, found := sourceOrders[uintptr(reflect.ValueOf(source).UnsafePointer())]; found {
		targetOrders[uintptr(reflect.ValueOf(copied).UnsafePointer())] = slices.Clone(keys)
	}
}

func (failure *expressionFailure) copyMapKeyOrder(source, copied map[string]interface{}) {
	failure.mu.Lock()
	defer failure.mu.Unlock()
	transferMapKeyOrder(failure.mapKeyOrders, failure.mapKeyOrders, source, copied)
}

// mapKeyOrder is the order in which the statement wrote value's keys, nil when
// value is no map literal of the statement.
func mapKeyOrder(ctx context.Context, value map[string]interface{}) []string {
	failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure)
	if !ok {
		return nil
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if keys := failure.mapKeyOrders[uintptr(reflect.ValueOf(value).UnsafePointer())]; len(keys) == len(value) {
		return slices.Clone(keys)
	}
	return nil
}

func snapshotMapKeyOrders(ctx context.Context) map[uintptr][]string {
	failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure)
	if !ok {
		return nil
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	if len(failure.mapKeyOrders) == 0 {
		return nil
	}
	orders := make(map[uintptr][]string, len(failure.mapKeyOrders))
	for pointer, keys := range failure.mapKeyOrders {
		orders[pointer] = append([]string(nil), keys...)
	}
	return orders
}

func recordExpressionFailure(ctx context.Context, err error) {
	if failure := expressionErrorSlot(ctx); failure != nil {
		failure.mu.Lock()
		if failure.err == nil {
			failure.err = err
		}
		failure.mu.Unlock()
	}
}

// getExpressionFailure returns the first error, or the condition's failure
// when the active slot belongs to an attempted read.
func getExpressionFailure(ctx context.Context) error {
	if operand, ok := ctx.Value(expressionOperandFailureKey{}).(*expressionFailure); ok {
		if attempt, ok := ctx.Value(readAttemptKey{}).(*readAttemptContext); ok && operand == &attempt.failure {
			err, condition := attempt.failures()
			if err != nil {
				return err
			}
			return condition
		}
		return operand.currentError()
	}
	failure, _ := ctx.Value(expressionFailureKey{}).(*expressionFailure)
	return failure.currentError()
}

func (failure *expressionFailure) currentError() error {
	if failure == nil {
		return nil
	}
	failure.mu.Lock()
	defer failure.mu.Unlock()
	return failure.err
}

func expressionErrorSlot(ctx context.Context) *expressionFailure {
	if failure, ok := ctx.Value(expressionOperandFailureKey{}).(*expressionFailure); ok {
		return failure
	}
	failure, _ := ctx.Value(expressionFailureKey{}).(*expressionFailure)
	return failure
}

// rowValuesInExpressionContext overrides the statement context for a deferred
// operand; nested context evaluators must record their errors in that operand.
func rowValuesInExpressionContext(ctx context.Context, values map[string]interface{}) map[string]interface{} {
	scope := make(map[string]interface{}, len(values)+1)
	for name, value := range values {
		scope[name] = value
	}
	scope[rowStatementContextKey] = ctx
	return scope
}

// deferredRowOperand keeps a subquery operand's statement errors local until
// the surrounding OR decides whether they count.
func deferredRowOperand(ctx context.Context, values map[string]interface{}, evaluate func(context.Context, map[string]interface{}) (interface{}, bool, error)) (interface{}, bool, error) {
	return deferredExpressionResult(ctx, func(ctx context.Context) (interface{}, bool, error) {
		return evaluate(ctx, rowValuesInExpressionContext(ctx, values))
	})
}

// rowOperandRecordsFailure identifies operations whose adapters record errors
// through the statement context, rather than returning them explicitly.
func rowOperandRecordsFailure(expression string) bool {
	return mayContainSubqueryExpression(expression)
}
