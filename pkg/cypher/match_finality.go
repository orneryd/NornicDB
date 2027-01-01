package cypher

// LIMIT ends a read, and an index in the order of ORDER BY replaces the sort, only where
// nothing tests or sorts the rows again. What the read hands on is then final, so each
// of these has to hold by itself:
//
//   - A row counts only after every condition that is still to be asked (matchVerdict).
//   - A verdict serves another row only when asking again would give the same
//     (matchVerdict, conditionMayChange).
//   - A condition that may change is asked once for each row, so a read that may start
//     over does not have it (servesOrder).
//   - A condition that fails for something that is no row fails nothing. A read that ends
//     early is an attempt (attemptedRead), and a start node alone is no row
//     (startNodeCondition): only the plain way reports a failure, for a whole row.
//   - The order names the node the MATCH reads, not what the projection puts under the
//     same name (directNodeOrderForReturnAlias).
//   - A variable or a property is another one when it differs only in upper and lower
//     case, so names are compared exactly.

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// matchVerdict is what the WHERE of a node MATCH says about its read: whether a node that
// has passed it there may count, and whether that holds for the next row too.
type matchVerdict struct {
	where string
	reads textReferences
	path  bool // the WHERE reads the path, which is bound after the read
	drawn bool // a call in it may give another value for the next row
}

func newMatchVerdict(ctx context.Context, where, pathVariable string) matchVerdict {
	verdict := matchVerdict{where: where, reads: textReferencesFor(ctx, where)}
	verdict.path = pathVariable != "" && verdict.reads.has(pathVariable)
	verdict.drawn = conditionMayChange(ctx, where)
	return verdict
}

// ofRow reports whether the WHERE reads a value of row, so that its verdict is that
// row's alone. A parameter ("$name") is the same for every row, and variable is the
// node the MATCH itself reads.
func (v matchVerdict) ofRow(row pipelineRow, variable string) bool {
	for name := range row {
		if name != variable && !strings.HasPrefix(name, "$") && v.reads.has(name) {
			return true
		}
	}
	return false
}

// servesOrder reports whether a read may serve the order of the hint for a MATCH with this
// WHERE. Every ordered read asks it, of nodes and of relationship patterns. Each of them
// may start over: when another way reads less, when a condition fails, for the nodes that
// have no key, and when the index has changed under it. A condition that may change takes
// the ordinary way.
func (h pipelineMatchPhysicalHint) servesOrder(ctx context.Context, where string) bool {
	return h.orderRows.known && h.orderExpr != "" && !conditionMayChange(ctx, where)
}

type readAttemptContext struct {
	operandContext
	conditionFailure error // protected by failure.mu
}

type readAttemptKey struct{}

func (c *readAttemptContext) Value(key any) any {
	if _, own := key.(readAttemptKey); own {
		return c
	}
	return c.operandContext.Value(key)
}

func (c *readAttemptContext) failures() (failure, condition error) {
	c.failure.mu.Lock()
	defer c.failure.mu.Unlock()
	return c.failure.err, c.conditionFailure
}

// attemptedRead runs read, which may end early or give way to another one. A condition that
// fails in it may have been asked of a node that belongs to no row, or of a row that the
// other way does not meet. The read then has no answer, and the plain way decides. Any
// other failure ends the statement. A read without an answer gives back the memory it took,
// and what it read counts for no row of a PROFILE; its accesses stay.
//
// The place that records a failure says whose it is, not the error: whatever is recorded in
// the slot of an attempt is the store's, and only an askedCondition says the condition's.
func attemptedRead[T any](ctx context.Context, read func(context.Context) (T, bool, error)) (T, bool, error) {
	account := openReadAccount(ctx)
	attempt := &readAttemptContext{operandContext: operandContext{Context: ctx}}
	answer, used, err := read(attempt)
	failure, condition := attempt.failures()
	var none T
	// A refused memory limit is kept by the transaction's account, whoever met it.
	for _, cause := range []error{failure, err, memoryFailureFromContext(ctx)} {
		if cause != nil {
			recordExpressionFailure(ctx, cause)
			return none, true, cause
		}
	}
	if used && condition == nil {
		return answer, true, nil
	}
	account.giveBack()
	return none, false, ctx.Err()
}

// readAccount is what a statement had taken and counted when a read began. A read that is
// thrown away gives back what it has added: an attempt without an answer, the part of an
// ordered read before the index changed under it, and an answer that the check of the
// transaction does not accept.
type readAccount struct {
	memoryMark
	profile *profileRuntimeCollector
	seen    profileRows
}

func openReadAccount(ctx context.Context) readAccount {
	account := readAccount{memoryMark: markMemory(ctx), profile: profileRuntimeFromContext(ctx)}
	account.seen = account.profile.rowsUntilNow()
	return account
}

func (a readAccount) giveBack() {
	a.memoryMark.giveBack()
	a.profile.forgetRowsSince(a.seen)
}

// askedCondition asks a condition of one row after the other, with a failure slot of its
// own where its failure has to be told from the store's. TestWhoseFailureItIs lists
// the callers and the separate failure of a condition on a start node alone.
type askedCondition struct {
	ctx     context.Context    // to ask with
	outer   *expressionFailure // the slot of the read
	own     *operandContext    // nil: the failure is not set apart
	attempt *readAttemptContext
}

// askCondition sets the failure of where apart within an attempt. A condition that reads the
// store itself, a pattern or a subquery, is not set apart: nobody could say whose failure it
// is. It is only asked of whole rows (singleFreeVariable), so it may end the statement.
func askCondition(ctx context.Context, where string) askedCondition {
	slot := expressionErrorSlot(ctx)
	attempt, _ := ctx.Value(readAttemptKey{}).(*readAttemptContext)
	if attempt == nil || slot != &attempt.failure {
		return askedCondition{ctx: ctx, outer: slot}
	}
	if hasPatternOrSubquery(where) {
		return askedCondition{ctx: ctx, outer: slot, attempt: attempt}
	}
	own := &operandContext{Context: ctx}
	return askedCondition{ctx: own, outer: slot, own: own, attempt: attempt}
}

// answered hands a failure of the last question on as the condition's, and gives the answer.
func (a askedCondition) answered(holds bool) bool {
	if a.own != nil {
		if failure := getExpressionFailure(a.own); failure != nil {
			a.outer.mu.Lock()
			a.attempt.conditionFailure = failure
			a.outer.mu.Unlock()
		}
	}
	return holds
}

// stops reports whether something has failed, so that the read need not go on: it has no
// answer, or the statement ends.
func (a askedCondition) stops() bool {
	if a.outer == nil {
		return false
	}
	if a.attempt != nil {
		failure, condition := a.attempt.failures()
		return failure != nil || condition != nil
	}
	return a.outer.currentError() != nil
}

// startNodeCondition is the WHERE of a relationship pattern where it reads the start node
// alone and can refuse it before its relationships are read. A start node is no row yet:
// where the condition fails for it, it is not refused, and its paths ask again.
type startNodeCondition struct {
	predicate *preparedRowPredicate
	variable  string
	values    pipelineRow
	alone     *operandContext // the failure of a question about a node alone stays here
}

// startNodeConditionOf returns nil when the WHERE says nothing about a start node alone,
// or when it may say something else for the row.
func startNodeConditionOf(ctx context.Context, pattern nodePatternInfo, where string) *startNodeCondition {
	predicate := startNodePredicate(pattern, where)
	if predicate == nil || conditionMayChange(ctx, where) {
		return nil
	}
	return &startNodeCondition{predicate: predicate, variable: pattern.variable, values: pipelineNodeRow(ctx, pattern.variable, nil), alone: &operandContext{Context: ctx}}
}

func (c *startNodeCondition) refuses(e *StorageExecutor, node *storage.Node) (bool, error) {
	c.values[c.variable] = node
	holds := c.predicate.holds(e, c.alone, c.values)
	if getExpressionFailure(c.alone) == nil {
		return !holds, nil
	}
	// The WHERE of a start node alone reads no store (startNodePredicate), so the failure is
	// the condition's, but for what the statement itself has met.
	statement := c.alone.Context
	c.alone = &operandContext{Context: statement}
	if refused := memoryFailureFromContext(statement); refused != nil {
		recordExpressionFailure(statement, refused)
		return false, refused
	}
	return false, statement.Err()
}

// directNodeOrderForReturnAlias lets a plain property projection use the same
// ordered storage read as ORDER BY n.property. Computed aliases stay on the
// general projection sorter because their values are not stored in the index.
// It returns "" when the order names a variable that the projection has given to
// something else (RETURN {q: 0 - n.q} AS n ORDER BY n.q).
func directNodeOrderForReturnAlias(ctx context.Context, orderExpr string, items []returnItem) string {
	terms := parseOrderByClause(ctx, orderExpr)
	before := make(map[string]string, len(terms)) // the names that are sorted by
	for _, term := range terms {
		if base, _, direct := splitPostfixPropertyAccess(term.column); direct {
			before[base] = base
		}
	}
	if len(before) > 0 {
		projected := make(map[string]string, len(before))
		for _, item := range items {
			if _, sorted := before[item.alias]; sorted {
				projected[item.alias] = item.expr
			}
		}
		// Only n AS n is taken for what n was, and (n) AS n is not looked into.
		behind := scopeAfterProjection(make(map[string]string, len(before)), before, projected)
		for name := range before {
			if behind[name] != name {
				return ""
			}
		}
	}
	if len(terms) != 1 {
		return orderExpr
	}
	term := terms[0]
	if _, _, direct := splitPostfixPropertyAccess(term.column); direct {
		return orderExpr
	}
	var matched string
	for _, item := range items {
		if item.alias != term.column {
			continue
		}
		if matched != "" {
			return orderExpr // an ambiguous projection alias has no safe storage order
		}
		if _, _, direct := splitPostfixPropertyAccess(item.expr); !direct {
			return orderExpr
		}
		matched = item.expr
	}
	if matched == "" {
		return orderExpr
	}
	if term.descending {
		return matched + " DESC"
	}
	return matched
}
