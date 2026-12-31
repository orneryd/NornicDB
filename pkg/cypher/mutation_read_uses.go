package cypher

import (
	"context"
	"strings"
	"sync"
	"unsafe"
)

// mutationReadUse is an actually evaluated named read. Its source identity is
// the admitted program, the invocation of that program and the compiler's
// binding/use span. It is not inferred from the value or an entity's shape.
// This receipt alone never claims that a function is safe to evaluate again.
type mutationReadUse struct {
	program    *boundStatementProgram
	invocation uint64
	binding    statementBindingID
	start, end int
}

// mutationReadUseOwner owns synchronous expression-use observations for one
// statement. The receiver observes actual evaluation only; it must not turn a
// native direct-read discrepancy into an early statement conflict. Native
// direct/opaque guards still belong to their existing COMMIT owner.
//
// This owner is opt-in. Installing it does not discharge any native demand or
// create population claims. A caller must close it after expression producers
// have joined; closed owners release compiled programs and receiver captures.
type mutationReadUseOwner struct {
	programMemory    mutationDomainMemory
	programOwnership *profileProgramOwnership[*rowValueProgram]
	programsActive   sync.WaitGroup
	mu               sync.Mutex
	program          *boundStatementProgram
	next             uint64
	closed           bool
	failure          error
	receive          func(context.Context, mutationReadUse, any) error
	programs         profileProgramCache[*rowValueProgram]
}

type mutationReadUseFrame struct {
	program                *boundStatementProgram
	owner                  *mutationReadUseOwner
	invocation             uint64
	clauseStart, clauseEnd int
	clause                 pipelineClause
	clauseSource           string
	chainedClauses         []pipelineClause
}

type mutationReadUseFrameKey struct{}

func (owner *mutationReadUseOwner) invocation(ctx context.Context, clause pipelineClause, following ...pipelineClause) (context.Context, error) {
	if err := ctx.Err(); err != nil {
		return ctx, err
	}
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.failure != nil {
		return ctx, owner.failure
	}
	if owner.closed || !boundStatementAddresses(owner.program, clause.syntax) {
		return ctx, unresolvedStatementError()
	}
	start, end := clause.syntax.Span()
	source := clause.syntax.Source()
	for _, next := range following {
		if !boundStatementAddresses(owner.program, next.syntax) || next.syntax.Identity() != clause.syntax.Identity() {
			return ctx, unresolvedStatementError()
		}
		_, end = next.syntax.Span()
	}
	owner.next++
	return context.WithValue(ctx, mutationReadUseFrameKey{}, mutationReadUseFrame{program: owner.program, owner: owner, invocation: owner.next, clauseStart: start, clauseEnd: end, clause: clause, clauseSource: source[start:end], chainedClauses: following}), nil
}

func mutationReadUseFrameOf(ctx context.Context) (mutationReadUseFrame, bool) {
	frame, found := ctx.Value(mutationReadUseFrameKey{}).(mutationReadUseFrame)
	if !found || frame.owner == nil {
		return frame, false
	}
	// A nested execution may inherit the context but bind a different program.
	// Equal numeric spans and names do not authorize an outer observation.
	program, _ := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
	return frame, program == frame.program
}

func (owner *mutationReadUseOwner) close() {
	owner.mu.Lock()
	owner.closed = true
	owner.program, owner.receive = nil, nil
	owner.mu.Unlock()
	// Compilation publication checks owner state while holding cache.mu. Never
	// hold owner.mu while waiting for the cache or in-flight compiler candidates.
	owner.programsActive.Wait()
	owner.programs.mu.Lock()
	owner.programs.programs = nil
	owner.programs.mu.Unlock()
	owner.mu.Lock()
	owner.programOwnership = nil
	owner.mu.Unlock()
	owner.programMemory.close()
}

func (frame mutationReadUseFrame) namedRead(ctx context.Context, relative int, name string, value any) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	owner := frame.owner
	owner.mu.Lock()
	if owner.failure != nil {
		err := owner.failure
		owner.mu.Unlock()
		return err
	}
	if owner.closed || owner.program == nil {
		owner.mu.Unlock()
		return unresolvedStatementError()
	}
	start := frame.clauseStart + relative
	var observed mutationReadUse
	for _, use := range owner.program.uses {
		if _, runs := frame.clauseAt(use.clauseStart, use.clauseEnd); runs && use.start == start && use.name == name {
			observed = mutationReadUse{program: owner.program, invocation: frame.invocation, binding: use.binding, start: use.start, end: use.end}
			break
		}
	}
	receive := owner.receive
	owner.mu.Unlock()
	// No compiled local use means no claim, including caller literals. The
	// independent native guard remains; no identity is invented here.
	if observed.binding == 0 || receive == nil {
		return nil
	}
	if err := receive(ctx, observed, value); err != nil {
		owner.mu.Lock()
		if owner.failure == nil {
			owner.failure = err
		}
		err = owner.failure
		owner.mu.Unlock()
		return err
	}
	return nil
}

// clauseAt returns the clause of the frame that is written from start to end.
func (frame mutationReadUseFrame) clauseAt(start, end int) (pipelineClause, bool) {
	if first, last := frame.clause.syntax.Span(); first == start && last == end {
		return frame.clause, true
	}
	for _, clause := range frame.chainedClauses {
		if first, last := clause.syntax.Span(); first == start && last == end {
			return clause, true
		}
	}
	return pipelineClause{}, false
}

func (frame mutationReadUseFrame) valueProgram(ctx context.Context, expression string) *rowValueProgram {
	owner := frame.owner
	owner.mu.Lock()
	err := owner.failure
	if err == nil && owner.closed {
		err = unresolvedStatementError()
	}
	if err == nil && owner.programOwnership == nil {
		// The policy and its six receiver-bound function environments are owned by
		// this optional expression owner, not any ordinary/global program cache.
		bytes := int64(unsafe.Sizeof(profileProgramOwnership[*rowValueProgram]{})) + 6*2*int64(unsafe.Sizeof(uintptr(0)))
		err = owner.programMemory.grow(bytes)
		if err == nil {
			owner.programOwnership = &profileProgramOwnership[*rowValueProgram]{prepare: owner.prepareProgram, retain: owner.retainProgram, reserve: owner.programMemory.grow, release: owner.programMemory.give, valid: owner.validProgram, failed: owner.failedProgram}
		} else {
			owner.failure = err
		}
	}
	ownership := owner.programOwnership
	if err == nil {
		owner.programsActive.Add(1)
	}
	owner.mu.Unlock()
	if err != nil {
		return &rowValueProgram{root: &mutationReadUseFailedNode{err: err}}
	}
	defer owner.programsActive.Done()
	return owner.programs.programOwned(ctx, expression, compileMutationReadUseValue, ownership)
}

type mutationReadUseFailedNode struct{ err error }

func (node *mutationReadUseFailedNode) eval(context.Context, *StorageExecutor, map[string]interface{}, [][]rowValueMemo) (any, bool, error) {
	return nil, false, node.err
}

// rowReadUseValueNode wraps only an opt-in source-bearing compilation. The
// canonical evaluator still owns operand order, short-circuiting, value/error
// semantics and graph access. No ordinary cached AST gains fields or wrappers.
type rowReadUseValueNode struct {
	start int
	inner rowValueNode
}

func (node *rowReadUseValueNode) eval(ctx context.Context, e *StorageExecutor, values map[string]interface{}, frames [][]rowValueMemo) (any, bool, error) {
	value, found, err := node.inner.eval(ctx, e, values, frames)
	if err != nil || !found {
		return value, found, err
	}
	frame, observed := mutationReadUseFrameOf(ctx)
	if !observed {
		return value, found, nil
	}
	base, bound := ctx.Value(profileSourceBaseKey{}).(int)
	if !bound {
		return value, found, nil
	}
	name := ""
	switch inner := rowValueShape(node.inner).(type) {
	case *rowPropertyChainNode:
		name = inner.variable
	case *rowTextNode:
		if _, supplied := values[inner.text]; supplied {
			name = inner.text
		}
	case *rowBoundNode:
		// The bound form's whole-expression override ran only if the row
		// actually supplied it. Its inner compiled read has its own wrapper.
		if _, supplied := values[inner.text]; supplied {
			name = inner.text
		}
	}
	if name != "" {
		if err := frame.namedRead(ctx, base+node.start, name, values[name]); err != nil {
			return nil, false, err
		}
	}
	return value, found, nil
}

func compileMutationReadUseValue(ctx context.Context, expression string) *rowValueProgram {
	compiler := rowValueCompiler{origins: true, readUses: true}
	root, _ := compiler.compile(ctx, expressionPart(expression))
	return &rowValueProgram{root: &profileSourceProgramNode{root: root}}
}

// rowExpressionOriginsEnabled extends the existing optional PROFILE origin
// transport to opted-in read uses. It does not enable PROFILE collection.
func rowExpressionOriginsEnabled(ctx context.Context) bool {
	if profileRuntimeFromContext(ctx) != nil {
		return true
	}
	_, observed := mutationReadUseFrameOf(ctx)
	return observed
}

// expressionOrigin returns where a part of this invocation's admitted clause
// starts in it. The part says so itself: the canonical readers of a clause keep
// the start with each part, also in a reading that several clauses with one text
// share. The clause must hold the part's text at that start. A part without a
// start has no provenance, and is never repaired by searching for matching text.
func (frame mutationReadUseFrame) expressionOrigin(ctx context.Context, part expressionFragment) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	owner := frame.owner
	owner.mu.Lock()
	defer owner.mu.Unlock()
	if owner.failure != nil {
		return 0, owner.failure
	}
	if owner.closed || owner.program == nil {
		return 0, unresolvedStatementError()
	}
	if part.text == "" || part.start < 0 || part.start > len(frame.clauseSource) || !strings.HasPrefix(frame.clauseSource[part.start:], part.text) {
		return 0, unresolvedStatementError()
	}
	return part.start, nil
}
