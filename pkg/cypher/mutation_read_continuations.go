package cypher

import (
	"context"
	"strings"
	"unsafe"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A scalar projection keeps its own read phase across a later writing clause.
// It is not compared as a direct native value guard: only a subsequent actual
// predicate may ask for its fresh value. Direct reads keep COMMIT ownership.
type mutationDerivedScalar struct {
	first, last int
	binding     statementBindingID
	direct      bool
	resolved    bool
	phase       *storage.MutationReadPhase
	properties  []string
	input       pipelineRow
	expression  string
}

type mutationDerivedPredicate struct {
	first, last int
	phase       *storage.MutationReadPhase
	properties  []string
	input       pipelineRow
	expression  string
	accepted    bool
}

func mutationDerivedClause(ctx context.Context) (*mutationDerivedRun, pipelineClause, bool) {
	run, _ := ctx.Value(mutationDerivedRunKey{}).(*mutationDerivedRun)
	frame, observed := mutationReadUseFrameOf(ctx)
	if run == nil || !observed || frame.owner != run.uses {
		return nil, pipelineClause{}, false
	}
	for _, clause := range run.clauses {
		first, last := clause.syntax.Span()
		if first == frame.clauseStart && last == frame.clauseEnd {
			return run, clause, true
		}
	}
	return nil, pipelineClause{}, false
}

// projectionScalar starts at the actual canonical WITH evaluator, before it
// reads an input. The retained item span and binding declaration identify the
// producer; scalar equality and map addresses never establish an occurrence.
func projectionScalar(ctx context.Context, projection pipelineRowProjection, row pipelineRow) (*mutationDerivedScalar, error) {
	run, clause, found := mutationDerivedClause(ctx)
	if !found || clause.kind != pipelineClauseWith || projection.expressionStart < 0 {
		return nil, nil
	}
	plan := run.program.projections[clause.syntax.ID()]
	if plan == nil {
		return nil, nil
	}
	var output statementBindingID
	for _, item := range plan.projections {
		if item.expressionStart != projection.expressionStart || item.direct || item.isAggr {
			continue
		}
		for _, binding := range run.program.bindings {
			if binding.start == item.definitionStart && binding.end == item.definitionEnd && binding.name == item.alias {
				output = binding.id
				break
			}
		}
	}
	if output == 0 {
		return nil, nil
	}
	first, _ := clause.syntax.Span()
	first += projection.expressionStart
	var expression cypherantlr.SyntaxNode
	clause.syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
		start, _ := node.Span()
		if node.Rule() == cypherantlr.CypherParserRULE_expression && start == first && !expression.Valid() {
			expression = node
		}
		return nil
	})
	if !expression.Valid() || !mutationDerivedReadSafe(ctx, expression) {
		return nil, nil
	}
	first, last := expression.Span()
	input, derived, err := run.continuationInputs(ctx, row, first, last)
	if err != nil || !derived {
		return nil, err
	}
	if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedScalar{})) + valueSlotBytes + int64(len(projection.expression))); err != nil {
		return nil, err
	}
	phase, properties, err := run.capturePhase(ctx, clause, first, last)
	if err != nil {
		return nil, err
	}
	return &mutationDerivedScalar{first: first, last: last, binding: output, phase: phase, properties: properties, input: input, expression: strings.Clone(projection.expression)}, nil
}

func (run *mutationDerivedRun) scalarProduced(scalar *mutationDerivedScalar, value any, valid bool) {
	if scalar == nil {
		return
	}
	if !valid || !mutationDerivedScalarValue(value) {
		scalar.phase.Close()
		return
	}
	run.scalars = append(run.scalars, scalar)
}

// Numeric/boolean projections cover the approved scalar continuations. A
// variable-size derived body needs its own payload lease before it can escape
// a comparison callback; it is not silently treated as a borrowed literal.
func mutationDerivedScalarValue(value any) bool {
	switch value.(type) {
	case nil, bool, int, int64, float64:
		return true
	}
	return false
}

// mutationReadLiteral identifies look-through-free inputs to mutation reads.
// Strings may be borrowed as inputs, but are not unleased derived results.
func mutationReadLiteral(value any) bool {
	_, text := value.(string)
	return text || mutationDerivedScalarValue(value)
}

// continuationInputs admits only actual external compiler uses. A scalar
// binding with several observed producers is deliberately not resolved by its
// value: that domain remains with the native mandatory guard until an explicit
// occurrence owner can pair it. No query error or weaker guard is introduced.
func (run *mutationDerivedRun) continuationInputs(ctx context.Context, row pipelineRow, first, last int) (pipelineRow, bool, error) {
	selectValue := func(name string, value any) (any, bool, bool) {
		var binding statementBindingID
		for _, use := range run.program.uses {
			if use.name == name && use.start >= first && use.end <= last {
				binding = use.binding
				break
			}
		}
		if binding == 0 {
			return nil, false, true
		}
		if origin := run.inputOrigin(ctx, name, value, first, last); origin != nil {
			return origin, true, true
		}
		{
			var selected *mutationDerivedScalar
			for _, scalar := range run.scalars {
				if scalar.binding != binding {
					continue
				}
				if selected != nil {
					return nil, true, false
				}
				selected = scalar
			}
			if selected != nil {
				return selected, true, true
			}
		}
		return value, true, mutationReadLiteral(value)
	}
	bytes, count, derived := int64(mapHeaderBytes), 0, false
	for name, value := range row {
		selected, needed, valid := selectValue(name, value)
		if !valid {
			return nil, false, nil
		}
		if !needed {
			continue
		}
		count++
		bytes += stringHeaderBytes + valueSlotBytes + mapEntryBytes
		switch selected.(type) {
		case *mutationDerivedBinding, *mutationDerivedScalar:
			derived = true
		default:
			bytes += estimateValueBytes(selected)
		}
	}
	if !derived {
		return nil, false, nil
	}
	if err := run.memory.grow(bytes); err != nil {
		return nil, false, err
	}
	input := make(pipelineRow, count)
	for name, value := range row {
		selected, needed, _ := selectValue(name, value)
		if needed {
			input[name] = selected
		}
	}
	return input, true, nil
}

func captureDerivedPredicate(ctx context.Context, row pipelineRow) (*mutationDerivedPredicate, error) {
	run, clause, found := mutationDerivedClause(ctx)
	if !found || clause.kind != pipelineClauseWith {
		return nil, nil
	}
	where, _ := pipelineCriterionSyntax(clause)
	expression := where.ChildRule(cypherantlr.CypherParserRULE_expression)
	if !expression.Valid() || !mutationDerivedReadSafe(ctx, expression) {
		return nil, nil
	}
	first, last := expression.Span()
	if !run.crossEffectPredicateConsumer(clause, first, last) {
		return nil, nil
	}
	input, derived, err := run.continuationInputs(ctx, row, first, last)
	if err != nil || !derived {
		return nil, err
	}
	if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedPredicate{})) + valueSlotBytes + int64(len(expression.Code()))); err != nil {
		return nil, err
	}
	phase, properties, err := run.capturePhase(ctx, clause, first, last)
	if err != nil {
		return nil, err
	}
	return &mutationDerivedPredicate{first: first, last: last, phase: phase, properties: properties, input: input, expression: strings.Clone(expression.Code())}, nil
}

func (run *mutationDerivedRun) predicateProduced(predicate *mutationDerivedPredicate, accepted bool, err error) {
	if predicate == nil {
		return
	}
	if err != nil {
		predicate.phase.Close()
		return
	}
	predicate.accepted = accepted
	run.predicates = append(run.predicates, predicate)
}

type mutationScalarEvaluation struct {
	values map[*mutationDerivedScalar]any
	bytes  int64
}

func (scalar *mutationDerivedScalar) evaluate(ctx context.Context, run *mutationDerivedRun, comparison *storage.MutationReadComparison) (any, error) {
	evaluation := mutationScalarEvaluation{}
	defer func() { clear(evaluation.values); run.memory.give(evaluation.bytes) }()
	return scalar.evaluateResolved(ctx, run, comparison, &evaluation)
}

func (scalar *mutationDerivedScalar) evaluateResolved(ctx context.Context, run *mutationDerivedRun, comparison *storage.MutationReadComparison, evaluation *mutationScalarEvaluation) (any, error) {
	if value, found := evaluation.values[scalar]; found {
		return value, nil
	}
	var result any
	// Finish dependencies in their original phases before entering this
	// projection's phase. Native images cannot escape a phase callback.
	err := run.withResolvedScalars(ctx, comparison, scalar.input, evaluation, func(resolved pipelineRow) error {
		return run.executor.withMutationReadComparisonPhase(ctx, comparison, scalar.phase, func(inner context.Context, executor *StorageExecutor) error {
			return run.withContinuationInputs(inner, executor, resolved, scalar.properties, func(input pipelineRow) error {
				value, found := executor.evaluateRowExpressionWithContext(inner, scalar.expression, input)
				if err := getExpressionFailure(inner); err != nil {
					return err
				}
				if !found || !mutationDerivedScalarValue(value) {
					return storage.ErrConflict
				}
				result = value
				return nil
			})
		})
	})
	if err != nil {
		return nil, err
	}
	bytes := int64(unsafe.Sizeof(scalar)) + valueSlotBytes + mapEntryBytes
	if evaluation.values == nil {
		bytes += mapHeaderBytes
	}
	if err := run.memory.grow(bytes); err != nil {
		return nil, err
	}
	evaluation.bytes += bytes
	if evaluation.values == nil {
		evaluation.values = make(map[*mutationDerivedScalar]any)
	}
	evaluation.values[scalar] = result
	return result, nil
}

func (run *mutationDerivedRun) withContinuationInputs(ctx context.Context, executor *StorageExecutor, source pipelineRow, properties []string, visit func(pipelineRow) error) error {
	bytes := mapHeaderBytes + int64(len(source))*(stringHeaderBytes+valueSlotBytes+mapEntryBytes)
	if err := run.memory.grow(bytes); err != nil {
		return err
	}
	defer run.memory.give(bytes)
	var bodies int64
	input := make(pipelineRow, len(source))
	defer func() { clear(input); run.memory.give(bodies) }()
	for name, value := range source {
		value, body, err := run.inputValue(ctx, executor, value, properties)
		bodies += body
		if err != nil {
			return err
		}
		input[name] = value
	}
	return visit(input)
}

// withResolvedScalars resolves the immutable earlier-producer DAG before a
// consumer opens its phase. Literal inputs remain literal; only explicit
// producer references are evaluated. A producer can refer only to earlier
// emissions, so this walk cannot introduce a cycle.
func (run *mutationDerivedRun) withResolvedScalars(ctx context.Context, comparison *storage.MutationReadComparison, source pipelineRow, evaluation *mutationScalarEvaluation, visit func(pipelineRow) error) error {
	bytes := mapHeaderBytes + int64(len(source))*(stringHeaderBytes+valueSlotBytes+mapEntryBytes)
	if err := run.memory.grow(bytes); err != nil {
		return err
	}
	resolved := make(pipelineRow, len(source))
	defer func() { clear(resolved); run.memory.give(bytes) }()
	for name, value := range source {
		if scalar, ok := value.(*mutationDerivedScalar); ok {
			var err error
			value, err = scalar.evaluateResolved(ctx, run, comparison, evaluation)
			if err != nil {
				return err
			}
		}
		resolved[name] = value
	}
	return visit(resolved)
}

func (predicate *mutationDerivedPredicate) compare(ctx context.Context, run *mutationDerivedRun, comparison *storage.MutationReadComparison) error {
	evaluation := mutationScalarEvaluation{}
	defer func() { clear(evaluation.values); run.memory.give(evaluation.bytes) }()
	return run.withResolvedScalars(ctx, comparison, predicate.input, &evaluation, func(resolved pipelineRow) error {
		return run.executor.withMutationReadComparisonPhase(ctx, comparison, predicate.phase, func(inner context.Context, executor *StorageExecutor) error {
			return run.withContinuationInputs(inner, executor, resolved, predicate.properties, func(input pipelineRow) error {
				accepted := prepareRowPredicate(predicate.expression).holds(executor, inner, input)
				if err := getExpressionFailure(inner); err != nil {
					return err
				}
				if accepted != predicate.accepted {
					return storage.ErrConflict
				}
				return nil
			})
		})
	})
}

// Only a graph-property WITH before a later writer activates this optional
// owner. This uses the existing read plan, not a query-text classification.
func mutationDerivedPropertyClause(clause pipelineClause) bool {
	plan := mutationReadPlanFor(clause.syntax)
	if plan == nil {
		return false
	}
	first, last := clause.syntax.Span()
	for _, read := range plan.reads {
		if read.at >= first && read.at < last && read.kind == mutationReadProperty {
			return true
		}
	}
	return false
}

// A cross-effect predicate is a continuation of a potential derived value
// consumer, not a blanket population guard for constant MATCH/SET writes.
func (run *mutationDerivedRun) crossEffectPredicateConsumer(clause pipelineClause, first, last int) bool {
	priorEffect, after := false, false
	for _, candidate := range run.clauses {
		if candidate.syntax.ID() == clause.syntax.ID() {
			after = true
			continue
		}
		writing := candidate.kind == pipelineClauseSet || candidate.kind == pipelineClauseMerge || candidate.kind == pipelineClauseCreate
		if !after {
			priorEffect = priorEffect || writing
			continue
		}
		if !priorEffect {
			return false
		}
		if plan := run.program.projections[candidate.syntax.ID()]; plan != nil && plan.hasAggregate {
			return true
		}
		if !writing {
			continue
		}
		start, end := candidate.syntax.Span()
		for _, input := range run.program.uses {
			if input.start < first || input.end > last || input.binding == 0 {
				continue
			}
			for _, use := range run.program.uses {
				if use.binding == input.binding && use.start >= start && use.end <= end {
					return true
				}
			}
		}
	}
	return false
}

func (run *mutationDerivedRun) transferScalarOrigin(source, target statementBindingID) error {
	before := len(run.scalars)
	for _, scalar := range run.scalars[:before] {
		if scalar.binding != source {
			continue
		}
		known := false
		for _, existing := range run.scalars {
			if existing.binding == target && existing.phase == scalar.phase {
				known = true
				break
			}
		}
		if known {
			continue
		}
		if err := run.memory.grow(int64(unsafe.Sizeof(mutationDerivedScalar{})) + valueSlotBytes); err != nil {
			return err
		}
		copy := *scalar
		copy.binding = target
		run.scalars = append(run.scalars, &copy)
	}
	return nil
}
