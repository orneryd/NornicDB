package cypher

import (
	"context"
	"sync"
	"sync/atomic"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

// A correlated CALL subquery runs its body once for every outer row, and each
// clause reads its own text for each run: the WHERE's conjuncts, the
// pattern's structure, the quantified path, the projection's aliases, the
// body's RETURN columns. The text is the same for every row; only the row's
// values change. pipelineClausePlans is the statement's parsed form of those
// texts: one plan per text, built on first use and shared by every row and
// every nested subquery of the statement. Each analysis in a plan is the
// result of the existing parser, run once; nothing here parses on its own.
// Each execution of a statement has plans of its own (withPipelineClausePlans), and
// they end with it (endPipelineClausePlans): a statement that a procedure or another
// statement runs may have the same text in another version of the language, on another
// database or with other parameters. A context outside a statement has none: an
// analysis reads its text for the one use.
type pipelineClausePlans struct {
	mu sync.Mutex
	// The first texts and tails are found by comparing them: an ordinary
	// statement has no more, and needs no maps.
	texts [6]textPlan
	count int
	plans map[string]*pipelineClausePlan
}

type textPlan struct {
	text string
	plan *pipelineClausePlan
}

// find returns the plan of text, nil when there is none yet.
func (plans *pipelineClausePlans) find(text string) *pipelineClausePlan {
	for index := 0; index < plans.count && index < len(plans.texts); index++ {
		if plans.texts[index].text == text {
			return plans.texts[index].plan
		}
	}
	return plans.plans[text]
}

func (plans *pipelineClausePlans) add(text string) *pipelineClausePlan {
	plan := &pipelineClausePlan{}
	if plans.count < len(plans.texts) {
		plans.texts[plans.count] = textPlan{text: text, plan: plan}
	} else {
		if plans.plans == nil {
			plans.plans = make(map[string]*pipelineClausePlan)
		}
		plans.plans[text] = plan
	}
	plans.count++
	return plan
}

// pipelineClausePlanLimit bounds a statement's plans: a body that builds a
// new text for each row gets no plan beyond it, and parses that text as it
// would without plans.
const pipelineClausePlanLimit = 1024

type pipelineClausePlansKey struct{}

// pipelineClauseAnalysis names one analysis of a clause text.
type pipelineClauseAnalysis int

const (
	clauseAnalysisPatternStructure pipelineClauseAnalysis = iota
	clauseAnalysisPatternBindingsOptionalMatch
	clauseAnalysisReferences
	clauseAnalysisBoundChain
	clauseAnalysisTopLevelAnd
	clauseAnalysisBoundNode
	clauseAnalysisNodeSeek
	clauseAnalysisNodeDemand
	clauseAnalysisCount
)

// pipelineClausePlan holds the analyses of one clause text. A text is read
// by few of the analyses, often by one, so a plan holds a slot for each one it
// has met, the first in place.
type pipelineClausePlan struct {
	mu    sync.Mutex
	used  bool
	first pipelineClauseAnalysisSlot
	more  []*pipelineClauseAnalysisSlot
}

// pipelineClauseAnalysisSlot is one analysis of a plan, built once.
type pipelineClauseAnalysisSlot struct {
	kind pipelineClauseAnalysis
	lazyReading[any]
}

// slot returns kind's slot, allocating it on first use.
func (plan *pipelineClausePlan) slot(kind pipelineClauseAnalysis) *pipelineClauseAnalysisSlot {
	plan.mu.Lock()
	defer plan.mu.Unlock()
	if !plan.used {
		plan.used, plan.first.kind = true, kind
	}
	if plan.first.kind == kind {
		return &plan.first
	}
	for _, slot := range plan.more {
		if slot.kind == kind {
			return slot
		}
	}
	slot := &pipelineClauseAnalysisSlot{kind: kind}
	plan.more = append(plan.more, slot)
	return slot
}

// withPipelineClausePlans returns ctx with the clause plans of one execution, in
// place of those of a statement around it.
func withPipelineClausePlans(ctx context.Context) context.Context {
	execution := &executionClausePlans{Context: ctx}
	execution.plans.Store(&pipelineClausePlans{})
	return execution
}

// executionClausePlans is the context of one execution that has its plans.
type executionClausePlans struct {
	context.Context
	plans atomic.Pointer[pipelineClausePlans]
}

func (e *executionClausePlans) Value(key any) any {
	if _, own := key.(pipelineClausePlansKey); own {
		return e
	}
	return e.Context.Value(key)
}

// pipelineClausePlansOf returns the plans of the execution that ctx belongs to, nil
// for none and after its end.
func pipelineClausePlansOf(ctx context.Context) *pipelineClausePlans {
	if execution, ok := ctx.Value(pipelineClausePlansKey{}).(*executionClausePlans); ok {
		return execution.plans.Load()
	}
	return nil
}

// endPipelineClausePlans ends the plans of ctx with their execution. A context of the
// statement may live longer (a retained predicate has one); the readings do not.
func endPipelineClausePlans(ctx context.Context) {
	if execution, ok := ctx.Value(pipelineClausePlansKey{}).(*executionClausePlans); ok {
		execution.plans.Store(nil)
	}
}

// pipelineClausePlanFor returns the plan of text, nil without plans in ctx
// or past pipelineClausePlanLimit.
func pipelineClausePlanFor(ctx context.Context, text string) *pipelineClausePlan {
	plans := pipelineClausePlansOf(ctx)
	if plans == nil {
		return nil
	}
	plans.mu.Lock()
	defer plans.mu.Unlock()
	plan := plans.find(text)
	if plan == nil && plans.count < pipelineClausePlanLimit {
		plan = plans.add(text)
	}
	return plan
}

// pipelineClausePlanBuildHook, when set, sees each analysis a plan builds
// (tests count parses with it).
var pipelineClausePlanBuildHook atomic.Pointer[func(pipelineClauseAnalysis, string)]

// clauseAnalysisFor returns parse(text) from text's plan in ctx, parsing on
// the plan's first use, or parse(text) without a plan. The result is shared
// by every caller of the statement: callers never modify it. A reading that the
// statement's cancellation stopped is its caller's alone, who finds ctx done.
func clauseAnalysisFor[T any](ctx context.Context, kind pipelineClauseAnalysis, text string, parse func(string) T) T {
	plan := pipelineClausePlanFor(ctx, text)
	if plan == nil {
		return parse(text)
	}
	return plannedAnalysis(ctx, plan, kind, text, parse)
}

// plannedAnalysis is clauseAnalysisFor with text's plan in hand.
func plannedAnalysis[T any](ctx context.Context, plan *pipelineClausePlan, kind pipelineClauseAnalysis, text string, parse func(string) T) T {
	slot := plan.slot(kind)
	if !slot.done.Load() {
		return buildAnalysis(ctx, slot, text, parse)
	}
	value, _ := slot.value.(T)
	return value
}

func buildAnalysis[T any](ctx context.Context, slot *pipelineClauseAnalysisSlot, text string, parse func(string) T) T {
	slot.mu.Lock()
	defer slot.mu.Unlock()
	if slot.done.Load() {
		value, _ := slot.value.(T)
		return value
	}
	if hook := pipelineClausePlanBuildHook.Load(); hook != nil {
		(*hook)(slot.kind, text)
	}
	value := parse(text)
	if ctx.Err() == nil {
		slot.value = value
		slot.done.Store(true)
	}
	return value
}

// lazyReading is a reading made on its first use, and kept unless ctx was cancelled
// meanwhile. A reader may ask for others while it reads, never for itself.
type lazyReading[T any] struct {
	done  atomic.Bool
	mu    sync.Mutex
	value T
}

func (r *lazyReading[T]) get(ctx context.Context, read func() T) T {
	if !r.done.Load() {
		return r.fill(ctx, read)
	}
	return r.value
}

func (r *lazyReading[T]) fill(ctx context.Context, read func() T) T {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done.Load() {
		return r.value
	}
	value := read()
	if ctx.Err() == nil {
		r.value = value
		r.done.Store(true)
	}
	return value
}

// textReferences answers which variables a clause text reads
// (referencesVariable). With the statement's plans it looks for a name once.
type textReferences struct {
	text string
	kept *keptReferences
}

type keptReferences struct {
	mu    sync.Mutex
	names map[string]bool
}

// textReferencesFor returns the references of text.
func textReferencesFor(ctx context.Context, text string) textReferences {
	references := textReferences{text: text}
	if text == "" {
		return references
	}
	if plan := pipelineClausePlanFor(ctx, text); plan != nil {
		references.kept = plannedAnalysis(ctx, plan, clauseAnalysisReferences, text, func(string) *keptReferences {
			return &keptReferences{names: make(map[string]bool)}
		})
	}
	return references
}

func (r textReferences) has(name string) bool {
	if r.text == "" || r.kept == nil {
		return referencesVariable(r.text, name)
	}
	r.kept.mu.Lock()
	defer r.kept.mu.Unlock()
	reads, known := r.kept.names[name]
	if !known {
		reads = referencesVariable(r.text, name)
		r.kept.names[name] = reads
	}
	return reads
}

// clauseTailKey names clauses that follow one another in a statement by their
// place in its syntax, and by the first one's text: an operator may hand on a
// clause without the modifiers it has served itself.
type clauseTailKey struct {
	statement            cypherantlr.SyntaxIdentity
	first, last, clauses int
	text                 string
}

// clauseTailKeyOf is the key of clauses; ok is false for clauses that keep no
// syntax of one statement.
func clauseTailKeyOf(clauses []pipelineClause) (key clauseTailKey, ok bool) {
	if len(clauses) == 0 {
		return clauseTailKey{first: -1}, true
	}
	first, last := clauses[0].syntax, clauses[len(clauses)-1].syntax
	if !first.Valid() || !last.Valid() || first.Identity() != last.Identity() {
		return key, false
	}
	return clauseTailKey{statement: first.Identity(), first: first.ID(), last: last.ID(), clauses: len(clauses), text: clauses[0].text}, true
}

// clauseTailLimit bounds the tails of a statement, which are as many as its
// clauses.
const clauseTailLimit = 256

// nodeDemand is what a WHERE and the clauses after it read of one variable
// (readPipelineNodeDemand).
type nodeDemand struct {
	key        nodeDemandKey
	properties []string
	header     nodeHeaderDemand
	complete   bool
}

// nodeDemandKey names a demand of a WHERE: the variable, and the clauses after
// the MATCH by their place in the statement's syntax.
type nodeDemandKey struct {
	variable   string
	generation uint64
	tail       clauseTailKey
}

type nodeDemands struct {
	mu      sync.Mutex
	demands []nodeDemand
}

// nodeDemandFor returns the statement's demand of variable, whose properties
// the caller must not change. Clauses without retained syntax have no name to
// keep a demand under, and a cancelled reading is not a complete one.
func nodeDemandFor(ctx context.Context, variable, where string, readTail []pipelineClause) (demand nodeDemand) {
	read := func() nodeDemand {
		demand.properties, demand.header, demand.complete = readPipelineNodeDemand(ctx, variable, where, readTail)
		return demand
	}
	key := nodeDemandKey{variable: variable, generation: cypherfn.InputImageGeneration()}
	named := false
	key.tail, named = clauseTailKeyOf(readTail)
	plan := pipelineClausePlanFor(ctx, where)
	if plan == nil || !named {
		return read()
	}
	kept := plannedAnalysis(ctx, plan, clauseAnalysisNodeDemand, where, func(string) *nodeDemands {
		return &nodeDemands{}
	})
	kept.mu.Lock()
	defer kept.mu.Unlock()
	for index := range kept.demands {
		if kept.demands[index].key == key {
			return kept.demands[index]
		}
	}
	if read(); ctx.Err() == nil && len(kept.demands) < clauseTailLimit {
		demand.key = key
		kept.demands = append(kept.demands, demand)
	}
	return demand
}
