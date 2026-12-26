package cypher

import (
	"context"
	"slices"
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
	// tailed is set with the first tail, which is kept in place.
	tailed bool
	tail   clauseTail
	tails  []*clauseTail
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
	clauseAnalysisUnionBranches
	clauseAnalysisPatternBindingsMatch
	clauseAnalysisPatternBindingsOptionalMatch
	clauseAnalysisPatternBindingsCreate
	clauseAnalysisPatternBindingsMerge
	clauseAnalysisMatchParts
	clauseAnalysisReferences
	clauseAnalysisSubqueryQueryExists
	clauseAnalysisSubqueryQueryCount
	clauseAnalysisSubqueryQueryCollect
	clauseAnalysisBoundChain
	clauseAnalysisTopLevelAnd
	clauseAnalysisBoundNode
	clauseAnalysisNodeSeek
	clauseAnalysisNodeDemand
	clauseAnalysisTraversal
	clauseAnalysisShortestPath
	clauseAnalysisQuantifiedPath
	clauseAnalysisUnusedProperties
	clauseAnalysisRelationshipEqualities
	clauseAnalysisOuterSeek
	clauseAnalysisListPredicate
	clauseAnalysisWhereByVariable
	clauseAnalysisPagination
	clauseAnalysisProjectionValidation
	clauseAnalysisAggregates
	clauseAnalysisProjection
	clauseAnalysisProjectionScope
	clauseAnalysisStatement
	clauseAnalysisPrograms
	clauseAnalysisOptionalMatch
	clauseAnalysisOptionalMatches
	clauseAnalysisSet
	clauseAnalysisMerge
	clauseAnalysisMergeActions
	clauseAnalysisMatchTexts
	clauseAnalysisOrderTerms
	clauseAnalysisDelete
	clauseAnalysisRemove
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

// keptByName is a reading of one text that also depends on names, kept for each.
type keptByName[T any] struct {
	mu    sync.Mutex
	known map[string]T
}

// nameAnalysisFor is clauseAnalysisFor for a reading that depends on name too.
func nameAnalysisFor[T any](ctx context.Context, kind pipelineClauseAnalysis, text, name string, read func(context.Context) T) T {
	plan := pipelineClausePlanFor(ctx, text)
	if plan == nil {
		return read(ctx)
	}
	kept := plannedAnalysis(ctx, plan, kind, text, func(string) *keptByName[T] { return &keptByName[T]{known: make(map[string]T, 1)} })
	kept.mu.Lock()
	defer kept.mu.Unlock()
	value, known := kept.known[name]
	if !known {
		if value = read(ctx); ctx.Err() == nil {
			kept.known[name] = value
		}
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
	if r.text == "" {
		return false
	}
	if r.kept == nil {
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

// clauseTail is what the operators read from the clauses behind their own.
type clauseTail struct {
	key     clauseTailKey
	clauses []pipelineClause
	hint    lazyReading[*matchHintPlan]
	first   lazyReading[*orderedFirstProjection]
	ordered lazyReading[bool]
	// Of one clause alone: a CALL { … }, or a WITH.
	call   lazyReading[*callClausePlan]
	with   lazyReading[*withClausePlan]
	window lazyReading[*withWindowPlan]
	// What the clauses write to nodes that a MERGE may match.
	nodeWrites lazyReading[*mergeNodeWrites]
}

// clauseTailFor returns the statement's reading of clauses.
func clauseTailFor(ctx context.Context, clauses []pipelineClause) *clauseTail {
	plans := pipelineClausePlansOf(ctx)
	key, named := clauseTailKeyOf(clauses)
	if plans == nil || !named {
		return &clauseTail{clauses: clauses}
	}
	plans.mu.Lock()
	defer plans.mu.Unlock()
	if !plans.tailed {
		plans.tailed, plans.tail.key, plans.tail.clauses = true, key, clauses
	}
	if plans.tail.key == key {
		return &plans.tail
	}
	for _, tail := range plans.tails {
		if tail.key == key {
			return tail
		}
	}
	tail := &clauseTail{key: key, clauses: clauses}
	if len(plans.tails) < clauseTailLimit {
		plans.tails = append(plans.tails, tail)
	}
	return tail
}

// matchHint is the physical hint the clauses give the MATCH before them.
func (t *clauseTail) matchHint(ctx context.Context, e *StorageExecutor) *matchHintPlan {
	return t.hint.get(ctx, func() *matchHintPlan { return e.readMatchHintPlan(ctx, t.clauses) })
}

// orderedFirst is the first value of each group that the first two clauses, both
// WITH, take from ordered rows, nil when they do anything else.
func (t *clauseTail) orderedFirst(ctx context.Context) *orderedFirstProjection {
	if len(t.clauses) < 2 || t.clauses[0].kind != pipelineClauseWith || t.clauses[1].kind != pipelineClauseWith {
		return nil
	}
	return t.first.get(ctx, func() *orderedFirstProjection {
		if plan, supported := compileOrderedFirstProjection(ctx, t.clauses[0], t.clauses[1]); supported {
			return &plan
		}
		return nil
	})
}

// callPlan is the reading of the CALL { … } that is the one clause.
func (t *clauseTail) callPlan(ctx context.Context) *callClausePlan {
	return t.call.get(ctx, func() *callClausePlan { return readCallClausePlan(t.clauses[0]) })
}

// withPlan is the reading of the WITH that is the one clause.
func (t *clauseTail) withPlan(ctx context.Context) *withClausePlan {
	return t.with.get(ctx, func() *withClausePlan { return readWithClausePlan(ctx, t.clauses[0]) })
}

// withWindow is the same WITH as a window over its rows.
func (t *clauseTail) withWindow(ctx context.Context) *withWindowPlan {
	return t.window.get(ctx, func() *withWindowPlan { return readWithWindowPlan(ctx, t.clauses[0]) })
}

// orders reports whether one of the clauses has an ORDER BY.
func (t *clauseTail) orders(ctx context.Context) bool {
	return t.ordered.get(ctx, func() bool {
		for _, clause := range t.clauses {
			if topLevelKeywordIndex(ctx, clause.text, "ORDER BY") >= 0 {
				return true
			}
		}
		return false
	})
}

// pipelineStatement is a statement's split into the clauses the pipeline runs.
type pipelineStatement struct {
	clauses []pipelineClause
	ok      bool
	// callSubquery reports a CALL { … } of the statement's own.
	callSubquery bool
}

// pipelineStatementFor returns the split of a statement, or of a body that
// runs as one for every row.
func pipelineStatementFor(ctx context.Context, text string) pipelineStatement {
	if err := ctx.Err(); err != nil {
		recordExpressionFailure(ctx, err)
		return pipelineStatement{}
	}
	statement := clauseAnalysisFor(ctx, clauseAnalysisStatement, text, func(text string) pipelineStatement {
		statement := pipelineStatement{callSubquery: firstTopLevelCallSubquery(ctx, text) >= 0}
		statement.clauses, statement.ok = canExecuteAsPipeline(ctx, text)
		return statement
	})
	// Each run may adjust its own list.
	statement.clauses = slices.Clone(statement.clauses)
	return statement
}

// boundPrograms are the programs of one text by the names it is given: a body
// that runs for each row is given the same names every time.
type boundPrograms struct {
	mu       sync.Mutex
	programs []givenNamesProgram
}

type givenNamesProgram struct {
	incoming, retained []string
	role               boundBodyRole
	cypher25           bool
	presentation       string
	generation         uint64
	program            *boundStatementProgram
}

// boundProgramsFor returns the statement's programs of text, nil without plans.
func boundProgramsFor(ctx context.Context, text string) *boundPrograms {
	plan := pipelineClausePlanFor(ctx, text)
	if plan == nil {
		return nil
	}
	return plannedAnalysis(ctx, plan, clauseAnalysisPrograms, text, func(string) *boundPrograms { return &boundPrograms{} })
}

func (p *boundPrograms) find(wanted givenNamesProgram, incoming map[string]struct{}, retained pipelineRow) *boundStatementProgram {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, known := range p.programs {
		if known.role == wanted.role && known.cypher25 == wanted.cypher25 && known.generation == wanted.generation &&
			known.presentation == wanted.presentation && givesNames(incoming, known.incoming) && len(retained) == len(known.retained) && givesNames(retained, known.retained) {
			return known.program
		}
	}
	return nil
}

// givesNames reports whether given holds names and, beside parameters, no other.
func givesNames[V any](given map[string]V, names []string) bool {
	for _, name := range names {
		if _, found := given[name]; !found {
			return false
		}
	}
	count := 0
	for name := range given {
		if len(name) == 0 || name[0] != '$' {
			count++
		}
	}
	return count <= len(names)
}

func (p *boundPrograms) keep(program givenNamesProgram) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.programs) < 8 {
		p.programs = append(p.programs, program)
	}
}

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
