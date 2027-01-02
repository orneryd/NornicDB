package cypher

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
)

// pipelineRun is a body of the statement set up to run for a row: the executor
// and the context of its clauses, the maps that hold the row, and what the
// operators of the clauses need whichever row it is. The statement keeps the runs
// of a body, so a later row only puts its values in (pipelineRuns).
//
// A run serves one row at a time. A body that is reached again inside itself, or
// by another goroutine, takes a run of its own. When a row ends its values are
// taken out again (empty): the maps and buffers stay, nothing in them does.
type pipelineRun struct {
	runs  *pipelineRuns
	under *StorageExecutor
	base  context.Context // the statement's part of the context (statementPart)
	// bound: the caller's context has values of its row, so the body's has too.
	bound bool
	// root is the parent of every context of the run.
	root *runContext
	// charged is set while the statement is charged for keeping the run.
	charged bool

	executor *StorageExecutor
	ctx      context.Context
	// call is a CALL { … }, whose row is its context's bindings too, and given the
	// names it was set up with.
	call  bool
	given []string

	// names are those that the rows of the body's caller give, and where each
	// value goes; own of them are the row's, the others an outer body's.
	names    []givenName
	own      int
	above    int                    // names bound by the executor above
	bindings map[string]interface{} // the caller's row, for the context
	imports  pipelineRow            // what stays visible behind a WITH
	row      pipelineRow            // the body's first row
	rows     [1]pipelineRow
	scope    map[string]struct{}

	// entry is set by the first row (executePipeline).
	entry *keptEntry
	clauseRuns
}

// keptEntry is the entry of a run's statement with what the first row added to it.
type keptEntry struct {
	pipelineEntry
	ctx     context.Context // with the program the clauses belong to
	scope   []string        // the names given, without parameters
	rowSize int             // of the first row
}

// clauseRuns is what clauses that run for one row after the other keep: those of a
// body, or those after an UNWIND in it.
type clauseRuns struct {
	// ready is false for clauses that each row sets up.
	ready bool
	// setUp is made when the clauses run for the first time (runPipelineClauses).
	setUp *clauseSetUp
}

// clauseSetUp is the context that the clauses run in, with their program, and what
// the operator of each keeps.
type clauseSetUp struct {
	ctx     context.Context
	from    plansInUse // that it was read from
	clauses []clauseRun
}

// holds reports whether the set-up can serve another row.
func (s *clauseSetUp) holds() bool { return s != nil && s.from.current() }

// ofClauses is what the clauses of run keep, nil without a run.
func (run *pipelineRun) ofClauses() *clauseRuns {
	if run == nil {
		return nil
	}
	return &run.clauseRuns
}

// runContext is the context of the rows that a run serves: the statement's part, which
// never changes, and what each row has of its own, which statementPart leaves out. An
// error so reaches the operand that this row evaluates. Whoever asks for anything else,
// also after the row, a connection that is still being opened for instance, gets the
// statement's answer.
//
// The row's own part is only for this package. Code that is not part of it can come
// back with the context it got (Execute), at any time; what such code ran in is not
// used for another row (HandedOut).
type runContext struct {
	context.Context
	row    context.Context
	handed atomic.Bool
}

func (c *runContext) Value(key any) any {
	switch key.(type) {
	case expressionOperandFailureKey, valueBindingsKey:
		return c.row.Value(key)
	case cypherfn.ContextOwnerKey:
		return c
	}
	return c.Context.Value(key)
}

// HandedOut notes that code outside has a context of the run, and so one of every run
// around it.
func (c *runContext) HandedOut() {
	c.handed.Store(true)
	cypherfn.HandOut(c.row)
}

// givenName is a name of the caller's row.
type givenName struct {
	name string
	// variable is false for the evaluator's own keys, which begin with a zero
	// byte; imported also excludes parameters.
	variable, imported bool
	// outer is a name that only the executor above has bound.
	outer bool
	// first reports a value of the body's first row.
	first bool
}

// clauseRun is what the operator of one clause keeps in a run.
type clauseRun struct {
	match      *matchRun
	validation []projectionValidationPlan
	validated  bool
	unbounded  bool // no SKIP or LIMIT
	// rest has what the clauses after an UNWIND keep, which run for all its rows.
	rest *clauseRuns
}

// following returns the part of run for the clauses after this one, nil when the body
// is set up for each row.
func (c *clauseRun) following(run *clauseRuns) *clauseRuns {
	if c == nil || !run.ready {
		return nil
	}
	if c.rest == nil {
		c.rest = &clauseRuns{ready: true}
	}
	return c.rest
}

// matchRun is a MATCH that streams its rows, set up for whatever rows come in.
type matchRun struct {
	input  matchInput
	source pipelineRowSource
	names  []string // that the pattern binds
	oneRow bool
}

// matchInput is where a kept MATCH finds the rows of this time.
type matchInput struct {
	source pipelineRowSource
	rows   []pipelineRow
}

func (in *matchInput) visit(yield func(pipelineRow) bool) bool {
	if in.source != nil {
		return in.source(yield)
	}
	for _, row := range in.rows {
		if !yield(row) {
			break
		}
	}
	return true
}

// pipelineRuns are the runs of one body that no row uses.
type pipelineRuns struct {
	mu   sync.Mutex
	free []*pipelineRun
	// passed counts the runs that went since a row last took one.
	passed int
	// closed is set when the runs had to go: none is taken back.
	closed bool
	// memory is what the runs of the execution are charged; listed (guarded by its
	// lock) that it knows these.
	memory *heldMemory
	listed bool
	// admitted is whether the clauses of the body can be kept.
	admitted lazyReading[bool]
}

// keepable reports whether the runs of a body with these clauses can be kept.
func (runs *pipelineRuns) keepable(ctx context.Context, clauses []pipelineClause) bool {
	return runs.admitted.get(ctx, func() bool { return pipelineClausesKeepable(clauses) })
}

// pipelineRunsPassed is how many runs may go without a row taking one: every row
// has a context of its own then, and the body is set up for each of them.
const pipelineRunsPassed = 16

// pipelineRunLimit bounds the free runs of a body: they are as many as the body
// was used at once, or as the contexts it ran under.
const pipelineRunLimit = 4

// pipelineRunsFor returns the statement's runs of the body text, nil when a row
// sets the body up for itself (pipelineRunsKept).
func pipelineRunsFor(ctx context.Context, text string) *pipelineRuns {
	if !pipelineRunsKept(ctx) {
		return nil
	}
	plans, plan := pipelineClausePlansOf(ctx), pipelineClausePlanFor(ctx, text)
	if plans == nil || plan == nil {
		return nil
	}
	return plannedAnalysis(ctx, plan, clauseAnalysisRuns, text, func(string) *pipelineRuns { return &pipelineRuns{memory: &plans.memory} })
}

// pipelineRunsKept reports whether ctx is of a statement whose bodies' runs are kept.
// In a statement that writes the context records what the row read, PROFILE counts
// each row's reads, and a retained predicate outlives the searches that ask it.
func pipelineRunsKept(ctx context.Context) bool {
	return !pipelineMutationSourcesEnabled(ctx) && profileRuntimeFromContext(ctx) == nil && ctx.Value(retainedPredicateKey{}) == nil
}

// pipelineRunsOfClauses returns the statement's runs of the clauses of a CALL { … }.
func pipelineRunsOfClauses(ctx context.Context, clauses []pipelineClause) *pipelineRuns {
	if len(clauses) == 0 || !pipelineRunsKept(ctx) {
		return nil
	}
	if tail := clauseTailFor(ctx, clauses); tail.kept {
		return &tail.runs
	}
	return nil
}

// take returns a free run that was set up under the same executor and at the same
// place of the statement, nil when there is none. It serves the row of ctx now.
func (runs *pipelineRuns) take(under *StorageExecutor, ctx context.Context, bound bool) *pipelineRun {
	if runs == nil {
		return nil
	}
	base := statementPart(ctx)
	runs.mu.Lock()
	defer runs.mu.Unlock()
	for index := len(runs.free) - 1; index >= 0; index-- {
		if run := runs.free[index]; run.under == under && run.base == base && run.bound == bound {
			runs.passed = 0
			runs.free = slices.Delete(runs.free, index, index+1)
			run.root.row = ctx
			return run
		}
	}
	return nil
}

// newRun is a run for the row of ctx. The other ends of its life are end and, for the
// oldest of too many, give.
func (runs *pipelineRuns) newRun(under *StorageExecutor, ctx context.Context, bound bool) *pipelineRun {
	base := statementPart(ctx)
	root := &runContext{Context: base, row: ctx}
	return &pipelineRun{runs: runs, under: under, base: base, bound: bound, root: root, ctx: root}
}

// give ends the row of run: its values are taken out, and the run is kept for
// another row. It is let go when the row failed, when the body must be set up for
// each row, when code outside may still have its context, when enough others are free,
// and when the statement needs the room.
func (run *pipelineRun) give(failed bool) {
	if failed || !run.ready || run.root.handed.Load() || !run.empty() {
		run.end()
		return
	}
	run.root.row = run.base
	runs := run.runs
	var gone []*pipelineRun
	runs.mu.Lock()
	switch {
	case runs.closed:
		gone = append(gone, run)
	case len(runs.free) < pipelineRunLimit && runs.passed < pipelineRunsPassed:
		runs.free = append(runs.free, run)
	case runs.passed < pipelineRunsPassed:
		runs.passed++
		gone = append(gone, runs.free[0])
		runs.free = append(slices.Delete(runs.free, 0, 1), run)
	default:
		gone, runs.free = append(runs.free, run), nil // nothing of the rows stays
	}
	runs.mu.Unlock()
	for _, other := range gone {
		other.end()
	}
}

// keep marks run as one that the statement keeps, and charges it. Where memory is
// short the body is set up for each row, as if it could not be kept.
func (run *pipelineRun) keep() {
	run.ready = run.runs.memory.hold(memoryScopeFromContext(run.ctx), run.runs, pipelineRunBytes)
	run.charged = run.ready
}

// end lets run go.
func (run *pipelineRun) end() {
	run.ready = false
	if run.charged {
		run.charged = false
		run.runs.memory.letGo(pipelineRunBytes)
	}
}

// close lets the free runs go, and each one in use after its row.
func (runs *pipelineRuns) close() {
	runs.mu.Lock()
	defer runs.mu.Unlock()
	runs.free, runs.closed = nil, true
}

// empty takes the row's values out of run. It reports false when an operator
// left something of its own in the first row.
func (run *pipelineRun) empty() bool {
	size := len(run.row)
	if run.call {
		clear(run.row)
	} else {
		if size != run.entry.rowSize {
			return false
		}
		for _, given := range run.names {
			if given.first {
				run.row[given.name] = nil
			}
		}
		clear(run.executor.fabricRecordBindings)
	}
	clear(run.bindings)
	clear(run.imports)
	run.forgetInput()
	return true
}

// forgetInput takes the rows that the clauses read out of what they keep.
func (run *clauseRuns) forgetInput() {
	if run.setUp == nil {
		return
	}
	for index := range run.setUp.clauses {
		clause := &run.setUp.clauses[index]
		if clause.match != nil {
			clause.match.input = matchInput{}
		}
		if clause.rest != nil {
			clause.rest.forgetInput()
		}
	}
}

// put gives run the values of a row. It reports false for a row with other names
// than the run was set up for.
func (run *pipelineRun) put(values map[string]interface{}) bool {
	above := run.under.fabricRecordBindings
	if len(values) != run.own || len(above) != run.above {
		return false
	}
	for index := range run.names {
		given := &run.names[index]
		from := values
		if given.outer {
			from = above
		}
		value, found := from[given.name]
		if !found {
			return false
		}
		if run.bindings != nil && !given.outer {
			run.bindings[given.name] = value
		}
		if given.variable {
			run.executor.fabricRecordBindings[given.name] = value
		}
		if given.imported && run.imports != nil {
			run.imports[given.name] = value
		}
		if given.first {
			run.row[given.name] = value
		}
	}
	return true
}

// subqueryRun returns a run of the body query of an EXISTS, COUNT or COLLECT for
// a row with values. withImports is set for a body with a WITH.
func (e *StorageExecutor) subqueryRun(ctx context.Context, query string, values map[string]interface{}, withImports bool) *pipelineRun {
	runs := pipelineRunsFor(ctx, query)
	bound := len(valueBindingsFromContext(ctx)) != 0
	run := runs.take(e, ctx, bound)
	if run != nil {
		if run.put(values) {
			return run
		}
		run.end()
	}
	run = runs.newRun(e, ctx, bound)
	run.own, run.above = len(values), len(e.fabricRecordBindings)
	run.names = make([]givenName, 0, run.own+run.above)
	for name := range values {
		variable := !strings.HasPrefix(name, "\x00")
		run.names = append(run.names, givenName{name: name, variable: variable, imported: variable && !strings.HasPrefix(name, "$")})
	}
	for name := range e.fabricRecordBindings {
		if _, own := values[name]; !own {
			run.names = append(run.names, givenName{name: name, variable: true, outer: true})
		}
	}
	// Correlated expression imports remain visible across a WITH horizon. The
	// existing context masks them when a nested CALL selects its own imports.
	// Without a WITH there is no dropping horizon and the row already owns them.
	if withImports {
		run.imports = make(pipelineRow, len(values))
	}
	// The expression's current lexical row owns its imports. A traversal's
	// ambient context may still bind the same name to an earlier endpoint;
	// it must not replace a quantifier/comprehension/reduce local in the body.
	// Without an ambient value scope the correlated executor already seeds
	// the pipeline from values, so it needs no additional context allocation.
	if bound {
		run.bindings = make(map[string]interface{}, len(values))
	}
	run.executor = e.correlatedSubqueryExecutor(ctx, nil)
	run.put(values)
	if withImports {
		run.ctx = withPipelineImports(run.ctx, run.imports)
	}
	if run.bindings != nil {
		run.ctx = withValueBindings(run.ctx, run.bindings)
	}
	return run
}

// callRun returns a run of the clauses of a CALL { … } for the input row of one outer
// row. names are those that the body imports, retained the ones that its WITHs do
// not drop.
func (e *StorageExecutor) callRun(ctx context.Context, clauses []pipelineClause, input pipelineRow, names, retained []string) *pipelineRun {
	runs := pipelineRunsOfClauses(ctx, clauses)
	run := runs.take(e, ctx, true)
	if run == nil {
		run = runs.newRun(e, ctx, true)
		run.executor, run.call = e, true
		run.row, run.scope = make(pipelineRow, len(names)), make(map[string]struct{}, len(names))
		if runs != nil && runs.keepable(ctx, clauses) {
			run.keep()
		}
	}
	for name, value := range input {
		if strings.HasPrefix(name, "$") {
			run.row[name] = value
		}
	}
	clear(run.scope)
	for _, name := range names {
		if value, exists := input[name]; exists {
			run.row[name] = value
			run.scope[name] = struct{}{}
		}
	}
	setUp := run.imports == nil || !givesNames(run.scope, run.given)
	if setUp {
		// The first row, or one with other names than those before it.
		run.setUp = nil
		run.imports, run.given = make(pipelineRow, len(retained)), run.given[:0]
		for name := range run.scope {
			run.given = append(run.given, name)
		}
	}
	for _, name := range retained {
		run.imports[name] = run.row[name]
	}
	if setUp {
		run.ctx = withPipelineImports(withValueBindings(run.root, run.row), run.imports)
	}
	return run
}

// firstRows are the rows that a kept body starts with.
func (run *pipelineRun) firstRows() []pipelineRow {
	run.rows[0] = run.row
	return run.rows[:]
}

// keepEntry gives run the entry of its statement, the context with the statement's
// program, the names it starts with and its first row, which names the values that
// change with each row.
func (run *pipelineRun) keepEntry(ctx context.Context, entry pipelineEntry, scope map[string]struct{}, row pipelineRow) {
	if run.runs == nil || !run.runs.keepable(ctx, entry.clauses) {
		return
	}
	names := make([]string, 0, len(scope))
	for name := range scope {
		names = append(names, name)
	}
	parameters := parameterRowValues(ctx)
	for index := range run.names {
		given := &run.names[index]
		_, given.first = row[given.name]
		if _, parameter := parameters[given.name]; parameter {
			given.first = false
		}
	}
	run.entry = &keptEntry{pipelineEntry: entry, ctx: ctx, scope: names, rowSize: len(row)}
	run.scope, run.row = scope, row
	run.keep()
}

// pipelineRunBytes is what a kept run and its empty maps and buffers take.
const pipelineRunBytes = 4 << 10

// pipelineClausesKeepable reports whether the operators of clauses can serve another
// row: a clause that writes records its row's reads in the context, and one that is a
// procedure hands its context out each time.
func pipelineClausesKeepable(clauses []pipelineClause) bool {
	for _, clause := range clauses {
		switch clause.kind {
		case pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseWith, pipelineClauseUnwind,
			pipelineClauseReturn, pipelineClauseLet, pipelineClauseFilter, pipelineClauseCallSubquery:
		default:
			return false
		}
	}
	return true
}

// serves reports whether the kept MATCH was set up for such an input.
func (match *matchRun) serves(source pipelineRowSource, rows []pipelineRow) bool {
	return match != nil && match.oneRow == (source == nil && len(rows) == 1)
}

// feed gives the kept MATCH its input and returns its rows; scope gets the names it
// binds.
func (match *matchRun) feed(source pipelineRowSource, rows []pipelineRow, scope map[string]struct{}) pipelineRowSource {
	match.input = matchInput{source: source, rows: rows}
	for _, name := range match.names {
		scope[name] = struct{}{}
	}
	return match.source
}

// keep sets the MATCH up for the next rows: its source, and the names of clause.
func (match *matchRun) keep(ctx context.Context, e *StorageExecutor, source pipelineRowSource, clause string) *matchRun {
	names := make(map[string]struct{})
	addPipelinePatternBindings(ctx, e, names, clause, "MATCH")
	for name := range names {
		match.names = append(match.names, name)
	}
	match.source = source
	return match
}
