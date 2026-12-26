package cypher

import (
	"context"
	"slices"
	"strings"
	"sync"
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
	base  context.Context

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

	// entry and clauses are set by the first row (executePipeline,
	// runPipelineClauseRows). ready is false for a body that each row sets up.
	entry   *pipelineEntry
	program context.Context
	clauses []clauseRun
	ready   bool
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
}

// pipelineRunLimit bounds the free runs of a body: they are as many as the body
// was used at once, or as the contexts it ran under.
const pipelineRunLimit = 4

// pipelineRunsFor returns the statement's runs of the body text, nil when a row
// sets the body up for itself: in a statement that writes the context
// records what the row read, and PROFILE counts each row's reads.
func pipelineRunsFor(ctx context.Context, text string) *pipelineRuns {
	if pipelineMutationSourcesEnabled(ctx) || profileRuntimeFromContext(ctx) != nil {
		return nil
	}
	plan := pipelineClausePlanFor(ctx, text)
	if plan == nil {
		return nil
	}
	return plannedAnalysis(ctx, plan, clauseAnalysisRuns, text, func(string) *pipelineRuns { return &pipelineRuns{} })
}

// pipelineRunsOfClauses returns the statement's runs of the clauses of a CALL { … }.
func pipelineRunsOfClauses(ctx context.Context, clauses []pipelineClause) *pipelineRuns {
	if len(clauses) == 0 || pipelineMutationSourcesEnabled(ctx) || profileRuntimeFromContext(ctx) != nil {
		return nil
	}
	return &clauseTailFor(ctx, clauses).runs
}

// take returns a free run that was set up under the same executor and context,
// nil when there is none.
func (runs *pipelineRuns) take(under *StorageExecutor, base context.Context) *pipelineRun {
	if runs == nil {
		return nil
	}
	runs.mu.Lock()
	defer runs.mu.Unlock()
	for index := len(runs.free) - 1; index >= 0; index-- {
		if run := runs.free[index]; run.under == under && run.base == base {
			runs.free = slices.Delete(runs.free, index, index+1)
			return run
		}
	}
	return nil
}

// give takes the row's values out of run and keeps it for another row, unless
// the body must be set up for each row.
func (run *pipelineRun) give() {
	if !run.ready || !run.empty() {
		return
	}
	runs := run.runs
	runs.mu.Lock()
	defer runs.mu.Unlock()
	if len(runs.free) == pipelineRunLimit {
		runs.free = slices.Delete(runs.free, 0, 1)
	}
	runs.free = append(runs.free, run)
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
	for index := range run.clauses {
		if match := run.clauses[index].match; match != nil {
			match.input = matchInput{}
		}
	}
	return true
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
	if run := runs.take(e, ctx); run != nil && run.put(values) {
		return run
	}
	run := &pipelineRun{runs: runs, under: e, base: ctx, ctx: ctx}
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
	if len(valueBindingsFromContext(ctx)) != 0 {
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
	run := runs.take(e, ctx)
	if run == nil {
		run = &pipelineRun{runs: runs, under: e, base: ctx, executor: e, call: true, ready: runs != nil && pipelineClausesKeepable(clauses)}
		run.row, run.scope = make(pipelineRow, len(names)), make(map[string]struct{}, len(names))
		if run.ready {
			run.count(ctx)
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
	if run.ctx != nil && !givesNames(run.scope, run.given) {
		// The outer rows before this one had other names.
		run.program, run.clauses, run.ctx = nil, nil, nil
	}
	if run.ctx == nil {
		run.imports, run.given = make(pipelineRow, len(retained)), run.given[:0]
		for name := range run.scope {
			run.given = append(run.given, name)
		}
	}
	for _, name := range retained {
		run.imports[name] = run.row[name]
	}
	if run.ctx == nil {
		run.ctx = withPipelineImports(withValueBindings(ctx, run.row), run.imports)
	}
	return run
}

// firstRows are the rows that a kept body starts with.
func (run *pipelineRun) firstRows() []pipelineRow {
	run.rows[0] = run.row
	return run.rows[:]
}

// keepEntry gives run the entry of its statement, the names it starts with and its
// first row, which names the values that change with each row.
func (run *pipelineRun) keepEntry(entry pipelineEntry, scope map[string]struct{}, row pipelineRow) {
	if run.runs == nil || !pipelineClausesKeepable(entry.clauses) {
		return
	}
	entry.rowSize = len(row)
	entry.scope = make([]string, 0, len(scope))
	for name := range scope {
		entry.scope = append(entry.scope, name)
	}
	parameters := parameterRowValues(entry.ctx)
	for index := range run.names {
		given := &run.names[index]
		_, given.first = row[given.name]
		if _, parameter := parameters[given.name]; parameter {
			given.first = false
		}
	}
	run.entry, run.scope, run.row, run.ready = &entry, scope, row, true
	run.count(entry.ctx)
}

// pipelineRunBytes is what a kept run and its empty maps and buffers take.
const pipelineRunBytes = 4 << 10

// count adds a kept run to the statement's memory. Going over the limit fails the
// statement where it takes memory next.
func (run *pipelineRun) count(ctx context.Context) {
	_ = memoryScopeFromContext(ctx).grow(pipelineRunBytes)
}

// pipelineClausesKeepable reports whether clauses hand their context and rows to
// nothing that can outlive the row: a procedure can be anyone's code, and a
// clause that writes records its row's reads in the context.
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
