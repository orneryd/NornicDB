// Author: Codex, NOR-180 terminal outcome retention, 29 October 2026; the
// invocation's committed work by Claude, 30 October 2026.
package cypher

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/apocio"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
)

// statementOutcome belongs to the semantic statement, not a registered Execute
// frame or a result object. Dispatch, PROFILE, Fabric and batched subqueries can
// re-enter execution or rebuild results without losing a successful commit.
// Publication is monotonic: a later independent execution error still returns
// that error, but cancellation or accounting during deferred completion must
// not report rollback for writes already stored. No publication occurs for rolled-back, read-only or
// still-open explicit writes. Fabric participants may publish concurrently.
type statementOutcome struct {
	state atomic.Pointer[statementOutcomeState]
	// change is the strongest audit.Change that was accepted, zero for none. It
	// is written by publishStatementChange only.
	change atomic.Uint32
}

// A snapshot is immutable after publication. Commit truth and required terminal
// failures share the existing context allocation but remain independent facts.
type statementOutcomeState struct {
	committed bool
	failures  nornicerrors.TerminalOutcomes
}

// Published states are immutable, so the common commit publications share
// these values and allocate nothing. They are built by the one transition.
var (
	committedStatementOutcome, _     = nextStatementOutcome(nil, true, true, nil)
	committedWorkStatementOutcome, _ = nextStatementOutcome(nil, false, true, nil)
)

// nextStatementOutcome is the one transition of a statement's outcome state,
// and the only writer of its fields. committed publishes the statement's own
// commit; work notes that native work committed within it (its own commit or a
// nested independent child's), which its returned terminal outcome must carry;
// outcome records a terminal failure. A terminal failure never publishes a
// commit, and publishing a commit never clears a recorded terminal failure.
func nextStatementOutcome(previous *statementOutcomeState, committed, work bool, outcome error) (statementOutcomeState, bool) {
	state := statementOutcomeState{}
	if previous != nil {
		state = *previous
	}
	changed := committed && !state.committed
	state.committed = state.committed || committed
	if work {
		var noted bool
		state.failures, noted = state.failures.RecordCommit()
		changed = changed || noted
	}
	if outcome != nil {
		var recorded bool
		state.failures, recorded = state.failures.Record(outcome)
		changed = changed || recorded
	}
	return state, changed
}

func (o *statementOutcome) committed() bool {
	state := o.state.Load()
	return state != nil && state.committed
}

// record publishes the next state of the statement's outcome. A first plain
// commit publication shares the prebuilt states and allocates nothing.
func (o *statementOutcome) record(committed, work bool, outcome error) {
	for {
		previous := o.state.Load()
		var next *statementOutcomeState
		switch {
		case previous == nil && outcome == nil && committed && work:
			next = &committedStatementOutcome
		case previous == nil && outcome == nil && !committed && work:
			next = &committedWorkStatementOutcome
		default:
			state, changed := nextStatementOutcome(previous, committed, work, outcome)
			if !changed {
				return
			}
			next = &state
		}
		if o.state.CompareAndSwap(previous, next) {
			return
		}
	}
}

func (o *statementOutcome) hasTerminalFailures() bool {
	state := o.state.Load()
	return state != nil && !state.failures.Empty()
}

func (o *statementOutcome) retainTerminalFailures(primary error) error {
	if state := o.state.Load(); state != nil {
		return state.failures.Retain(primary)
	}
	return primary
}

// Keep the outcome in the existing statement-clock/provider context allocation.
// Transparent routing explicitly shares an outcome; public Execute calls start
// fresh outcomes even if their caller retained an earlier execution context.
type statementExecutionContext struct {
	context.Context
	instant                time.Time // Value exposes its stable address without boxing the clock.
	binding                *QueryEmbedderBinding
	embedders              *statementEmbedders
	outcome                *statementOutcome
	owned                  statementOutcome
	mutationSources        *pipelineRecordedSources // Immutable inherited slot; child scopes override through context.WithValue.
	nodeImages             statementNodeImagePolicy
	guardRelationshipReads storage.EdgeMatchReadPolicy
	apocIO                 apocio.Capability          // One handle to this statement's APOC I/O capability.
	outer                  *statementExecutionContext // The statement that runs this one, or nil.
	notes                  resultNotes                // What its result rests on, as far as it is to be kept.
}

func (e *StorageExecutor) newStatementExecutionContext(ctx context.Context, instant time.Time, outcome *statementOutcome) *statementExecutionContext {
	statement := &statementExecutionContext{Context: ctx, instant: instant, binding: e.queryEmbedder, apocIO: e.apocIO.Capability()}
	statement.mutationSources, _ = ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources)
	statement.outcome = outcome
	if statement.outcome == nil {
		statement.outcome = &statement.owned
	}
	if outer, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext); ok {
		statement.outer = outer
		if outer.binding == e.queryEmbedder {
			statement.embedders = outer.embedders
			return statement
		}
	}
	// Without a publication, forDatabase cannot return a provider to pin.
	// Nested executions inherit this snapshot even if a provider appears later.
	if state := e.currentQueryEmbedder(); state != nil {
		statement.embedders = &statementEmbedders{binding: e.queryEmbedder, published: state}
	}
	return statement
}

func (c *statementExecutionContext) Value(key any) any {
	switch key.(type) {
	case pipelineMutationSourcesKey:
		// Read-only expression factories ask this for every row. Resolve the
		// inherited slot once at statement creation rather than walking the
		// unrelated parent context chain for every negative lookup.
		if c.mutationSources == nil {
			return nil
		}
		return c.mutationSources
	case temporalStatementTimeKey:
		return &c.instant
	case queryEmbeddingStatementKey, txphase.AdministrationKey:
		return c
	case apocio.CapabilityKey:
		// The native APOC procedures and the bundled plugin loaders both read
		// the statement's one I/O capability here, so neither path rebuilds a
		// policy per call and a per-row or per-call invocation allocates no
		// extra context.
		return c.apocIO
	}
	return c.Context.Value(key)
}

// Only successful commit/direct-effect owners publish this outcome. In
// particular, a write-shaped query, a returned result or a batch being started
// does not establish that its writes committed.
func publishStatementCommit(ctx context.Context) {
	statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	if !ok {
		return
	}
	statement.outcome.record(true, true, nil)
	// Committed work belongs to every enclosing completion owner as well,
	// whatever this statement later returns to them (the same chain its
	// terminal outcomes are recorded on).
	if nativeTerminalOutcomeScope(ctx) {
		for outer := statement.Context; ; {
			enclosing, ok := outer.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
			if !ok {
				break
			}
			enclosing.outcome.record(false, true, nil)
			outer = enclosing.Context
		}
		nornicerrors.RecordCommittedWork(ctx)
	}
}

// A direct execution has no pending transaction: its completed mutations are
// already applied, and its counters say whether there were any. Dynamic text that
// a stored procedure runs although it declares READ comes here.
//
// This is the one place that asks the text: if such a statement fails, nothing
// says how far it came. If it can write, it counts as one that changed something,
// although it may have changed nothing: too much is waited for, never too little.
func (e *StorageExecutor) publishDirectStatementCommit(ctx context.Context, query string, result *ExecuteResult, err error) {
	if err != nil {
		if contract, contractErr := readStatementExecutionContract(context.WithoutCancel(ctx), query); contractErr == nil && contract.writes {
			publishStatementChange(ctx, e.changeKind())
		}
		return
	}
	if result != nil && result.Stats.changes() {
		publishStatementChange(ctx, e.changeKind())
		publishStatementCommit(ctx)
	}
}
