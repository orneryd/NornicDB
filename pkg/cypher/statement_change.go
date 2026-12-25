package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
)

// StatementRecord is the outcome of one client statement, for the transport that
// runs it. What the statement changed is observed and never predicted from its
// text, from the mode a procedure declares or from the registry:
//
//   - commitStorageTransaction, for every transaction with changes: implicit
//     ones, batches and those of nested statements;
//   - the end of the client statement, from its counters and, in an explicit
//     transaction, from what the transaction holds more than before;
//   - the owners of catalogs, users, rights, procedures, policies and
//     transactions, when they accept a change.
//
// A SET counts also when the value stays the same: it is a write for the store
// too. A statement that fails has changed only what was committed before, with one
// exception where nobody knows it: publishDirectStatementCommit.
type StatementRecord struct{ outcome statementOutcome }

type statementRecordKey struct{}

// WithStatementRecord returns a context for one client statement and its record.
// The statements it runs in turn (procedures, dynamic text, batches) report to
// the same record. For example, a transport reads Change after Execute, also
// when Execute returned an error.
func WithStatementRecord(ctx context.Context) (context.Context, *StatementRecord) {
	record := &StatementRecord{}
	return context.WithValue(ctx, statementRecordKey{}, record), record
}

// Change is the strongest change of the statement so far: audit.NoChange,
// audit.DataChange (data or schema) or audit.AdministrationChange.
func (r *StatementRecord) Change() audit.Change { return r.outcome.changed() }

func (o *statementOutcome) changed() audit.Change {
	return max(audit.NoChange, audit.Change(o.change.Load()))
}

func (o *statementOutcome) recordChange(change audit.Change) {
	for {
		previous := o.change.Load()
		if previous >= uint32(change) || o.change.CompareAndSwap(previous, uint32(change)) {
			return
		}
	}
}

// publishStatementChange reports an accepted change to the statement of ctx and
// to every statement that encloses it, up to the client's.
func publishStatementChange(ctx context.Context, change audit.Change) {
	if record, ok := ctx.Value(statementRecordKey{}).(*StatementRecord); ok {
		record.outcome.recordChange(change)
	}
	for {
		statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
		if !ok {
			return
		}
		statement.outcome.recordChange(change)
		ctx = statement.Context
	}
}

// ObserveAdministration implements txphase.AdministrationObserver.
func (c *statementExecutionContext) ObserveAdministration() {
	publishStatementChange(c, audit.AdministrationChange)
}

var _ txphase.AdministrationObserver = (*statementExecutionContext)(nil)

// changeKind is the kind of a change to e's database: the system database holds
// users, roles, rights and the catalog.
func (e *StorageExecutor) changeKind() audit.Change {
	if e.databaseName() == "system" {
		return audit.AdministrationChange
	}
	return audit.DataChange
}

func transactionHoldsChanges(tx *storage.BadgerTransaction) bool {
	return tx.OperationCount() > 0 || tx.HasKnowledgePolicyChanges()
}

// changes reports whether any counter says that the statement changed something.
func (s *QueryStats) changes() bool {
	if s == nil {
		return false
	}
	counters := *s
	counters.relationshipMergeNoOp = false
	return counters != QueryStats{}
}

// explicitOperations counts what an explicit transaction holds.
func (e *StorageExecutor) explicitOperations() int {
	if e.txContext == nil || !e.txContext.active {
		return 0
	}
	tx, ok := e.txContext.tx.(*storage.BadgerTransaction)
	if !ok {
		return 0
	}
	count := tx.OperationCount()
	if tx.HasKnowledgePolicyChanges() {
		count++
	}
	return count
}

// bindStatementRecord keeps a statement that a procedure's handler runs under a
// context of its own with the client statement that called the procedure.
func (e *StorageExecutor) bindStatementRecord(ctx context.Context) context.Context {
	if e.resolvedMode == nil || e.resolvedMode.record == nil || ctx.Value(statementRecordKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, statementRecordKey{}, e.resolvedMode.record)
}
