package cypher

import (
	"context"
	"errors"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Preserve database admission/accounting wrappers when committing the raw
// transaction opened by unwrapping the storage engine. Both explicit and
// implicit transactions must use this boundary.
func (e *StorageExecutor) commitStorageTransaction(ctx context.Context, tx *storage.BadgerTransaction) (err error) {
	// Both callers retire their handle on return. Rejection can occur
	// before a wrapper or native commit has taken ownership. Detached
	// accepted work is never active in the client view.
	changes := transactionHoldsChanges(tx)
	defer func() {
		// An accepted commit can still report an error, and is not undone.
		if _, accepted := errors.AsType[*storage.AcceptedCommitError](err); changes && (err == nil || accepted) {
			publishStatementChange(ctx, e.changeKind())
		}
		if err == nil {
			publishStatementCommit(ctx)
		} else if tx.IsActive() {
			err = nornicerrors.CombineTerminalOutcomes(err, tx.Rollback())
		}
	}()
	// This is the last abortable gate before storage may publish a write.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := memoryFailureFromContext(ctx); err != nil {
		return err
	}
	engine := e.storage
	if e.txContext != nil && e.txContext.tx == tx && e.txContext.engine != nil {
		// Administration can choose system after BEGIN. Commit through that
		// transaction's managed owner, not the request's original user graph.
		engine = e.txContext.engine
	}
	visited := make(map[storage.Engine]bool)
	for engine != nil && !visited[engine] {
		visited[engine] = true
		if committer, ok := engine.(interface {
			CommitTransaction(context.Context, *storage.BadgerTransaction) error
		}); ok {
			return committer.CommitTransaction(ctx, tx)
		}
		wrapper, ok := engine.(storage.EngineUnwrapper)
		if !ok {
			break
		}
		engine = wrapper.GetInnerEngine()
	}
	return tx.CommitContext(ctx)
}
