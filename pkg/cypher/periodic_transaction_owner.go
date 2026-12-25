package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A Fabric coordinator cannot undo independently committed batches. Reject
// the actual resolved handler before any action, also on marked remote peers.
// Native explicit transactions retain v1.4.3's accepted, folded semantics.
func (e *StorageExecutor) checkPeriodicTransactionScope(ctx context.Context, procedure string) error {
	member := e.membership(ctx)
	if member.statement != nil && member.statement.nativeRoot != nil && member.storage == member.statement.nativeRoot.storage {
		return nil
	}
	_, distributed := fabric.FabricTransactionFromContext(ctx)
	distributed = distributed || member.statement != nil
	if member.transaction != nil {
		coordinatorOwned := member.transaction.coordinatorOwned
		if _, ok := member.transaction.tx.(*fabric.FabricTransaction); ok {
			coordinatorOwned = true
		}
		if coordinatorOwned {
			return localizedStatusError("Neo.ClientError.Transaction.TransactionTypeNotSupported", "PeriodicRequiresAutocommit", localization.CypherTransactionsQueryInTransactionUnsupported("CALL "+procedure))
		}
	}

	coordinatorOwned := storage.CoordinatorOwnsTransaction(ctx)
	if e.txContext != nil {
		_, composite := e.txContext.tx.(*fabric.FabricTransaction)
		coordinatorOwned = coordinatorOwned || e.txContext.coordinatorOwned || composite
	}
	if distributed || coordinatorOwned {
		return localizedStatusError("Neo.ClientError.Transaction.TransactionTypeNotSupported", "PeriodicRequiresAutocommit", localization.CypherTransactionsQueryInTransactionUnsupported("CALL "+procedure))
	}
	return nil
}

// writesApart reports whether what a procedure writes is no part of the
// statement's transaction. In an explicit one its batches are.
func (e *StorageExecutor) writesApart(spec ProcedureSpec) bool {
	return spec.OwnsTransactions && (e.txContext == nil || !e.txContext.active)
}

// Preserve shipped explicit-transaction folding. An autocommit statement's
// rollback wrapper, including a dynamic CALL's wrapper, must not absorb the
// independently owned batches. Auth, cancellation and statement values stay
// on the same context; only the caller's pending storage is hidden.
func (e *StorageExecutor) executePeriodicBatch(ctx context.Context, procedure string, run func(context.Context, *StorageExecutor) (*ExecuteResult, error)) (*ExecuteResult, error) {
	callerContext := ctx
	if err := e.checkPeriodicTransactionScope(ctx, procedure); err != nil {
		return nil, err
	}
	if e.txContext != nil && e.txContext.active {
		return run(ctx, e)
	}
	store := auth.GraphSource(e.storage)
	for {
		wrapper, ok := store.(*transactionStorageWrapper)
		if !ok {
			break
		}
		store = wrapper.underlying
	}
	batch := e.cloneWithStorage(store, selectedDatabaseStorage)
	batch.txContext = nil
	// Each statement of the batch gets a view of the batch's transaction.
	batch.fineGrainedGraph, batch.fineGrainedSource = nil, nil
	ctx = periodicBatchContext{Context: ctx}
	ctx = context.WithValue(ctx, expressionFailureKey{}, &expressionFailure{})
	ctx = context.WithValue(ctx, expressionOperandFailureKey{}, &expressionFailure{})
	member := e.membership(callerContext)
	if member.statement != nil && member.statement.nativeRoot != nil && member.storage == member.statement.nativeRoot.storage {
		owner := member.statement
		ctx = fabric.WithFabricTransaction(ctx, nil)
		action := run
		run = func(batchCtx context.Context, executor *StorageExecutor) (*ExecuteResult, error) {
			wrapper := membershipOfStorage(executor.storage).storage
			name, _ := owner.locate(owner.nativeRoot.source.databaseName())
			wrapper.tx.SetWriteAdmission(func() error {
				return owner.executor.admitNativeWrite(owner.begin, name, owner.nativeRoot.source.databaseName())
			})
			return action(batchCtx, executor)
		}
	}
	result, err := batch.executeWithImplicitTransactionCallback(ctx, "CALL "+procedure, "CALL "+procedure, run)
	if err != nil {
		// iterate reports rolled-back actions in its batch summary. The
		// separate periodic.commit contract still propagates expression errors.
		if procedure == "apoc.periodic.commit" {
			if failure := getExpressionFailure(ctx); failure != nil {
				recordExpressionFailure(callerContext, failure)
			}
		}
		return result, err
	}
	// The implicit wrapper is still the same rollback owner. Its staged outer
	// writes stay pending while the next clause reads the committed batch too.
	if wrapper, ok := nativeTransactionView(e.storage); ok {
		if err := wrapper.tx.ResumeAfterIndependentCommit(ctx); err != nil {
			recordExpressionFailure(callerContext, err)
			return nil, err
		}
		if wrapper.txNodeLookupCacheMu != nil {
			wrapper.txNodeLookupCacheMu.Lock()
			clear(wrapper.txNodeLookupCache)
			wrapper.txNodeLookupCacheMu.Unlock()
		}
	}
	return result, nil
}

type periodicBatchContext struct{ context.Context }

func (ctx periodicBatchContext) Value(key interface{}) interface{} {
	// A batch commits only itself. It neither completes the enclosing HTTP
	// phase nor marks the enclosing running statement as already committed.
	if key == ctxKeyTxStorage || key == (ctxKeyRunningTransaction{}) || key == (compositeStatementKey{}) {
		return nil
	}
	return ctx.Context.Value(key)
}
