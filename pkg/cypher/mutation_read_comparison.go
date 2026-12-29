package cypher

import (
	"context"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// withMutationReadComparisonPhase lends the canonical transaction adapter to
// one already-authorized read fact. The native capability owns the current
// cut and the captured OWN phase; this boundary owns namespace projection,
// graph rights and isolation from the original statement's read receipts.
// It never executes a writing statement or authorizes replay of an opaque
// expression. The callback and every returned entity must remain in scope.
func (e *StorageExecutor) withMutationReadComparisonPhase(ctx context.Context, comparison *storage.MutationReadComparison, phase *storage.MutationReadPhase, visit func(context.Context, *StorageExecutor) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := getExpressionFailure(ctx); err != nil {
		return err
	}
	original, ok := nativeTransactionView(e.getStorage(ctx))
	if !ok || original.tx == nil || comparison == nil || visit == nil {
		return storage.ErrInvalidData
	}
	return comparison.WithPhase(ctx, phase, func(reader *storage.BadgerTransaction) error {
		view := &transactionStorageWrapper{
			tx: reader, underlying: original.underlying, schema: original.schema,
			namespace: original.namespace, separator: original.separator,
		}
		view.initNamespacePrefix()
		// The historical clone owner already excludes current result/entity/
		// search caches without reloading procedures from storage. Read policy
		// and graph identity remain the caller's, not a fresh authorization.
		read := e.cloneWithStorage(view, historicalReadStorage)
		read.txContext = nil
		if read.fineGrainedGraph != nil {
			read.fineGrainedSource = view
		}
		view.resolvedMode.Store(original.resolvedMode.Load())
		view.readScope.Store(original.readScope.Load())

		// The storage boundary is authoritative for membership. Clear the
		// original context's fallbacks as well, so nested reads cannot acquire
		// its controller or activate/discharge any original read-use receipt.
		inner := context.WithValue(ctx, ctxKeyTxStorage, view)
		inner = context.WithValue(inner, compositeStatementKey{}, (*compositeStatement)(nil))
		inner = context.WithValue(inner, mutationReadsKey{}, (*mutationReads)(nil))
		inner = context.WithValue(inner, pipelineMutationSourcesKey{}, (*pipelineRecordedSources)(nil))
		inner = context.WithValue(inner, mutationReadUseFrameKey{}, mutationReadUseFrame{})
		inner = storage.WithMutationReadScope(inner, nil)
		inner = context.WithValue(inner, expressionFailureKey{}, &expressionFailure{})
		// getStorage reapplies the existing fine-grained request around view;
		// no predicate is given the raw physical reader or original engine.
		if request := auth.FineGrainedRequestFromContext(inner); read.fineGrainedGraph == nil && request != nil {
			read.fineGrainedGraph, read.fineGrainedSource = request, view
		}
		if err := visit(inner, read); err != nil {
			return err
		}
		if err := inner.Err(); err != nil {
			return err
		}
		return getExpressionFailure(inner)
	})
}
