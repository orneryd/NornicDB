// Author: Codex, NOR-180 terminal WAL outcome changes, 2026-10-26.
// Package cypher - Transaction support for Cypher queries.
//
// Implements BEGIN/COMMIT/ROLLBACK for Neo4j-compatible transaction control.
package cypher

import (
	"context"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/fabric"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/orneryd/nornicdb/pkg/txphase"
)

type transactionStatementOriginKey struct{}

// WithClientStatement marks text supplied as a client statement, not protocol transaction control.
func WithClientStatement(ctx context.Context) context.Context {
	return context.WithValue(ctx, transactionStatementOriginKey{}, true)
}

// WithTransactionControl permits a transaction owner to issue its lifecycle command.
func WithTransactionControl(ctx context.Context) context.Context {
	return context.WithValue(ctx, transactionStatementOriginKey{}, false)
}

// TransactionContext holds the active transaction for a Cypher session.
type TransactionContext struct {
	controller     *StorageExecutor
	outsideStorage storage.Engine
	// Captured at BEGIN, independent of user-editable tx.setMetaData values.
	coordinatorOwned bool
	active           bool
	// storageRolledBack records early cleanup after a failure that ended the
	// transaction (EndsTransaction). The protocol transaction stays failed
	// until its owner receives COMMIT or ROLLBACK, while staged storage and its
	// budget are released immediately.
	// (The flags sit together so the context keeps its allocation size.)
	storageRolledBack bool
	tx                interface{}    // *storage.BadgerTransaction (MemoryEngine now wraps BadgerEngine)
	engine            storage.Engine // Engine owning this transaction's commit.
	storageWrapper    *transactionStorageWrapper
	wal               *storage.WAL
	walSeqStart       uint64
	database          string
	txID              string
	fabricRemoteExe   *fabric.RemoteFragmentExecutor
	// running is the transaction's SHOW TRANSACTIONS entry (#718).
	running *runningTransaction

	// fabricLocalTxExec holds, per local constituent (shard name), the
	// executor of this transaction's sub-transaction on it. Every statement
	// of the transaction runs there, so it sees earlier statements' writes
	// and COMMIT / ROLLBACK ends all of them.
	fabricLocalTxExec map[string]*StorageExecutor
	// failed is the error of the first statement that failed in the
	// transaction. A failed transaction stays open so ROLLBACK discards what
	// it wrote; any other statement is refused and COMMIT rolls it back, as in
	// Neo4j (#683).
	failed error

	// statementKind keeps administration commands apart from data statements.
	statementKind string

	// end ends the transaction from outside its owner: TERMINATE
	// TRANSACTIONS, the server's transaction timeout (transactionEnd).
	end transactionEnd
}

// failTransaction records err as the active explicit transaction's failure
// and returns err. The first failure wins: it is the cause COMMIT reports. It
// is the one rule for a statement that fails inside a transaction, whether it
// ran through Execute or an inline transaction script (#683). A composite
// transaction's participants end their part with it: each local one fails
// with the same cause, and each remote sub-transaction is rolled back. ctx is
// the failed statement's context, whose deadline bounds the remote rollbacks.
func (e *StorageExecutor) failTransaction(ctx context.Context, err error) error {
	if tx := e.txContext; tx != nil {
		tx.fail(ctx, err)
	}
	return err
}

// fail is failTransaction's rule for the transaction tx. It also ends a
// transaction that is already failed when err ends it (EndsTransaction): an
// idle transaction that TERMINATE TRANSACTIONS or the server's transaction
// timeout ends after one of its statements failed still gives back its
// storage at once (transactionEnd).
func (tx *TransactionContext) fail(ctx context.Context, err error) {
	if err == nil || !tx.active {
		return
	}
	first := tx.failed == nil
	ends := EndsTransaction(err)
	// Read certification may have already discarded native storage before
	// returning the failed statement. Acknowledge only its authenticated,
	// confirmed abort; a generic closed/manual/committed transaction is not
	// evidence that this controller's rollback work succeeded.
	if !tx.storageRolledBack {
		if storageTx, ok := tx.tx.(*storage.BadgerTransaction); ok && storageTx.MutationReadAborted() {
			tx.storageRolledBack = true
			if tx.running != nil {
				tx.running.releaseMemory()
			}
		}
	}
	if !first && !ends {
		return
	}
	if first {
		// Retain the admitted display, while keeping the producer's error as
		// the cause. Later statements and COMMIT read this display after the
		// producer has regained control of its error value.
		tx.failed = localization.ProjectError(err, err.Error(), nil, nil)
	}
	if ends && !tx.storageRolledBack {
		if storageTx, ok := tx.tx.(*storage.BadgerTransaction); ok {
			if rollbackErr := storageTx.Rollback(); rollbackErr == nil {
				tx.storageRolledBack = true
				if tx.running != nil {
					tx.running.releaseMemory()
				}
			}
		}
	}
	// The transaction can no longer commit: the MERGE key locks it holds,
	// itself or through a participant's sub-transaction, must not keep
	// other transactions' MERGEs of those keys waiting until the client
	// rolls it back. Local keys are released first: they never wait on a
	// remote.
	if releaser, ok := tx.tx.(interface{ ReleaseMergeKeys() }); ok {
		releaser.ReleaseMergeKeys()
	}
	for _, participant := range tx.fabricLocalTxExec {
		participant.failTransaction(ctx, err)
	}
	if first && tx.fabricRemoteExe != nil {
		// A remote participant records its own rollback error (a
		// deadline included); the transaction keeps reporting err.
		rollbackCtx, cancel := remoteFailureRollbackContext(ctx)
		_ = tx.fabricRemoteExe.RollbackParticipants(rollbackCtx)
		cancel()
	}
}

// EndsTransaction reports whether err ended its transaction, as Neo4j
// terminates it: a memory limit, a transaction timeout (the server's, NOR-284,
// or the client's) or TERMINATE TRANSACTIONS. Such a transaction releases its
// native storage at once (staged writes and their memory, its key locks and
// its write admission), so an idle client holds nothing other transactions
// or schema changes wait for; it stays failed until its owner ends it.
func EndsTransaction(err error) bool {
	switch code, _ := nornicerrors.Neo4jStatus(err); code {
	case transactionMemoryLimitCode, memoryPoolOutOfMemoryCode,
		nornicerrors.TransactionTimedOut, nornicerrors.TransactionTimedOutClientConfiguration,
		transactionTerminatedCode:
		return true
	}
	return false
}

// remoteFailureRollbackContext bounds a failed transaction's remote
// rollbacks: by the statement's deadline (its transaction or statement
// timeout), and never longer than the remote client's request timeout. It
// isn't cancelled with the statement, which already failed.
func remoteFailureRollbackContext(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(storage.RemoteRequestTimeout)
	if statementDeadline, ok := ctx.Deadline(); ok && statementDeadline.Before(deadline) {
		deadline = statementDeadline
	}
	return context.WithDeadline(context.WithoutCancel(ctx), deadline)
}

// abortTransaction fails the active transaction with err and ends it: what an
// inline transaction script (BEGIN … COMMIT in one request) does when its
// statement fails, since no later ROLLBACK can reach it. It returns err.
func (e *StorageExecutor) abortTransaction(ctx context.Context, err error) error {
	e.failTransaction(ctx, err)
	_, cleanup := e.handleRollback(ctx, err)
	return nornicerrors.CombineTerminalOutcomes(err, cleanup)
}

// failedStatementError refuses a statement sent to tx after one of its
// statements failed. A terminated transaction (TERMINATE TRANSACTIONS, the
// server's transaction timeout) is not refused here: the transaction's
// statement gate, right after this admission and before any routing,
// refuses a statement admission lets through with the termination's status,
// as Neo4j's next statement of a transaction marked for termination fails,
// and the handle stays failed until its client ends it (withRunningStatement,
// NOR-284). A statement of the other transaction type is refused first, by
// admission's type check, with ForbiddenDueToTransactionType.
func (tx *TransactionContext) failedStatementError() error {
	if tx.failed == nil || tx.running != nil && tx.running.terminated.Load() {
		return nil
	}
	return queryOnFailedTransactionError(tx.failed)
}

// queryOnFailedTransactionError is the error of a statement sent to a
// transaction a previous statement failed in.
func queryOnFailedTransactionError(cause error) error {
	return newSemanticError("Neo.TransientError.Transaction.QueryExecutionFailedOnTransaction", "QueryExecutionFailedOnTransaction",
		"The transaction was marked as failed because a query failed: "+cause.Error())
}

// bareTransactionCommand returns the command word, as typed, when cypher is exactly a
// bare transaction command (BEGIN, COMMIT or ROLLBACK, optionally followed by
// TRANSACTION), else "".
func bareTransactionCommand(cypher string) string {
	// Allocation-free: it runs for every client statement.
	text := strings.TrimSpace(cypher)
	word, rest := text, ""
	if i := strings.IndexFunc(text, cyphertext.IsWhitespace); i >= 0 {
		word, rest = text[:i], strings.TrimSpace(text[i:])
	}
	if rest != "" && !strings.EqualFold(rest, "TRANSACTION") {
		return ""
	}
	if strings.EqualFold(word, "BEGIN") || strings.EqualFold(word, "COMMIT") || strings.EqualFold(word, "ROLLBACK") {
		// As typed: Neo4j's SyntaxError quotes the input ('begin').
		return word
	}
	return ""
}

// parseTransactionStatement checks if query is BEGIN/COMMIT/ROLLBACK.
func (e *StorageExecutor) parseTransactionStatement(ctx context.Context, cypher string) (*ExecuteResult, error) {
	upper := upperASCII(strings.TrimSpace(cypher))

	switch {
	case upper == "BEGIN" || upper == "BEGIN TRANSACTION":
		return e.handleBegin(ctx)
	case upper == "COMMIT" || upper == "COMMIT TRANSACTION":
		return e.handleCommit(ctx)
	case upper == "ROLLBACK" || upper == "ROLLBACK TRANSACTION":
		return e.handleRollback(ctx, nil)
	default:
		return nil, nil // Not a transaction statement
	}
}

// handleBegin starts a new explicit transaction. Its failure is a BEGIN
// failure, classified here where it is produced.
func (e *StorageExecutor) handleBegin(ctx context.Context) (_ *ExecuteResult, retErr error) {
	defer func() { retErr = nornicerrors.TransactionControlFailure(nornicerrors.TerminalBegin, retErr) }()
	if e.txContext != nil && e.txContext.active {
		return nil, localizedError(localization.CypherTransactionsAlreadyActive(), nil)
	}

	// Establish the acknowledged-write visibility boundary before opening the
	// underlying snapshot. Writes are committed synchronously by their
	// statements, so a snapshot opened here observes every acknowledged write.

	// Unwrap engine wrappers (WAL/Namespaced) recursively.
	engine := e.storage
	namespaceHint := ""
	visited := map[storage.Engine]bool{}
	for engine != nil && !visited[engine] {
		visited[engine] = true
		if namespacedEngine, ok := engine.(*storage.NamespacedEngine); ok {
			if namespaceHint == "" {
				namespaceHint = namespacedEngine.Namespace()
			}
		}
		if wrapper, ok := engine.(storage.EngineUnwrapper); ok {
			engine = wrapper.GetInnerEngine()
			continue
		}
		break
	}

	// Composite engines use FabricTransaction coordinator semantics.
	// This supports explicit BEGIN/COMMIT/ROLLBACK at API level for composite routes.
	if _, ok := engine.(*storage.CompositeEngine); ok {
		var fabricTx *fabric.FabricTransaction
		openSnapshot := func() error {
			fabricTx = fabric.NewFabricTransaction(fmt.Sprintf("fabtx-%d", time.Now().UnixNano()))
			return nil
		}
		if err := openSnapshot(); err != nil {
			return nil, localizedError(localization.CypherTransactionsStartFailed(err), err)
		}
		e.txContext = &TransactionContext{
			controller: e, outsideStorage: e.storage,
			tx:     fabricTx,
			engine: engine,
			active: true,
		}
		e.storage = &transactionOwnedStorage{Engine: e.storage, owner: e.txContext}
		return &ExecuteResult{
			Columns: []string{"status"},
			Rows:    [][]interface{}{{"Transaction started"}},
		}, nil
	}

	// Start transaction for any engine that supports BeginTransaction.
	txEngine, ok := engine.(interface {
		BeginTransaction(context.Context, storage.BeginRequest) (*storage.BadgerTransaction, error)
	})
	if !ok {
		return nil, localizedError(localization.CypherTransactionsEngineUnsupported(), nil)
	}
	start := transactionStart{namespace: namespaceHint}
	var drain func() error
	// With write-behind buffering, drain acknowledged autocommit writes so
	// the explicit snapshot observes every acknowledged statement.
	if drainer, ok := engine.(interface{ FlushWriteBehind(context.Context) error }); ok {
		drain = func() error { return drainer.FlushWriteBehind(ctx) }
	}
	// An explicit transaction checks each write against the constraints
	// when its statement runs, as Neo4j does: the statement that breaks a
	// constraint fails with ConstraintValidationFailed (and fails the
	// transaction), not the COMMIT (#700). COMMIT checks again under the
	// constraint keys' locks, against what other writers committed since.
	if err := e.beginNativeTransaction(ctx, txEngine, start, drain); err != nil {
		return nil, err
	}
	return &ExecuteResult{Columns: []string{"status"}, Rows: [][]interface{}{{"Transaction started"}}}, nil
}

// beginNativeTransaction installs the native controller after the common
// transaction admission succeeds. The caller context owns begin admission and
// snapshot capture, not the retained transaction handle. Neither route duplicates
// namespace, metadata or WAL ownership.
func (e *StorageExecutor) beginNativeTransaction(ctx context.Context, engine TransactionCapableEngine, start transactionStart, drain func() error) error {
	tx, bookkeeping, err := e.openTransaction(ctx, engine, start, drain)
	if err != nil {
		return err
	}
	txCtx := &TransactionContext{
		controller: e, outsideStorage: e.storage,
		tx:     tx,
		engine: e.storage,
		active: true,
		txID:   tx.ID,
	}
	if bookkeeping.wal != nil {
		txCtx.wal = bookkeeping.wal
		txCtx.walSeqStart = bookkeeping.start
		txCtx.database = bookkeeping.database
	}
	e.txContext = txCtx
	e.storage = e.transactionStorageFor(tx)

	return nil
}

// handleCommit commits the active transaction.
func (e *StorageExecutor) handleCommit(ctx context.Context) (*ExecuteResult, error) {
	if e.txContext == nil || !e.txContext.active {
		return nil, localizedError(localization.CypherTransactionsNoActive(), nil)
	}
	// A transaction TERMINATE TRANSACTIONS or the server's transaction
	// timeout ended doesn't commit (#718, NOR-284).
	if e.txContext.running != nil && e.txContext.running.terminated.Load() {
		failure := e.txContext.running.terminationError()
		_, cleanup := e.handleRollback(ctx, failure)
		return nil, nornicerrors.CombineTerminalOutcomes(failure, cleanup)
	}
	// A transaction a statement failed in can't commit: it is rolled back.
	if cause := e.txContext.failed; cause != nil {
		failure := newSemanticError("Neo.ClientError.Transaction.TransactionMarkedAsFailed", "TransactionMarkedAsFailed",
			"The transaction was rolled back because a statement in it failed: "+cause.Error())
		_, cleanup := e.handleRollback(ctx, failure)
		// Keep the original failed-statement status and any rollback failure.
		return nil, nornicerrors.CombineTerminalOutcomes(failure, cleanup)
	}

	// Commit based on transaction type
	// All engines now use BadgerTransaction (MemoryEngine wraps BadgerEngine)
	var (
		err                  error
		opCount              int
		acknowledgedBuffered bool
	)
	// The terminal commit admits its lifetime here, exactly as the implicit
	// path does: one accepted lifetime owns the native commit and the queued
	// completion actions that follow it. Cancellation before admission still
	// refuses the commit, because admission is taken before anything commits.
	bookkeeping := transactionWAL{e.txContext.wal, e.txContext.walSeqStart, e.txContext.txID, e.txContext.database}
	commitCtx, admissionErr := txphase.CommitContext(ctx)
	if admissionErr != nil {
		// No commit owner accepted this transaction. Retire native storage
		// before discarding its handle, independently of the failed request.
		cleanupCtx, cancel := remoteFailureRollbackContext(ctx)
		cleanupErr, _ := e.rollbackTransactionStorage(cleanupCtx)
		cancel()
		return e.rejectExplicitCommit(ctx, bookkeeping, nornicerrors.CombineTerminalOutcomes(admissionErr, cleanupErr))
	}
	switch tx := e.txContext.tx.(type) {
	case *storage.BadgerTransaction:
		opCount = tx.OperationCount()
		wrapper := e.txContext.storageWrapper
		if wrapper != nil {
			wrapper.beginVectorIndexPublications(e.search())
		}
		err = e.commitStorageTransaction(commitCtx, tx)
		if err != nil && wrapper != nil {
			wrapper.abortVectorIndexPublications()
		}
		acknowledgedBuffered = tx.AcknowledgedBuffered()
	case *fabric.FabricTransaction:
		err = tx.Commit(fabric.TerminalContexts{Commit: commitCtx, Cleanup: commitCtx}, nil, nil)
		if err == nil {
			publishStatementCommit(commitCtx)
		}
	default:
		return nil, localizedError(localization.CypherTransactionsUnknownType(), nil)
	}
	if err != nil {
		return e.rejectExplicitCommit(ctx, bookkeeping, err)
	}
	var actions func(context.Context) error
	if wrapper := e.txContext.storageWrapper; wrapper != nil {
		actions = func(admittedCtx context.Context) error {
			txExec := e.cloneWithStorage(wrapper)
			completionErr := wrapper.completeCommitActions(admittedCtx)
			txExec.refreshSearchAfterCommit(ctx, wrapper)
			return completionErr
		}
	}
	receipt, completionErr, bookkeepingErr := bookkeeping.finishCommitted(commitCtx, opCount, actions)

	// The remote participants already committed with the transaction; closing
	// their executor only releases its connections.
	if e.txContext.fabricRemoteExe != nil {
		_ = e.txContext.fabricRemoteExe.Close()
		e.txContext.fabricRemoteExe = nil
	}
	e.releaseTransactionContext()

	if bookkeepingErr != nil {
		return nil, localizedError(localization.CypherTransactionsCommitFailed(bookkeepingErr), bookkeepingErr)
	}

	result := &ExecuteResult{
		Columns: []string{"status"},
		Rows:    [][]interface{}{{"Transaction committed"}},
	}
	attachNativeCommitMetadata(result, receipt, acknowledgedBuffered)
	return result, completionErr
}

// rejectExplicitCommit completes the shared failed-commit bookkeeping after
// storage has either rejected the commit or been rolled back before admission.
func (e *StorageExecutor) rejectExplicitCommit(ctx context.Context, bookkeeping transactionWAL, err error) (*ExecuteResult, error) {
	// Remote participants roll back with their executor: their failures
	// are part of this failed commit's outcome.
	if e.txContext.fabricRemoteExe != nil {
		err = nornicerrors.CombineTerminalOutcomes(err, e.txContext.fabricRemoteExe.Close())
		e.txContext.fabricRemoteExe = nil
	}
	err = bookkeeping.rejectCommit(ctx, err, err.Error())
	_, localTx := e.txContext.tx.(*storage.BadgerTransaction)
	e.releaseTransactionContext()
	// Wire contract: substring "commit failed" is matched by downstream Bolt classifiers.
	// See docs/plans/consumer-pinned-error-contract-plan.md §2.1.
	failure := nornicerrors.TransactionControlFailure(nornicerrors.TerminalCommit, localizedError(localization.CypherTransactionsCommitFailed(err), err))
	if commitFailureWroteNothing(localTx, err) {
		failure = nornicerrors.MarkCommitRolledBack(failure)
	}
	return nil, failure

}

// rollbackTransactionStorage owns the supported native rollback dispatch. It
// does not emit WAL records or release the executor's transaction bookkeeping.
func (e *StorageExecutor) rollbackTransactionStorage(ctx context.Context) (error, bool) {
	switch tx := e.txContext.tx.(type) {
	case *storage.BadgerTransaction:
		if e.txContext.storageRolledBack {
			return nil, true
		}
		return tx.Rollback(), true
	case *fabric.FabricTransaction:
		if tx.State() != "open" {
			return nil, true
		}
		return tx.Rollback(ctx, nil), true
	default:
		return localizedError(localization.CypherTransactionsUnknownType(), nil), false
	}
}

// retireTransactionStorage rolls back the active transaction's storage
// snapshot and its remote participants and records the outcome in its WAL
// bookkeeping, keeping the transaction's handle: ROLLBACK then releases the
// handle; administration routing replaces the snapshot in the same handle
// (routeAdministrationStatement).
func (e *StorageExecutor) retireTransactionStorage(ctx context.Context, primary error) (error, bool) {
	err, supported := e.rollbackTransactionStorage(ctx)
	if !supported {
		return err, false
	}
	// Remote participants roll back with their executor; their failures are
	// this rollback's own failures, next to the native one.
	if e.txContext.fabricRemoteExe != nil {
		err = nornicerrors.CombineTerminalOutcomes(err, e.txContext.fabricRemoteExe.Close())
		e.txContext.fabricRemoteExe = nil
	}
	bookkeeping := transactionWAL{e.txContext.wal, e.txContext.walSeqStart, e.txContext.txID, e.txContext.database}
	// A statement's failure that ended the transaction keeps its own status;
	// an explicit ROLLBACK's own failure takes the rollback status.
	operation, cause := nornicerrors.TerminalRollback, err
	if primary != nil {
		operation, cause = nornicerrors.TerminalAbort, nornicerrors.CombineTerminalOutcomes(primary, err)
	}
	if _, terminalErr := bookkeeping.finish(ctx, false, 0, "rollback", cause, operation); terminalErr != nil {
		err = terminalErr
	}
	return err, true
}

// commitFailureWroteNothing reports whether a failed COMMIT left nothing of
// the transaction stored, so its outcome is known (the Bolt session keeps its
// connection). A local transaction (BadgerTransaction.Commit) fails before
// it writes anything on:
//   - a constraint violation, checked before the write;
//   - a transaction over the store's size limit (storage.IsTransactionTooBig),
//     raised while its writes are staged in the one Badger transaction, which
//     is then discarded.
//
// The Fabric coordinator ends readers before its sole writer and explicitly
// marks failures that committed no writes. Unknown write outcomes remain unmarked.
func commitFailureWroteNothing(localTx bool, err error) bool {
	if errors.Is(err, fabric.ErrCommitKeptNothing) {
		return true
	}
	if !localTx {
		return false
	}
	// Author: NOR-288 lane (Codex), 2026-10-26. A physical staging error
	// cannot establish rollback of an already accepted durable command.
	var accepted *storage.AcceptedCommitError
	if errors.As(err, &accepted) {
		return false
	}
	var violation *storage.ConstraintViolationError
	return errors.As(err, &violation) || storage.IsTransactionTooBig(err)
}

// handleRollback rolls back the active transaction.
func (e *StorageExecutor) handleRollback(ctx context.Context, primary error) (*ExecuteResult, error) {
	if e.txContext == nil || !e.txContext.active {
		return nil, localizedError(localization.CypherTransactionsNoActive(), nil)
	}
	err, supported := e.retireTransactionStorage(ctx, primary)
	if !supported {
		return nil, err
	}

	e.releaseTransactionContext()

	if err != nil {
		return nil, nornicerrors.TransactionControlFailure(nornicerrors.TerminalRollback, localizedError(localization.CypherTransactionsRollbackFailed(err), err))
	}

	return &ExecuteResult{
		Columns: []string{"status"},
		Rows:    [][]interface{}{{"Transaction rolled back"}},
	}, nil
}

// executeInTransaction executes a query within the active transaction.
// Uses the same transactionStorageWrapper pattern as implicit transactions,
// routing writes through the transaction for atomicity and rollback support.
func (e *StorageExecutor) executeInTransaction(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, error) {

	if ftx, ok := e.txContext.tx.(*fabric.FabricTransaction); ok {
		// Shared USE syntax selects Fabric routing; its statement contract supplies
		// write intent. prepareExecDispatch enlists only the resolved participant,
		// preserving the one-writer rule across statements without guessing from text.
		params := getParamsFromContext(ctx)
		if e.shouldUseFabricPlanner(ctx, cypher) {
			return e.executeViaFabricWithTx(ctx, cypher, params, ftx, false)
		}
		// Non-fabric-shaped queries still run on the scoped engine in explicit tx session.
		return e.executeWithoutTransaction(ctx, cypher, upperQuery)
	}

	parsedCypher, inlineEmbeddingEnabled := stripWithEmbeddingSuffix(ctx, cypher)
	if inlineEmbeddingEnabled {
		cypher = parsedCypher
		upperQuery = upperASCII(cypher)
	}

	// All engines now use BadgerTransaction (MemoryEngine wraps BadgerEngine)
	tx, ok := e.txContext.tx.(*storage.BadgerTransaction)
	if !ok {
		return nil, localizedError(localization.CypherTransactionsUnknownType(), nil)
	}

	// Recursive execution paths, such as UNWIND ... MATCH ... MERGE fallback
	// routing, can re-enter Execute while the transaction wrapper is already in
	// context. Reuse it so database namespace metadata is not lost by wrapping
	// the same Badger transaction a second time. Only reuse the wrapper that
	// belongs to the active explicit transaction; stale wrappers from reused
	// contexts must fall back to a fresh wrapper for the current tx.
	if txWrapper, ok := ctx.Value(ctxKeyTxStorage).(*transactionStorageWrapper); ok &&
		txWrapper != nil &&
		txWrapper.tx == tx {
		txExec := e.cloneWithStorage(txWrapper)
		if state := e.resolvedStatementModeOf(ctx); state != nil {
			var release func()
			txExec, release = txExec.bindResolvedStatementMode(state)
			defer release()
		}
		result, err := txExec.executeQueryAgainstStorage(ctx, cypher, upperQuery)
		if err != nil {
			return result, err
		}
		if inlineEmbeddingEnabled {
			if err := txExec.completeInlineEmbedding(ctx, txWrapper); err != nil {
				return nil, err
			}
		}
		return result, nil
	}

	// Reuse one storage adapter for the explicit transaction lifetime. Besides
	// preserving namespace and mutation state, no statement allocates its own.
	txWrapper := e.transactionStorageFor(tx)

	// Pass the wrapper through context (same pattern as implicit transactions)
	// This is thread-safe and allows getStorage() to automatically use the transaction
	txCtx := context.WithValue(ctx, ctxKeyTxStorage, txWrapper)
	txExec := e.cloneWithStorage(txWrapper)
	if state := e.resolvedStatementModeOf(ctx); state != nil {
		var release func()
		txExec, release = txExec.bindResolvedStatementMode(state)
		defer release()
	}

	// Execute the query - getStorage() will automatically use the transaction wrapper
	result, err := txExec.executeQueryAgainstStorage(txCtx, cypher, upperQuery)
	if err != nil {
		return result, err
	}
	if inlineEmbeddingEnabled {
		if err := txExec.completeInlineEmbedding(txCtx, txWrapper); err != nil {
			return nil, err
		}
	}
	return result, nil
}

// transactionStorageFor is the transaction's sole storage-adapter owner.
// Runtime Fabric promotion and ordinary explicit execution reuse this adapter;
// neither creates another transaction or terminal lifecycle.
func (e *StorageExecutor) transactionStorageFor(tx *storage.BadgerTransaction) *transactionStorageWrapper {
	if wrapper := e.txContext.storageWrapper; wrapper != nil && wrapper.tx == tx {
		return wrapper
	}
	engines := e.resolveImplicitTxEngines()
	separator := ":"
	if engines.namespace == "" {
		separator = ""
	}
	wrapper := &transactionStorageWrapper{
		tx: tx, underlying: e.storage, namespace: engines.namespace, separator: separator,
		mutatedNodeIDs: make(map[string]struct{}),
	}
	wrapper.initNamespacePrefix()
	wrapper.owner = e.txContext
	e.txContext.storageWrapper = wrapper
	return wrapper
}

// executeQueryAgainstStorage executes query with current storage context.
func (e *StorageExecutor) executeQueryAgainstStorage(ctx context.Context, cypher string, upperQuery string) (*ExecuteResult, error) {
	e.decayMismatchLogged = false
	// Single router: the transaction only changes which storage view e.storage is.
	return e.executeWithoutTransaction(ctx, cypher, upperQuery)
}

// releaseTransactionContext detaches a finished controller and its running
// transaction entry. Commit, rollback and empty-reader completion use the same
// ownership release; an issued callback never obtains this controller.
func (e *StorageExecutor) releaseTransactionContext() {
	e.txContext.active = false
	runningTransactions.end(e.txContext.running)
	if e.txContext.outsideStorage != nil {
		e.storage = e.txContext.outsideStorage
	}
	e.txContext = nil
}

// endEmptyNativeTransaction ends the same no-mutation lifetime on ordinary
// implicit and coordinated native readers. Its WAL operation remains empty
// completion, and a native cleanup error is retained beside any record error.
func (e *StorageExecutor) endEmptyNativeTransaction(ctx context.Context, tx *storage.BadgerTransaction, bookkeeping transactionWAL) error {
	nativeErr := tx.Rollback()
	if e.txContext != nil && e.txContext.tx == tx {
		e.releaseTransactionContext()
	}
	return bookkeeping.abortOperation(ctx, nativeErr, "no mutations", nornicerrors.TerminalEmptyCompletion)
}
