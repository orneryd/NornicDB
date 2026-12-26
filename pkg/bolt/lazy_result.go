// Author: Codex, NOR-180 terminal error retention across lazy result consumers, 2026-10-27.
package bolt

import (
	"context"
	"errors"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/memory"
)

// lazyResultThreshold is how many rows a read produces before RUN answers with
// the result still running (#939). A result of at most this many rows is
// produced whole at RUN, unless they are large (cypher.ResultStream); a larger
// one is produced as PULL asks for it.
const lazyResultThreshold = 1000

// lazyResult is a read still producing rows (#939). Its statement runs on the session's goroutine as any statement does; once it
// has more than lazyResultThreshold rows, a helper goroutine answers RUN and
// the client's PULL and DISCARD (serveLazyResult) while the statement
// produces the rows they ask for (cypher.ResultStream). Errors the statement
// meets fail the PULL that reaches them, after the rows before them were
// sent, as in Neo4j. DISCARD, RESET, GOODBYE, any other message and a closed
// connection cancel it.
//
// An explicit transaction runs one statement at a time. When the client sends
// its next RUN, the rest of an answer that is still open is taken into memory
// first (takeLazyResult), so it holds nothing that the next statement writes.
type lazyResult struct {
	session  *Session
	stream   *cypher.ResultStream
	cancel   context.CancelFunc
	query    string
	database string
	start    time.Time
	rows     int
	fgac     fineGrainedResultScope
	outcome  *statementOutcome // settled when err is known

	transaction bool // a statement of an explicit transaction
	statementID int64
	memory      *memory.Lease // what the statement holds for the result

	// helperDone is closed when serveLazyResult returns; nil until the
	// statement streams.
	helperDone chan struct{}

	// Execute's return values, read after stream.Done; finished is false
	// when Execute panicked.
	result   *QueryResult
	err      error
	finished bool
	// Author: Codex, NOR-180. PULL/DISCARD claims a returned error before
	// teardown, so an abandoned result is handed to the next response only once.
	errorConsumed bool

	// ended is set once PULL or DISCARD knows that the statement finished, and
	// failure when it finished with an error that the client has not reached.
	ended   bool
	failure *lazyStatementError
	reason  byte
}

// errStatementAborted is the error a lazy result reports when its statement
// panicked; the panic goes on as the statement's.
var errStatementAborted = errors.New("statement aborted")

// runStreamed runs a read with a result stream. When the
// statement finishes within lazyResultThreshold rows (or doesn't stream), it
// returns the whole result as Execute does, and the caller answers RUN.
// When the statement starts streaming, serveLazyResult answers RUN and the
// client's PULLs on a helper goroutine while the statement runs here;
// runStreamed then returns served once both are done, with nothing left to
// answer. Only a statement that streams starts a goroutine.
func (s *Session) runStreamed(ctx context.Context, cancel context.CancelFunc, executor QueryExecutor, query string, params map[string]any, database string, start time.Time, fgac fineGrainedResultScope, lease *memory.Lease) (result *QueryResult, served bool, err error) {
	lazy := &lazyResult{session: s, cancel: cancel, query: query, database: database, start: start, fgac: fgac, transaction: s.inTransaction, memory: lease}
	lazy.stream = cypher.NewResultStream(lazyResultThreshold, lazy)
	if lease != nil {
		lazy.stream.LimitMemory(lease.SetTo)
	}
	defer lazy.endStatement()
	result, err = executor.Execute(cypher.WithResultStream(ctx, lazy.stream), query, params)
	// Bolt owns this deadline, so it marks the timeout for any executor.
	err = nornicerrors.MarkStatementTimeout(err, context.Cause(ctx))
	err = nornicerrors.NormalizeTerminalOutcome(err)
	lazy.result, lazy.err, lazy.finished = result, err, true
	if lazy.helperDone == nil {
		if err == nil && result != nil && lease != nil && !lazy.stream.Settled() {
			err = lazy.stream.Settle(result.Rows)
		}
		return result, false, err
	}
	return nil, true, nil
}

// ResultStreamStarted starts serveLazyResult when the statement starts
// streaming (cypher.ResultStreamStarter). It is called on the statement's
// goroutine, inside Execute, before the helper exists: the session state
// is still that goroutine's.
func (l *lazyResult) ResultStreamStarted() {
	s := l.session
	s.lastQueryIsWrite = false
	s.lastQueryDatabase = l.database
	s.lastResult = &QueryResult{Columns: l.stream.Columns()}
	s.lastResultFGAC = l.fgac
	s.resultIndex = 0
	s.resultConsumed = 0
	s.lastLazy = l
	if l.transaction {
		l.statementID = s.openTransactionResult(&resultStream{
			result: s.lastResult, delivery: s.lastDelivery, database: l.database, fgac: l.fgac, lazy: l,
		}, l.memory)
	} else {
		s.lastResultMemoryLease = l.memory
	}
	l.outcome, s.unsettled = s.unsettled, nil
	l.helperDone = make(chan struct{})
	go func() {
		defer close(l.helperDone)
		s.serveLazyResult(l)
	}()
}

// endStatement runs when the statement's Execute returns or panics: once
// the statement streamed, it ends the stream and waits for the helper to
// answer the PULL that reaches the end. Its transaction is released before
// that: a timeout that waited for the statement rolls back now, and not when
// the client sends its next message.
func (l *lazyResult) endStatement() {
	if l.helperDone == nil {
		return
	}
	if !l.finished {
		l.err = errStatementAborted
	}
	if l.transaction {
		_ = l.session.txLifecycle.finishRun() // a timeout answers for itself (sendLazyFailure)
	}
	l.stream.Finish()
	<-l.helperDone
}

// serveLazyResult answers RUN for a lazy result, then the client's PULL and
// DISCARD until the result ends. Any other message, a read or write error, or
// the end of the transaction ends the result and goes back to the session's
// message loop (pendingMessage, pendingErr, releaseEndedTransaction).
func (s *Session) serveLazyResult(lazy *lazyResult) {
	metadata := map[string]any{
		"fields":  s.lastResult.Columns,
		"t_first": time.Since(lazy.start).Milliseconds(),
	}
	if lazy.transaction {
		metadata["qid"] = lazy.statementID
	}
	err := s.sendSuccessNoFlush(metadata)
	if err == nil {
		err = s.flushRunResponse()
	}
	finished := lazy.stream.Done()
	for err == nil && s.lastLazy == lazy {
		var msg *boltMessage
		var reason waitReason
		if msg, reason, err = s.awaitMessage(finished); err != nil {
			break
		}
		if reason == waitStatementFinished {
			// The rows it left wait for the client, unless its error ended the
			// transaction: then nothing asks for them any more.
			if finished = nil; !lazy.endedTransaction() {
				continue
			}
			reason = waitTransactionEnded
		}
		if reason == waitTransactionEnded {
			s.releaseEndedTransaction()
			return
		}
		if msg.msgType != MsgPull && msg.msgType != MsgDiscard {
			s.pendingMessage = msg
			if lazy.transaction && msg.msgType == MsgRun {
				s.takeLazyResult(lazy)
			}
			break
		}
		err = s.processMessage(msg)
	}
	if err != nil {
		s.pendingErr = err
	}
	s.closeLazyResult()
}

// endedTransaction reports whether the finished statement's error ended its
// transaction. It is called once the stream is done.
func (l *lazyResult) endedTransaction() bool {
	return l.transaction && cypher.EndsTransaction(l.err)
}

// next returns one batch of up to n rows (any number when n <= 0) and whether
// the statement has finished; once it has, err is the statement's error and
// result its summary.
func (l *lazyResult) next(n int) ([][]any, bool) {
	rows, exhausted := l.stream.NextBatch(n)
	l.rows += len(rows)
	return rows, exhausted
}

// takeLazyResult takes the rest of the transaction's open answer into memory.
// The statement asks the memory limit for all of it while it grows. An error the statement meets
// stays with the answer for the PULL that reaches it, unless it ends the
// transaction: the message that made this necessary is then answered with it.
func (s *Session) takeLazyResult(lazy *lazyResult) {
	stream := s.resultStreams[lazy.statementID]
	rows := append([][]any(nil), stream.result.Rows[stream.index:]...)
	lazy.stream.Keep()
	for !lazy.ended {
		stream.index = len(stream.result.Rows)
		s.loadLazyResult(stream, -1)
		rows = append(rows, stream.result.Rows...)
	}
	if lazy.endedTransaction() {
		s.closeLazyResult()
		return
	}
	// Exactly these rows are left, which is no more than the limit has granted.
	_ = lazy.stream.Settle(rows)
	if lazy.reason == MsgReset {
		s.failedUntilReset = true // the messages before RESET are IGNORED
	}
	stream.result.Rows, stream.index = rows, 0
	s.lastLazy = nil
}

// close cancels the statement and waits for it to stop.
func (l *lazyResult) close() {
	l.cancel()
	<-l.stream.Done()
}

// closeLazyResult cancels the session's lazy result, if any, and forgets
// it.
func (s *Session) closeLazyResult() {
	if s.lastLazy == nil {
		return
	}
	lazy := s.lastLazy
	if s.lastDelivery != nil {
		s.lastDelivery.Fail()
		s.lastDelivery = nil
	}
	s.lastResult = nil
	s.lastResultFGAC = fineGrainedResultScope{}
	s.resultIndex = 0
	s.resultConsumed = 0
	lazy.close()
	s.lastLazy = nil
	lazy.memory.Release()
	s.lastResultMemoryLease = nil
	if lazy.transaction {
		delete(s.resultStreams, lazy.statementID)
		delete(s.resultMemoryLeases, lazy.statementID)
	}
	lazy.outcome.settle(lazy.err == nil)
	s.lazyResultEnded(lazy)
	if !lazy.errorConsumed && lazy.mustReport() {
		s.pendingResultFailure = &lazyStatementError{err: lazy.err, query: lazy.query, reason: lazy.reason}
	}
}

// mustReport reports whether the client has to hear of the statement's error
// even when it gives the answer up: a terminal write failed, or the error ended
// the transaction. Any other error in rows nobody asked for is given up too.
func (l *lazyResult) mustReport() bool {
	return nornicerrors.HasStatusDiagnostic(l.err) || cypher.EndsTransaction(l.err)
}

// lazyResultEnded records that the statement of lazy finished and what
// cancelled it, if anything; it is no longer the one that RESET cancels.
func (s *Session) lazyResultEnded(lazy *lazyResult) {
	if !lazy.ended {
		lazy.ended, lazy.reason = true, s.activeRunReason()
		lazy.cancel()
		s.clearActiveRun()
	}
}

// lazyStatementError is the error a lazy result's statement finished with,
// with what cancelled it, if anything (MsgReset, MsgGoodbye or 0).
type lazyStatementError struct {
	err    error
	query  string
	reason byte
}

func (e *lazyStatementError) Error() string { return e.err.Error() }
func (e *lazyStatementError) Unwrap() error { return e.err }

// fillLazyResult refills stream's rows from its lazy result, one batch of at
// most n rows (n <= 0: any number), when PULL or DISCARD has used the rows it
// holds. It returns the statement's error once every row before it is used.
// stream has no lazy result after the last row.
func (s *Session) fillLazyResult(stream *resultStream, n int) *lazyStatementError {
	s.loadLazyResult(stream, n)
	if stream.lazy == nil || stream.lazy.failure == nil || stream.index < len(stream.result.Rows) {
		return nil
	}
	stream.lazy.errorConsumed = true
	return stream.lazy.failure
}

// loadLazyResult is fillLazyResult without the client having asked for more: it
// tells whether anything follows the rows it has had, and leaves an error that
// follows them for the message that reaches it.
func (s *Session) loadLazyResult(stream *resultStream, n int) {
	if stream.lazy == nil || stream.lazy.failure != nil || stream.index < len(stream.result.Rows) {
		return
	}
	lazy := stream.lazy
	rows, exhausted := lazy.next(n)
	stream.result.Rows, stream.index = rows, 0
	if !exhausted {
		return
	}
	lazy.outcome.settle(lazy.err == nil)
	s.lazyResultEnded(lazy)
	if lazy.err != nil {
		s.logRunTiming("ERROR", stream.database, lazy.query, time.Since(lazy.start), lazy.rows, lazy.err)
		lazy.failure = &lazyStatementError{err: lazy.err, query: lazy.query, reason: lazy.reason}
		return
	}
	stream.lazy = nil
	s.logRunTiming("OK", stream.database, lazy.query, time.Since(lazy.start), lazy.rows, nil)
	if lazy.result != nil {
		stream.result.Stats = lazy.result.Stats
		stream.result.Metadata = lazy.result.Metadata
	}
}

// sendLazyFailure answers the PULL or DISCARD that reached a lazy result's
// error: IGNORED when RESET or GOODBYE cancelled the statement, otherwise
// the statement's FAILURE, as RUN reports it.
func (s *Session) sendLazyFailure(failure *lazyStatementError) error {
	if s.inTransaction && s.txLifecycle.isTimedOut() {
		return s.sendTransactionTimeoutAfterJoin(failure.err)
	}
	if errors.Is(failure.err, context.Canceled) && !nornicerrors.HasStatusDiagnostic(failure.err) && (failure.reason == MsgReset || failure.reason == MsgGoodbye) {
		if failure.reason == MsgReset {
			s.failedUntilReset = true
		}
		if err := s.sendIgnored(); err != nil {
			return err
		}
		return s.flushIfPending()
	}
	return s.sendRunQueryFailure(failure.err, failure.query)
}
