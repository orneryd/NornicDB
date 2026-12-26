package cypher

import (
	"context"
	"sync"
	"sync/atomic"
)

const (
	// resultFirstBytes is how much of a result a statement makes before it
	// starts streaming, whatever the number of rows.
	resultFirstBytes = 4 << 20
	// resultBatchBytes closes a batch before it has the rows asked for.
	resultBatchBytes = 1 << 20
)

// ResultStream lets a caller consume the rows of a read as the
// statement produces them, instead of after the whole result is built
// (#939). The caller puts it in the context it passes to Execute
// (WithResultStream) and calls Finish when Execute returns. Execute and Next
// run on different goroutines: the caller either runs Execute on its own
// goroutine, or starts consuming on another one when the stream starts
// (NewResultStream's onStart).
//
// A statement the stream applies to buffers its first rows. If it ends
// within the threshold, nothing changes: Execute returns every row in its
// result, and Started never closes. Once the statement has produced more
// rows than the threshold, or resultFirstBytes, Started closes: Columns names
// the result's columns, Next hands out rows, and the statement only produces
// the rows Next asks for, plus at most one batch ahead (Next). A batch is at
// most resultBatchBytes and a row. Execute then returns once the statement has
// finished, with the statement's counters and error and without the streamed rows. An
// error the statement meets after its first threshold rows (making the
// next row included) starts the stream too and is the error Execute
// returns, so a caller reports it where the client reaches it, as Neo4j
// does.
//
// The statement stops when the context passed to Execute is cancelled;
// a caller that stops reading cancels it and waits for Done. In an explicit
// transaction the error of a statement that streamed does not fail the
// transaction, unless it ends it (a timeout, a termination, a memory limit): a
// caller that reports the error to the client rolls the transaction back.
//
// Execute uses the stream only for a client's read, auto-commit or in an
// explicit transaction, whose RETURN needs no other row to give one out: no
// ORDER BY, DISTINCT or aggregation, and no LIMIT within the threshold. Every
// other statement returns its whole result.
//
// LimitMemory makes the statement ask a memory limit while its rows grow: those
// in the stream, and those it collects first (heldMemory).
type ResultStream struct {
	threshold int
	onStart   ResultStreamStarter

	// Set by Execute before the statement runs; read by the statement.
	statement   string
	owner       *StorageExecutor
	rewrite     *queryRewrite
	taken       bool // by the Execute it was passed to
	armed       bool // for that statement's own pipeline
	frame       *pipelineClause
	window      rowWindow // the frame's, when windowed
	windowed    bool
	borrows     bool                // the caller only reads the rows (transportread.Claim)
	shared      bool                // the rows are not detached from the statement's
	transaction *runningTransaction // the explicit transaction, idle while the statement waits for the client
	streams     bool
	columns     []string

	// What the statement holds. open are the rows not handed over yet, of
	// openBytes; handed those the consumer has. All of it is the statement's
	// until Done.
	held      heldMemory
	open      heldRows
	handed    heldRows
	openBytes int64
	settled   bool
	keeps     atomic.Bool // the consumer keeps every row it takes (Keep)

	// Rows the statement produced before it started streaming. The
	// statement appends while it hasn't started; Next pops them after.
	buffered [][]interface{}
	// Rows produced after the last full batch, read by Next after Done.
	tail [][]interface{}
	// The batch size: the rows of the latest request, at most threshold.
	want atomic.Int64

	startedSignal streamSignal
	started       bool
	demand        chan struct{}
	batches       chan [][]interface{}
	done          streamSignal
	demanded      bool // the consumer's: it asked for rows past the buffered
	running       bool // the statement's: it was told so
	exhausted     bool
}

// ResultStreamStarter is told when a statement starts streaming.
type ResultStreamStarter interface {
	// ResultStreamStarted is called on the statement's goroutine when it
	// starts streaming, after Started is closed.
	ResultStreamStarted()
}

// NewResultStream returns a stream whose statement starts streaming after
// threshold rows (at least 1). onStart, when set, is told when it does: a
// caller running the statement on its own goroutine uses it to start
// consuming the rows on another.
func NewResultStream(threshold int, onStart ResultStreamStarter) *ResultStream {
	if threshold < 1 {
		threshold = 1
	}
	return &ResultStream{onStart: onStart, threshold: threshold}
}

// streamSignal is a channel that is made when somebody waits for it: most
// statements end before that.
type streamSignal struct {
	mu      sync.Mutex
	channel chan struct{}
	fired   bool
}

func (s *streamSignal) wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.channel == nil {
		s.channel = make(chan struct{})
		if s.fired {
			close(s.channel)
		}
	}
	return s.channel
}

func (s *streamSignal) fire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fired = true; s.channel != nil {
		close(s.channel)
	}
}

// LimitMemory makes the statement ask limit before it keeps more: total is the
// estimated bytes it then holds for its rows. The total can also fall. An error
// for a larger one stops the statement, is the cause of the error Execute
// returns, and ends the transaction. It is set before Execute.
func (s *ResultStream) LimitMemory(limit func(total int64) error) { s.held.limit = limit }

// Settle asks the limit for rows, a complete result that Execute did not settle
// itself: another executor's, or the rest of a stream that Keep collected. It is
// called once the statement has ended.
func (s *ResultStream) Settle(rows [][]interface{}) error {
	s.settled = true
	return s.held.settle(rows)
}

// Settled reports whether the limit has been asked for exactly the rows that
// Execute returned.
func (s *ResultStream) Settled() bool { return s.settled }

// Keep tells the statement that the consumer keeps all rows it takes from now
// on, so none of them is given back.
func (s *ResultStream) Keep() { s.keeps.Store(true) }

type resultStreamKey struct{}

// WithResultStream returns ctx carrying stream for the next Execute.
func WithResultStream(ctx context.Context, stream *ResultStream) context.Context {
	return context.WithValue(ctx, resultStreamKey{}, stream)
}

// passedResultStream is the stream the caller passed to this Execute, nil when
// there is none or when an Execute has taken it already: statements that one runs
// on its statement's behalf (a USE target, a procedure's query) are not the
// client's statement.
func passedResultStream(ctx context.Context) *ResultStream {
	stream, _ := ctx.Value(resultStreamKey{}).(*ResultStream)
	if stream == nil || stream.taken {
		return nil
	}
	return stream
}

// armedResultStream is the stream of the client's statement that ctx runs for,
// once Execute lets it stream (armClientStream).
func armedResultStream(ctx context.Context) *ResultStream {
	stream, _ := ctx.Value(resultStreamKey{}).(*ResultStream)
	if stream == nil || !stream.armed {
		return nil
	}
	return stream
}

// bind binds the armed stream to the clause list the pipeline
// runs for the statement itself, when cypher is the armed statement's text
// and nothing has bound it yet. Subqueries and UNION branches run other
// texts, so they never bind it.
func (stream *ResultStream) bind(ctx context.Context, e *StorageExecutor, cypher string, clauses []pipelineClause) {
	if stream == nil || stream.frame != nil || stream.statement != cypher || len(clauses) == 0 {
		return
	}
	stream.frame = &clauses[len(clauses)-1]
	if stream.frame.kind == pipelineClauseReturn {
		stream.window, stream.windowed, stream.streams = e.streamableReturn(ctx, stream.frame.text, stream.threshold)
	}
}

// windowOf is the window that bind evaluated for clause, nil for any other
// clause: a volatile SKIP or LIMIT is evaluated once.
func (stream *ResultStream) windowOf(clause *pipelineClause) *rowWindow {
	if stream == nil || stream.frame != clause || !stream.windowed {
		return nil
	}
	return &stream.window
}

// forClause returns the armed stream when clause is the last clause
// of the clause list it is bound to: the statement's own RETURN, not one of
// a subquery the statement runs.
func (stream *ResultStream) forClause(clause *pipelineClause) *ResultStream {
	if stream == nil || !stream.streams || stream.frame != clause {
		return nil
	}
	return stream
}

// streamableReturn reports whether a RETURN's rows can go to a result stream
// as they are projected (streams): no DISTINCT, ORDER BY or aggregation. A LIMIT
// within threshold keeps the reads that are made for a short page; the stream
// would not start for it. In any case it evaluates the window for this run;
// usable is false when that has no value.
func (e *StorageExecutor) streamableReturn(ctx context.Context, clause string, threshold int) (window rowWindow, usable, streams bool) {
	plan := returnProjectionPlanFor(ctx, clause)
	if plan.valid {
		window, usable = e.clauseWindow(ctx, plan.modifiers, nil)
	}
	if !usable || plan.hasAggregate || plan.distinct {
		return window, usable, false
	}
	for _, projection := range plan.starProjections {
		if projection.isAggr {
			return window, usable, false
		}
	}
	if topLevelKeywordIndex(ctx, plan.modifiers, "ORDER BY") >= 0 {
		return window, usable, false
	}
	return window, usable, window.limit == -1 || window.limit > threshold
}

// streamsScan reports whether the MATCH at clauses[index] belongs to the
// statement the stream is bound to, so its scan may feed rows as they are
// read: the statement only reads, and only reads what it streams.
func (stream *ResultStream) streamsScan(clauses []pipelineClause) bool {
	return stream != nil && stream.frame != nil && len(clauses) > 0 && stream.frame == &clauses[len(clauses)-1]
}

// begin records the RETURN's columns before its first row.
func (s *ResultStream) begin(columns []string) {
	s.columns = columns
}

// emit hands one RETURN row to the stream. It returns false when the
// statement must stop: ctx was cancelled while the stream waited for the
// consumer.
func (s *ResultStream) emit(ctx context.Context, owner *StorageExecutor, row []interface{}) bool {
	if ctx.Err() != nil {
		return false
	}
	// Every stream producer crosses the same visibility/lifetime boundary as
	// a materialized result, before rows enter any consumer-owned buffer.
	var isolated bool
	row, isolated = owner.publishQueryRow(row)
	s.shared = !isolated
	if s.shared && (s.started || !s.borrows) {
		row = detachStreamedRow(ctx, row)
	}
	if ctx.Err() != nil || !s.keep(ctx, row) {
		return false
	}
	if !s.started {
		s.buffered = append(s.buffered, row)
		return len(s.buffered) <= s.threshold && s.openBytes <= resultFirstBytes || s.start(ctx)
	}
	if !s.running {
		s.transaction.awaitClient(true)
		defer s.transaction.awaitClient(false)
		select {
		case <-s.demand:
			s.running = true
		case <-ctx.Done():
			return false
		}
	}
	s.tail = append(s.tail, row)
	if int64(len(s.tail)) < s.want.Load() && s.openBytes < resultBatchBytes {
		return true
	}
	batch := s.tail
	s.recordBatch(ctx, batch)
	s.transaction.awaitClient(true)
	defer s.transaction.awaitClient(false)
	select {
	case s.batches <- batch:
	case <-ctx.Done():
		return false
	}
	// The next batch is made while the consumer sends this one: at most
	// one batch is produced ahead of the rows asked for. The consumer took
	// this one, so it is done with the one before.
	s.tail = nil
	s.handOver()
	return true
}

// keep counts row, as the consumer gets it, among the rows not handed over.
func (s *ResultStream) keep(ctx context.Context, row []interface{}) bool {
	if s.open.memory == nil {
		s.open = heldRows{memory: &s.held, rows: s.held.values.Rows()}
	}
	s.open.count++
	s.openBytes += s.open.rows.Keep(row, 0)
	if err := s.held.ask(); err != nil {
		recordExpressionFailure(ctx, err)
		return false
	}
	return true
}

// handOver gives back the rows the consumer is done with: it has taken those
// that are open now.
func (s *ResultStream) handOver() {
	if !s.keeps.Load() {
		s.handed.release()
	}
	s.handed, s.open, s.openBytes = s.open, heldRows{}, 0
}

// detachStreamedRow gives a row its own graph. Without the detached statement
// views, entities can still belong to the active producer's bindings.
func detachStreamedRow(ctx context.Context, row []interface{}) []interface{} {
	var mapCopied func(source, copied map[string]interface{})
	if failure, ok := ctx.Value(expressionFailureKey{}).(*expressionFailure); ok && failure != nil {
		failure.mu.Lock()
		ordered := len(failure.mapKeyOrders) != 0
		failure.mu.Unlock()
		if ordered {
			mapCopied = failure.copyMapKeyOrder
		}
	}
	return ownPublishedRow(row, mapCopied)
}

// start starts streaming, unless the memory limit refuses the consumer's own
// copies of the rows so far.
func (s *ResultStream) start(ctx context.Context) bool {
	if s.shared && s.borrows {
		s.open.release()
		for index, row := range s.buffered {
			s.buffered[index] = detachStreamedRow(ctx, row)
			if !s.keep(ctx, s.buffered[index]) {
				return false
			}
		}
	}
	if s.borrows {
		dropMapKeyOrders(ctx)
	}
	if s.armed {
		// The client sees the names of its own text.
		restored, _ := (resultRestoration{source: s.rewrite}).restore(ctx, &ExecuteResult{Columns: s.columns}, nil, nil)
		s.columns = restored.Columns
	}
	s.recordBatch(ctx, s.buffered)
	// The hand-over channels are only used once the statement streams;
	// Next reads them after Started is closed.
	s.demand = make(chan struct{})
	s.batches = make(chan [][]interface{})
	s.handOver()
	s.started = true
	s.startedSignal.fire()
	if s.onStart != nil {
		s.onStart.ResultStreamStarted()
	}
	return true
}

func (s *ResultStream) recordBatch(ctx context.Context, rows [][]interface{}) {
	if s.owner != nil && len(rows) > 0 {
		s.owner.recordMaterializedResultAccess(ctx, &ExecuteResult{Rows: rows})
	}
}

// end closes the RETURN. It returns the rows still buffered when the
// statement never started streaming (they are the result's rows), and
// whether it streamed. The rows of a last partial batch stay in the stream
// for Next.
func (s *ResultStream) end(ctx context.Context) ([][]interface{}, bool) {
	if s.started {
		s.recordBatch(ctx, s.tail)
		_ = s.held.ask() // gives back what the last rows do not need
		return nil, true
	}
	rows := s.buffered
	s.buffered = nil
	return rows, false
}

// fail is told the statement failed making its next row. When it had made
// threshold rows, the failure is past the first threshold rows: the stream
// starts, so those rows reach the client and the error reaches the request
// that asks past them, as an error after the stream started does (#939).
func (s *ResultStream) fail(ctx context.Context) {
	if !s.started && len(s.buffered) >= s.threshold {
		s.start(ctx)
	}
}

// discard drops what a RETURN buffered before it started streaming: the
// statement is running another way.
func (s *ResultStream) discard() {
	if !s.started {
		s.open.release()
		s.buffered, s.openBytes = nil, 0
	}
}

// streamed reports whether the statement started streaming.
func (s *ResultStream) streamed() bool {
	return s != nil && s.started
}

// Started is closed once the statement streams: Columns and Next apply.
func (s *ResultStream) Started() <-chan struct{} { return s.startedSignal.wait() }

// Done is closed by Finish.
func (s *ResultStream) Done() <-chan struct{} { return s.done.wait() }

// Finish tells the stream that Execute returned. The caller that runs
// Execute calls it exactly once, after Execute returns.
func (s *ResultStream) Finish() { s.done.fire() }

// Columns returns the result's columns once Started is closed.
func (s *ResultStream) Columns() []string { return s.columns }

// Next returns the next n rows (n <= 0: all that remain), once Started is
// closed, and whether the result is exhausted: the statement finished and every
// row was returned. Once it reports exhaustion, the caller reads Execute's
// return values. All rows it returns are in memory together; a caller that
// passes rows on uses NextBatch. Neither is safe for concurrent use.
func (s *ResultStream) Next(n int) (rows [][]interface{}, exhausted bool) {
	for !exhausted && (n <= 0 || len(rows) < n) {
		var batch [][]interface{}
		batch, exhausted = s.NextBatch(max(n-len(rows), 0))
		rows = append(rows, batch...)
	}
	return rows, exhausted
}

// NextBatch returns the rows at hand, at most n (n <= 0: any number), or else
// waits for one batch, so the caller passes rows on while the statement makes
// the next ones. It reports exhaustion as Next does.
//
// A NextBatch that needs the statement to produce rows sets the batch size to
// its n, at most the threshold. The statement then makes one batch ahead of the
// rows asked for, so producing a batch overlaps sending the previous one; rows a
// batch holds beyond n are kept for the next call.
func (s *ResultStream) NextBatch(n int) ([][]interface{}, bool) {
	if len(s.buffered) == 0 && !s.exhausted {
		size := s.threshold
		if n > 0 && n < size {
			size = n
		}
		s.want.Store(int64(size))
		if !s.demanded {
			select {
			case s.demand <- struct{}{}:
				s.demanded = true
			case <-s.done.wait():
			}
		}
		select {
		case s.buffered = <-s.batches:
		case <-s.done.wait():
			s.buffered, s.tail = s.tail, nil
			s.exhausted = true
		}
	}
	// The caller has the rows it gets; none of them is kept here.
	rows := s.buffered
	if n > 0 && len(rows) > n {
		rows = append([][]interface{}(nil), rows[:n]...)
		clear(s.buffered[:n])
		s.buffered = s.buffered[n:]
	} else {
		s.buffered = nil
	}
	return rows, s.exhausted && len(s.buffered) == 0
}
