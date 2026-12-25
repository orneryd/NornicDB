package audit

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
)

const (
	// flushInterval is the longest time a line that nobody waits for stays
	// unflushed. It is the default interval at which the write-ahead log is
	// flushed, so such a line is as durable as the change it describes.
	flushInterval = 100 * time.Millisecond

	// maxPendingBytes bounds the lines in memory: those handed over and those
	// being written. At the limit a caller waits until a batch has left memory;
	// no line is dropped for lack of room.
	maxPendingBytes = 8 << 20

	// reportInterval is the shortest time between two reports of a failing log.
	reportInterval = 10 * time.Second
)

// batch is a run of whole lines that are written and flushed together.
type batch struct {
	lines []byte
	// done is made for the first caller that waits, and closed with err set.
	done chan struct{}
	err  error
}

// sink is where the owner puts the lines. A lost line is one that was not
// written, or that was written and then could not be flushed.
type sink interface {
	write(lines []byte) (lost int, err error)
	flush() (lost int, err error)
	unflushed() bool
	close() (lost int, err error)
}

// writerSink is a caller's own writer. It has no flush.
type writerSink struct{ io.Writer }

func (s writerSink) write(lines []byte) (int, error) {
	n, err := s.Write(lines)
	if err != nil {
		return countLines(lines) - countLines(lines[:n]), fmt.Errorf("writing audit event: %w", err)
	}
	return 0, nil
}

func (writerSink) flush() (int, error) { return 0, nil }
func (writerSink) unflushed() bool     { return false }
func (writerSink) close() (int, error) { return 0, nil }

func countLines(lines []byte) int { return bytes.Count(lines, []byte{'\n'}) }

// answerWaits is the one place that decides which events are on the disk
// before Log returns, and so before the client has its answer. Statements and
// admitted requests are only handed over; the owner flushes them together at
// most flushInterval later. Everything else waits for the flush it shares with
// all other callers: sign-ins, refusals, changes of rights, erasure, consent.
//
// With SyncChanges the store has a change on the disk before its answer, so
// whatever may record a change waits as well: a changing statement, and an
// admitted request that is not a plain read, because for some routes the
// admission is the only record.
func (l *Logger) answerWaits(event *Event) bool {
	switch {
	case l.raisesAlert(event.Type):
		return true
	case event.Type == EventHTTPAccess:
		reads := event.Action == http.MethodGet || event.Action == http.MethodHead || event.Action == http.MethodOptions
		return l.config.SyncChanges && !reads
	case event.Action == actionStatementRead:
		return false
	case event.Action == actionStatementWrite:
		return l.config.SyncChanges
	}
	return true
}

func (l *Logger) raisesAlert(eventType EventType) bool {
	return l.alertCallback != nil && containsEventType(l.config.AlertOnEvents, eventType)
}

// handOver adds a line to the next batch and returns that batch. Ids and lines
// get their order here, under l.mu, so the order in the file is the order of
// the ids, and the lines of one session keep the order of its statements.
func (l *Logger) handOver(line []byte, waits bool) *batch {
	if l.next == nil {
		l.next = &batch{}
	}
	b := l.next
	b.lines = append(append(b.lines, line...), '\n')
	l.pending += len(line) + 1
	if waits && b.done == nil {
		b.done = make(chan struct{})
	}
	return b
}

// drain is the one owner of the sink. It writes batch after batch, flushes as
// soon as a caller waits, else after flushInterval, and ends when nothing is
// left. The next line starts it again (l.draining), so an idle or forgotten
// logger holds no goroutine.
func (l *Logger) drain() {
	var flushBy time.Time
	for {
		b, more := l.take(flushBy)
		if !more {
			return
		}
		var lost int
		var err error
		if b != nil {
			if !l.out.unflushed() {
				flushBy = time.Now().Add(flushInterval)
			}
			lost, err = l.out.write(b.lines)
		}
		if l.out.unflushed() && (b == nil || b.done != nil || !time.Now().Before(flushBy)) {
			unflushed, flushErr := l.out.flush()
			lost += unflushed
			if err == nil {
				err = flushErr
			}
		}
		l.account(lost, err)
		if b != nil {
			l.finish(b, err)
		}
	}
}

// take returns the next batch, or no batch when a flush is due. It reports
// false when nothing is left to write or to flush; drain has ended with that.
func (l *Logger) take(flushBy time.Time) (b *batch, more bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for l.next == nil && l.out.unflushed() && !l.closed {
		wait := time.Until(flushBy)
		if wait <= 0 {
			break
		}
		l.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-l.wake:
		case <-timer.C:
		}
		timer.Stop()
		l.mu.Lock()
	}
	if l.next == nil && !l.out.unflushed() {
		l.draining = false
		l.progress.Broadcast()
		return nil, false
	}
	b, l.next = l.next, nil
	return b, true
}

func (l *Logger) finish(b *batch, err error) {
	l.mu.Lock()
	l.pending -= len(b.lines)
	l.progress.Broadcast()
	l.mu.Unlock()
	if b.done != nil {
		b.err = err
		close(b.done)
	}
}

// account reports a log that loses lines: at once when it begins, then at most
// once per reportInterval, and when it has worked again for as long. The statements whose lines
// are lost have had their answers, so nobody else would tell the operator.
func (l *Logger) account(lost int, err error) {
	l.mu.Lock()
	l.lost += lost
	if lost > 0 {
		l.lostErr = err
		if l.lostCounter != nil {
			l.lostCounter(lost)
		}
	}
	total := l.lost
	l.mu.Unlock()
	switch now := time.Now(); {
	case err != nil:
		l.failing, l.failedAt = true, now
		if !now.Before(l.reportAfter) {
			l.reportAfter = now.Add(reportInterval)
			l.slog().Error("audit log cannot be written; audit events are lost", "path", l.config.LogPath, "events_lost", total, "error", err)
		}
	case l.failing && !l.out.unflushed() && now.Sub(l.failedAt) >= reportInterval:
		// Not at the first success, or a disk that is full now and then would
		// fill the server's log with both messages.
		l.failing, l.reportAfter = false, time.Time{}
		l.slog().Warn("audit log is written again", "path", l.config.LogPath, "events_lost", total)
	}
}

func (l *Logger) slog() *slog.Logger {
	if l.config.Logger != nil {
		return l.config.Logger
	}
	return slog.Default()
}
