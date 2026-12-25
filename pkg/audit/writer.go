package audit

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"time"
)

const (
	// flushInterval is the longest time a line that nobody waits for stays
	// unflushed. It is the default interval at which the write-ahead log is
	// flushed, so such a line is as durable as the change it describes.
	flushInterval = 100 * time.Millisecond

	// gatherTime is how long lines that nobody waits for gather before they are
	// written. A wake-up and a system call for each statement made 16 sessions
	// read about a fifth slower than without the log. gatherBytes ends it earlier.
	gatherTime  = 5 * time.Millisecond
	gatherBytes = 64 << 10

	// maxPendingBytes bounds the lines in memory: those handed over and those
	// being written. A line that does not fit waits, with its caller, until a
	// batch has left memory; no line is dropped for lack of room. A line that is
	// larger than the limit is taken when no other is in memory.
	maxPendingBytes = 8 << 20

	// reportInterval is the shortest time between two reports of a failing log.
	reportInterval = 10 * time.Second
)

// batch is a run of whole lines that are written and flushed together.
type batch struct {
	lines []byte
	since time.Time // of the first line
	// done is made for the first caller that waits, and closed with err set.
	done chan struct{}
	err  error
}

// urgent reports whether the batch is written without waiting for more lines.
func (b *batch) urgent() bool { return b.done != nil || len(b.lines) >= gatherBytes }

// sink is where the owner puts the lines. A lost line is one that was not
// written, or that was written and could not be flushed, so that nobody knows
// whether it is on the disk.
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

func (l *Logger) raisesAlert(eventType EventType) bool {
	return l.alertCallback != nil && containsEventType(l.config.AlertOnEvents, eventType)
}

// handOver adds a line to the next batch and returns that batch. Ids and lines
// get their order here, under l.mu, so the order in the file is the order of
// the ids, and the lines of one session keep the order of its statements.
func (l *Logger) handOver(line []byte, waits bool) *batch {
	if l.next == nil {
		l.next = &batch{since: time.Now()}
	}
	b := l.next
	b.lines = append(append(b.lines, line...), '\n')
	l.pending += len(line) + 1
	if waits && b.done == nil {
		b.done = make(chan struct{})
	}
	return b
}

// drain is the one owner of the sink. It writes batch after batch, at once when
// a caller waits, else after gatherTime. It flushes as soon as a caller waits,
// else after flushInterval, and ends when nothing is left. The next line starts
// it again (l.draining), so an idle or forgotten logger holds no goroutine.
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

// take returns the next batch once it is due, or no batch when a flush is due.
// It reports false when nothing is left to write or to flush; drain has ended
// with that.
func (l *Logger) take(flushBy time.Time) (b *batch, more bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for {
		due := flushBy
		if l.next != nil {
			if gathered := l.next.since.Add(l.gather); !l.out.unflushed() || gathered.Before(due) {
				due = gathered
			}
		} else if !l.out.unflushed() {
			l.draining = false
			l.progress.Broadcast()
			return nil, false
		}
		wait := time.Until(due)
		if wait <= 0 || l.closed || l.next != nil && l.next.urgent() {
			b, l.next = l.next, nil
			return b, true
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
// once per reportInterval, and when it has worked again for as long. Nobody else
// would tell the operator: the statements whose lines are lost have had their
// answers.
func (l *Logger) account(lost int, err error) {
	l.mu.Lock()
	l.lost += lost
	if lost > 0 {
		l.lostErr = err
	}
	total, count := l.lost, l.lostCounter
	l.mu.Unlock()
	if lost > 0 && count != nil {
		count(lost)
	}
	switch now := time.Now(); {
	case err != nil:
		l.failing, l.failedAt = true, now
		if !now.Before(l.reportAfter) {
			l.reportAfter = now.Add(reportInterval)
			l.slog().Error("audit log cannot be written or flushed; audit events are lost or not confirmed", "path", l.config.LogPath, "events_lost", total, "error", err)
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
