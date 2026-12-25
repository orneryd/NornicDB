package audit

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testlatch"
	"github.com/stretchr/testify/require"
)

// probe replaces the log's file. It counts the flushes, records the order of
// writes and flushes, and holds or fails them when a test asks for it.
type probe struct {
	mu       sync.Mutex
	flushes  int
	pending  int              // bytes written since the last flush
	held     *testlatch.Latch // while set, a flush waits for it
	entered  chan struct{}    // one signal per flush that is held
	writeErr func(p []byte) (int, error)
	flushErr error
}

type probedFile struct {
	*os.File
	probe *probe
}

func (f probedFile) Write(p []byte) (int, error) {
	f.probe.mu.Lock()
	fail := f.probe.writeErr
	f.probe.mu.Unlock()
	if fail != nil {
		n, err := fail(p)
		if n > 0 {
			if _, writeErr := f.File.Write(p[:n]); writeErr != nil {
				return 0, writeErr
			}
		}
		if err != nil {
			return n, err
		}
	}
	n, err := f.File.Write(p)
	f.probe.mu.Lock()
	f.probe.pending += n
	f.probe.mu.Unlock()
	return n, err
}

func (f probedFile) Sync() error {
	f.probe.mu.Lock()
	f.probe.flushes++
	f.probe.pending = 0
	held, err := f.probe.held, f.probe.flushErr
	f.probe.mu.Unlock()
	if held != nil {
		f.probe.entered <- struct{}{}
		held.Wait()
	}
	return err
}

func (p *probe) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.flushes
}

func (p *probe) fail(write func([]byte) (int, error), flush error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.writeErr, p.flushErr = write, flush
}

func (p *probe) hold(t *testing.T) *testlatch.Latch {
	latch := testlatch.New()
	t.Cleanup(latch.Release)
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held = latch
	return latch
}

// probedLogger opens a file logger whose file goes through a probe.
func probedLogger(t *testing.T, change func(*Config)) (*Logger, *probe) {
	t.Helper()
	config := Config{Enabled: true, SyncWrites: true, LogPath: filepath.Join(t.TempDir(), "audit.log"),
		Logger: slog.New(slog.DiscardHandler)}
	if change != nil {
		change(&config)
	}
	logger, err := NewLogger(config)
	require.NoError(t, err)
	p := &probe{entered: make(chan struct{}, 1024)}
	logger.out.(*fileSink).open = func(path string) (logFile, error) {
		file, err := openLogFile(path)
		if err != nil {
			return nil, err
		}
		return probedFile{file.(*os.File), p}, nil
	}
	return logger, p
}

func readStatement(t *testing.T, logger *Logger, user string, number int) {
	t.Helper()
	require.NoError(t, logger.LogStatement(user, user, "nornic", fmt.Sprint(number), "bolt", false, true, strconv.Itoa(number)))
}

// lines returns the events of one file, and fails on a line that is not one.
func lines(t *testing.T, path string) []Event {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var events []Event
	for _, line := range strings.SplitAfter(string(data), "\n") {
		if line == "" {
			continue
		}
		require.True(t, strings.HasSuffix(line, "\n"), "an incomplete line: %q", line)
		var event Event
		require.NoError(t, json.Unmarshal([]byte(line), &event), "%q", line)
		events = append(events, event)
	}
	return events
}

func handedOver(l *Logger) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.next == nil {
		return 0
	}
	return countLines(l.next.lines)
}

func TestWaitingCallersShareOneFlush(t *testing.T) {
	logger, p := probedLogger(t, nil)
	latch := p.hold(t)
	results := make(chan error, 65)
	login := func(i int) {
		results <- logger.LogAuth(EventLogin, fmt.Sprint(i), "alice", "10.0.0.1", "", true, "")
	}
	go login(0)
	<-p.entered // the first flush runs; all others come during it
	for i := 1; i <= 64; i++ {
		go login(i)
	}
	require.Eventually(t, func() bool { return handedOver(logger) == 64 }, 10*time.Second, time.Millisecond)
	require.Empty(t, results, "a sign-in returned before its line was flushed")
	latch.Release()
	for range 65 {
		require.NoError(t, <-results)
	}
	require.Equal(t, 2, p.count(), "64 callers that waited together must share one flush")
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 65)
}

func TestStatementsDoNotWaitForTheDisk(t *testing.T) {
	logger, p := probedLogger(t, nil)
	latch := p.hold(t)
	login := make(chan error, 1)
	go func() { login <- logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-p.entered
	// The disk hangs. These calls return all the same, or the test does not end.
	require.NoError(t, logger.LogStatement("u", "alice", "nornic", "MATCH (n) RETURN n", "bolt", false, true, ""))
	require.NoError(t, logger.LogStatement("u", "alice", "nornic", "CREATE (n)", "http", true, true, ""))
	require.NoError(t, logger.Log(Event{Type: EventHTTPAccess, Action: "POST", Success: true}))
	require.Equal(t, 3, handedOver(logger))
	latch.Release()
	require.NoError(t, <-login)
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 4)
}

func TestHandedOverLinesAreFlushedWithoutFurtherEvents(t *testing.T) {
	logger, p := probedLogger(t, nil)
	readStatement(t, logger, "alice", 1)
	require.Eventually(t, func() bool { return p.count() == 1 }, 10*time.Second, time.Millisecond)
	require.Len(t, lines(t, logger.config.LogPath), 1)
	require.Eventually(t, func() bool {
		logger.mu.Lock()
		defer logger.mu.Unlock()
		return !logger.draining
	}, 10*time.Second, time.Millisecond, "an idle logger must not keep its goroutine")
	require.NoError(t, logger.Close())
}

func TestAnswerWaits(t *testing.T) {
	statement := func(action string) Event { return Event{Type: EventDataRead, Action: action} }
	request := func(method string) Event { return Event{Type: EventHTTPAccess, Action: method} }
	for _, tc := range []struct {
		name              string
		event             Event
		waits, withStrict bool
	}{
		{"read statement", statement(actionStatementRead), false, false},
		{"changing statement", statement(actionStatementWrite), false, true},
		{"admitted GET", request("GET"), false, false},
		{"admitted HEAD", request("HEAD"), false, false},
		{"admitted OPTIONS", request("OPTIONS"), false, false},
		{"admitted POST", request("POST"), false, true},
		{"admitted DELETE", request("DELETE"), false, true},
		{"sign-in", Event{Type: EventLogin}, true, true},
		{"refused sign-in", Event{Type: EventLoginFailed}, true, true},
		{"sign-out", Event{Type: EventLogout}, true, true},
		{"refusal", Event{Type: EventAccessDenied}, true, true},
		{"change of rights", Event{Type: EventRoleChange}, true, true},
		{"erasure", Event{Type: EventErasureComplete}, true, true},
		{"consent", Event{Type: EventConsentRevoked}, true, true},
		{"deletion by the retention manager", Event{Type: EventDataDelete, Action: "DELETE"}, true, true},
		{"data access logged by a caller", Event{Type: EventDataRead, Action: "READ"}, true, true},
		{"unknown kind", Event{Type: "SOMETHING_NEW"}, true, true},
	} {
		for _, strict := range []bool{false, true} {
			logger := newLogger(Config{SyncWrites: true, SyncChanges: strict})
			want := tc.waits
			if strict {
				want = tc.withStrict
			}
			require.Equal(t, want, logger.answerWaits(&tc.event), "%s, SyncChanges %v", tc.name, strict)
		}
	}
	// The callback runs after the line is on the disk, so such an event waits.
	logger := newLogger(Config{SyncWrites: true, AlertOnEvents: []EventType{EventDataRead}})
	event := statement(actionStatementRead)
	require.False(t, logger.answerWaits(&event))
	logger.SetAlertCallback(func(Event) {})
	require.True(t, logger.answerWaits(&event))
}

func TestLinesKeepTheOrderOfEachSession(t *testing.T) {
	logger, _ := probedLogger(t, nil)
	const sessions, each = 16, 200
	var wg sync.WaitGroup
	for s := range sessions {
		wg.Go(func() {
			for i := range each {
				if i%50 == 49 {
					_ = logger.LogAuth(EventLogin, fmt.Sprint(s), fmt.Sprint(s), "", "", true, strconv.Itoa(i))
					continue
				}
				_ = logger.LogStatement(fmt.Sprint(s), fmt.Sprint(s), "nornic", "RETURN 1", "bolt", i%2 == 0, true, strconv.Itoa(i))
			}
		})
	}
	wg.Wait()
	require.NoError(t, logger.Close())
	events := lines(t, logger.config.LogPath)
	require.Len(t, events, sessions*each)
	next := map[string]int{}
	for position, event := range events {
		require.Equal(t, strconv.Itoa(next[event.UserID]), event.Reason, "session %s", event.UserID)
		next[event.UserID]++
		require.True(t, strings.HasSuffix(event.ID, fmt.Sprintf("-%d", position+1)), "line %d has id %s", position+1, event.ID)
	}
}

func TestCloseKeepsEveryLineHandedOver(t *testing.T) {
	logger, p := probedLogger(t, nil)
	latch := p.hold(t)
	go func() { _ = logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-p.entered
	for i := range 1000 {
		readStatement(t, logger, "alice", i)
	}
	closed := make(chan error, 1)
	go func() { closed <- logger.Close() }()
	latch.Release()
	require.NoError(t, <-closed)
	require.Len(t, lines(t, logger.config.LogPath), 1001)
	require.Zero(t, p.pending, "Close left lines that were not flushed")
	require.ErrorContains(t, logger.LogStatement("u", "alice", "nornic", "RETURN 1", "bolt", false, true, ""), "closed")
	require.NoError(t, logger.Close(), "a second Close")
}

func TestLinesInMemoryAreLimited(t *testing.T) {
	logger, p := probedLogger(t, nil)
	logger.limit = 4096
	latch := p.hold(t)
	go func() { _ = logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-p.entered
	const statements = 200
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range statements {
			_ = logger.LogStatement("u", "alice", "nornic", "RETURN 1", "bolt", false, true, strconv.Itoa(i))
		}
	}()
	inMemory := func() int {
		logger.mu.Lock()
		defer logger.mu.Unlock()
		return logger.pending
	}
	require.Eventually(t, func() bool { return inMemory() >= logger.limit }, 10*time.Second, time.Millisecond)
	require.Less(t, inMemory(), logger.limit+1024, "one line at most above the limit")
	select {
	case <-done:
		t.Fatal("the statements did not wait at the limit")
	default:
	}
	latch.Release()
	<-done
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), statements+1, "a line was dropped at the limit")
}

func TestFullDiskIsReportedAndTheLogGoesOn(t *testing.T) {
	var report bytes.Buffer
	logger, p := probedLogger(t, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(&report, nil)) })
	require.NoError(t, logger.LogAuth(EventLogin, "before", "alice", "", "", true, ""))
	full := errors.New("no space left on device")
	p.fail(func(line []byte) (int, error) { return len(line) / 2, full }, nil)

	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-1", "alice", "", "", true, ""), full, "a caller that waits gets the error")
	require.NoError(t, logger.LogStatement("lost-2", "alice", "nornic", "RETURN 1", "bolt", false, true, ""), "a statement keeps its answer")
	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-3", "alice", "", "", true, ""), full)
	require.Equal(t, 1, strings.Count(report.String(), "audit log cannot be written"), "one report, not one per event: %s", report.String())

	counted := 0
	logger.SetLostCounter(func(events int) { counted += events })
	require.Equal(t, 3, counted, "events lost before the counter was set")
	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-4", "alice", "", "", true, ""), full)
	require.Equal(t, 4, counted)

	p.fail(nil, nil)
	logger.failedAt = time.Now().Add(-reportInterval)
	require.NoError(t, logger.LogAuth(EventLogin, "after", "alice", "", "", true, ""))
	require.Contains(t, report.String(), "audit log is written again")

	result, err := NewReader(logger.config.LogPath).Query(Query{})
	require.NoError(t, err)
	require.Len(t, result.Events, 2, "only the torn lines are unreadable")
	require.Equal(t, "before", result.Events[0].UserID)
	require.Equal(t, "after", result.Events[1].UserID)
	err = logger.Close()
	require.ErrorIs(t, err, full)
	require.ErrorContains(t, err, "4 events were lost")
}

func TestFailedFlushCountsEveryLineSinceTheLast(t *testing.T) {
	logger, p := probedLogger(t, nil)
	latch := p.hold(t)
	broken := errors.New("input/output error")
	first := make(chan error, 1)
	go func() { first <- logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-p.entered
	for i := range 10 {
		readStatement(t, logger, "alice", i)
	}
	p.fail(nil, broken) // for the next flush
	latch.Release()
	require.NoError(t, <-first)
	require.ErrorIs(t, logger.Close(), broken)
	require.Equal(t, 10, logger.lost)
}

func TestLoggerWithoutSyncWritesNeverFlushes(t *testing.T) {
	logger, p := probedLogger(t, func(c *Config) { c.SyncWrites, c.SyncChanges = false, true })
	require.NoError(t, logger.LogAuth(EventLogin, "u", "alice", "", "", true, ""))
	require.Len(t, lines(t, logger.config.LogPath), 1, "Log returns once the line is written")
	readStatement(t, logger, "alice", 1)
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 2)
	require.Zero(t, p.count())
}

func TestAlertRunsAfterTheFlushAndMayLog(t *testing.T) {
	logger, p := probedLogger(t, func(c *Config) { c.AlertOnEvents = []EventType{EventAccessDenied} })
	alerts := 0
	logger.SetAlertCallback(func(event Event) {
		alerts++
		require.Equal(t, 1, p.count())
		require.NoError(t, logger.Log(Event{Type: EventConfigChange, Reason: "locked " + event.UserID}))
	})
	require.NoError(t, logger.Log(Event{Type: EventAccessDenied, UserID: "u"}))
	require.Equal(t, 1, alerts)
	p.fail(nil, errors.New("input/output error"))
	require.Error(t, logger.Log(Event{Type: EventAccessDenied, UserID: "u"}))
	require.Equal(t, 1, alerts, "an event that is not on the disk raises no alert")
	require.Error(t, logger.Close())
}
