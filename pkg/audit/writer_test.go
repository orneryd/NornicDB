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
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/auditdisk"
	"github.com/orneryd/nornicdb/internal/testlatch"
	"github.com/stretchr/testify/require"
)

// diskLogger opens a file logger on a disk that the test controls.
func diskLogger(t *testing.T, change func(*Config)) (*Logger, *auditdisk.Disk) {
	t.Helper()
	disk := auditdisk.New()
	config := Config{Enabled: true, SyncWrites: true, LogPath: filepath.Join(t.TempDir(), "audit.log"),
		Logger: slog.New(slog.DiscardHandler), OpenFile: func(path string) (File, error) { return disk.Open(path) }}
	if change != nil {
		change(&config)
	}
	logger, err := NewLogger(config)
	require.NoError(t, err)
	return logger, disk
}

func hold(t *testing.T, disk *auditdisk.Disk) *testlatch.Latch {
	latch := disk.Hold()
	t.Cleanup(latch.Release)
	return latch
}

func readStatement(t *testing.T, logger *Logger, user string, number int) {
	t.Helper()
	require.NoError(t, logger.LogStatementChange(user, user, "nornic", fmt.Sprint(number), "bolt", NoChange, true, strconv.Itoa(number)))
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
	logger, disk := diskLogger(t, nil)
	latch := hold(t, disk)
	results := make(chan error, 65)
	login := func(i int) {
		results <- logger.LogAuth(EventLogin, fmt.Sprint(i), "alice", "10.0.0.1", "", true, "")
	}
	go login(0)
	<-disk.Entered() // the first flush runs; all others come during it
	for i := 1; i <= 64; i++ {
		go login(i)
	}
	require.Eventually(t, func() bool { return handedOver(logger) == 64 }, 10*time.Second, time.Millisecond)
	require.Empty(t, results, "a sign-in returned before its line was flushed")
	latch.Release()
	for range 65 {
		require.NoError(t, <-results)
	}
	require.Equal(t, 2, disk.Flushes(), "64 callers that waited together must share one flush")
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 65)
}

func TestStatementsDoNotWaitForTheDisk(t *testing.T) {
	logger, disk := diskLogger(t, nil)
	latch := hold(t, disk)
	login := make(chan error, 1)
	go func() { login <- logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-disk.Entered()
	// The disk hangs. These calls return all the same, or the test does not end.
	require.NoError(t, logger.LogStatementChange("u", "alice", "nornic", "MATCH (n) RETURN n", "bolt", NoChange, true, ""))
	require.NoError(t, logger.LogStatementChange("u", "alice", "nornic", "CREATE (n)", "http", DataChange, true, ""))
	require.NoError(t, logger.Log(Event{Type: "HTTP_ACCESS", Action: "POST", Success: true, Change: StatementsLogged}))
	require.Equal(t, 3, handedOver(logger))
	latch.Release()
	require.NoError(t, <-login)
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 4)
}

func TestHandedOverLinesAreFlushedWithoutFurtherEvents(t *testing.T) {
	logger, disk := diskLogger(t, nil)
	readStatement(t, logger, "alice", 1)
	require.Eventually(t, func() bool { return disk.Flushes() == 1 }, 10*time.Second, time.Millisecond)
	require.Len(t, lines(t, logger.config.LogPath), 1)
	require.Eventually(t, func() bool {
		logger.mu.Lock()
		defer logger.mu.Unlock()
		return !logger.draining
	}, 10*time.Second, time.Millisecond, "an idle logger must not keep its goroutine")
	require.NoError(t, logger.Close())
}

func TestStatementsAreWrittenTogether(t *testing.T) {
	logger, disk := diskLogger(t, nil)
	logger.gather = time.Hour // only a caller that waits, or a full batch, ends it
	const statements = 100
	for i := range statements {
		readStatement(t, logger, "alice", i)
	}
	require.Zero(t, disk.Writes())
	require.NoError(t, logger.LogAuth(EventLogin, "u", "alice", "", "", true, ""))
	require.Equal(t, 1, disk.Writes(), "the lines handed over before a caller that waits go with its line")
	require.Equal(t, 1, disk.Flushes())
	require.Len(t, lines(t, logger.config.LogPath), statements+1)

	for handedOver(logger)*200 < gatherBytes && disk.Writes() == 1 { // a line has more than 200 bytes
		readStatement(t, logger, "alice", 0)
	}
	require.Eventually(t, func() bool { return disk.Writes() > 1 }, 10*time.Second, time.Millisecond, "a full batch waited for more lines")
	require.NoError(t, logger.Close())
}

func TestAnswerWaits(t *testing.T) {
	for _, tc := range []struct {
		name              string
		event             Event
		waits, withStrict bool
	}{
		{"changes nothing", Event{Change: NoChange}, false, false},
		{"statements have their own lines", Event{Change: StatementsLogged}, false, false},
		{"data", Event{Change: DataChange}, false, true},
		{"administration", Event{Change: AdministrationChange}, true, true},
		{"sign-in", Event{Type: EventLogin}, true, true},
		{"refusal", Event{Type: EventAccessDenied}, true, true},
		{"erasure", Event{Type: EventErasureComplete}, true, true},
		{"admitted request that nobody classified", Event{Type: "HTTP_ACCESS", Action: "GET"}, true, true},
		{"a kind that does not exist yet", Event{Change: AdministrationChange + 1}, true, true},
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
	event := Event{Type: EventDataRead, Change: NoChange}
	require.False(t, logger.answerWaits(&event))
	logger.SetAlertCallback(func(Event) {})
	require.True(t, logger.answerWaits(&event))
}

func TestLineShowsNothingOfTheClassification(t *testing.T) {
	plain, err := json.Marshal(Event{Type: EventDataRead})
	require.NoError(t, err)
	classified, err := json.Marshal(Event{Type: EventDataRead, Change: DataChange})
	require.NoError(t, err)
	require.Equal(t, string(plain), string(classified))
}

func TestLinesKeepTheOrderOfEachSession(t *testing.T) {
	logger, _ := diskLogger(t, nil)
	const sessions, each = 16, 200
	var wg sync.WaitGroup
	for s := range sessions {
		wg.Go(func() {
			for i := range each {
				if i%50 == 49 {
					_ = logger.LogAuth(EventLogin, fmt.Sprint(s), fmt.Sprint(s), "", "", true, strconv.Itoa(i))
					continue
				}
				_ = logger.LogStatementChange(fmt.Sprint(s), fmt.Sprint(s), "nornic", "RETURN 1", "bolt", []Change{NoChange, DataChange, AdministrationChange}[i%3], true, strconv.Itoa(i))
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
	logger, disk := diskLogger(t, nil)
	latch := hold(t, disk)
	go func() { _ = logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-disk.Entered()
	for i := range 1000 {
		readStatement(t, logger, "alice", i)
	}
	closed := make(chan error, 1)
	go func() { closed <- logger.Close() }()
	latch.Release()
	require.NoError(t, <-closed)
	require.Len(t, lines(t, logger.config.LogPath), 1001)
	require.False(t, disk.ClosedUnflushed(), "Close left lines that were not flushed")
	require.ErrorContains(t, logger.LogStatementChange("u", "alice", "nornic", "RETURN 1", "bolt", NoChange, true, ""), "closed")
	require.NoError(t, logger.Close(), "a second Close")
}

func TestLinesInMemoryAreLimited(t *testing.T) {
	logger, disk := diskLogger(t, nil)
	logger.limit = 4096
	latch := hold(t, disk)
	go func() { _ = logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-disk.Entered()
	const statements, large = 200, 150 // statement 150 is larger than the limit
	var most atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range statements {
			reason := strconv.Itoa(i)
			if i == large {
				reason = strings.Repeat("x", 2*logger.limit)
			}
			_ = logger.LogStatementChange("u", "alice", "nornic", "RETURN 1", "bolt", NoChange, true, reason)
			if i < large {
				logger.mu.Lock()
				most.Store(max(most.Load(), int64(logger.pending)))
				logger.mu.Unlock()
			}
		}
	}()
	// The next line does not fit any more. Its caller waits, and the bytes in
	// memory never exceed the limit.
	require.Eventually(t, func() bool { return most.Load() > int64(logger.limit)-1024 }, 10*time.Second, time.Millisecond)
	select {
	case <-done:
		t.Fatal("the statements did not wait at the limit")
	default:
	}
	latch.Release()
	<-done
	require.LessOrEqual(t, most.Load(), int64(logger.limit))
	require.NoError(t, logger.Close())
	events := lines(t, logger.config.LogPath)
	require.Len(t, events, statements+1, "a line was dropped at the limit")
	for position, event := range events {
		require.True(t, strings.HasSuffix(event.ID, fmt.Sprintf("-%d", position+1)), "line %d has id %s", position+1, event.ID)
	}
}

func TestFullDiskIsReportedAndTheLogGoesOn(t *testing.T) {
	var report bytes.Buffer
	logger, disk := diskLogger(t, func(c *Config) { c.Logger = slog.New(slog.NewTextHandler(&report, nil)) })
	require.NoError(t, logger.LogAuth(EventLogin, "before", "alice", "", "", true, ""))
	full := errors.New("no space left on device")
	disk.Fail(func(line []byte) (int, error) { return len(line) / 2, full }, nil)

	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-1", "alice", "", "", true, ""), full, "a caller that waits gets the error")
	require.NoError(t, logger.LogStatementChange("lost-2", "alice", "nornic", "RETURN 1", "bolt", NoChange, true, ""), "a statement keeps its answer")
	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-3", "alice", "", "", true, ""), full)
	require.Equal(t, 1, strings.Count(report.String(), "audit log cannot be written or flushed"), "one report, not one per event: %s", report.String())

	counted := 0
	logger.SetLostCounter(func(events int) { counted += events })
	require.Equal(t, 3, counted, "events lost before the counter was set")
	require.ErrorIs(t, logger.LogAuth(EventLogin, "lost-4", "alice", "", "", true, ""), full)
	require.Equal(t, 4, counted)

	disk.Fail(nil, nil)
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
	logger, disk := diskLogger(t, nil)
	latch := hold(t, disk)
	broken := errors.New("input/output error")
	first := make(chan error, 1)
	go func() { first <- logger.LogAuth(EventLogin, "u", "alice", "", "", true, "") }()
	<-disk.Entered()
	for i := range 10 {
		readStatement(t, logger, "alice", i)
	}
	disk.Fail(nil, broken) // for the next flush
	latch.Release()
	require.NoError(t, <-first)
	require.ErrorIs(t, logger.Close(), broken)
	require.Equal(t, 10, logger.lost)
}

func TestLoggerWithoutSyncWritesNeverFlushes(t *testing.T) {
	logger, disk := diskLogger(t, func(c *Config) { c.SyncWrites, c.SyncChanges = false, true })
	require.NoError(t, logger.LogAuth(EventLogin, "u", "alice", "", "", true, ""))
	require.Len(t, lines(t, logger.config.LogPath), 1, "Log returns once the line is written")
	readStatement(t, logger, "alice", 1)
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, logger.config.LogPath), 2)
	require.Zero(t, disk.Flushes())
}

func TestAlertRunsAfterTheFlushAndMayLog(t *testing.T) {
	logger, disk := diskLogger(t, func(c *Config) { c.AlertOnEvents = []EventType{EventAccessDenied} })
	alerts := 0
	logger.SetAlertCallback(func(event Event) {
		alerts++
		require.Equal(t, 1, disk.Flushes())
		require.NoError(t, logger.Log(Event{Type: EventConfigChange, Reason: "locked " + event.UserID}))
	})
	require.NoError(t, logger.Log(Event{Type: EventAccessDenied, UserID: "u"}))
	require.Equal(t, 1, alerts)
	disk.Fail(nil, errors.New("input/output error"))
	require.Error(t, logger.Log(Event{Type: EventAccessDenied, UserID: "u"}))
	require.Equal(t, 1, alerts, "an event that is not on the disk raises no alert")
	require.Error(t, logger.Close())
}
