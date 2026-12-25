package audit

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// logged returns the numbers of the statements that a Reader finds, in order.
func logged(t *testing.T, path string) []int {
	t.Helper()
	result, err := NewReader(path).Query(Query{})
	require.NoError(t, err)
	var numbers []int
	for _, event := range result.Events {
		number, err := strconv.Atoi(event.Reason)
		require.NoError(t, err)
		numbers = append(numbers, number)
	}
	return numbers
}

func upTo(n int) []int {
	numbers := make([]int, n)
	for i := range numbers {
		numbers[i] = i
	}
	return numbers
}

func closedFiles(t *testing.T, path string) []rotatedFile {
	t.Helper()
	files, err := rotatedFiles(path)
	require.NoError(t, err)
	return files
}

func TestRotationBySizeLosesNoLine(t *testing.T) {
	const limit, statements = 2000, 100
	logger, p := probedLogger(t, func(c *Config) { c.RotationSize = limit })
	// One batch that is many times larger than a file, and single lines after it.
	latch := p.hold(t)
	readStatement(t, logger, "alice", 0)
	<-p.entered
	for i := 1; i < statements/2; i++ {
		readStatement(t, logger, "alice", i)
	}
	latch.Release()
	for i := statements / 2; i < statements; i++ {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	path := logger.config.LogPath
	closed := closedFiles(t, path)
	require.Greater(t, len(closed), 5)
	total := 0
	for _, file := range append(closed, rotatedFile{path: path}) {
		info, err := os.Stat(file.path)
		require.NoError(t, err)
		require.LessOrEqual(t, info.Size(), int64(limit))
		total += len(lines(t, file.path)) // whole lines only
	}
	require.Equal(t, statements, total)
	require.Equal(t, upTo(statements), logged(t, path), "the Reader reads the closed files, oldest first")
	require.Zero(t, p.pending, "a file was closed before it was flushed")
}

func TestLineLargerThanAFileIsKept(t *testing.T) {
	logger, _ := probedLogger(t, func(c *Config) { c.RotationSize = 50 })
	for i := range 3 {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	require.Len(t, closedFiles(t, logger.config.LogPath), 2)
	require.Equal(t, upTo(3), logged(t, logger.config.LogPath))
}

func TestRotationByAgeCountsFromTheFirstLineAcrossRestarts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	start := time.Date(2026, 3, 1, 8, 0, 0, 0, time.UTC)
	logAt := func(now time.Time, number int) {
		logger, _ := probedLogger(t, func(c *Config) { c.LogPath, c.RotationInterval = path, 24*time.Hour })
		logger.out.(*fileSink).now = func() time.Time { return now }
		require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: strconv.Itoa(number)}))
		require.NoError(t, logger.Close())
	}
	logAt(start, 0)
	logAt(start.Add(23*time.Hour), 1)
	require.Empty(t, closedFiles(t, path))
	logAt(start.Add(24*time.Hour), 2)
	require.Len(t, closedFiles(t, path), 1)
	require.Len(t, lines(t, path), 1)
	require.Equal(t, upTo(3), logged(t, path))
}

func TestRotatedNamesFollowEachOtherWhenTheClockIsSetBack(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	now := time.Date(2026, 3, 1, 8, 0, 0, 0, time.UTC)
	for restart := range 2 {
		logger, _ := probedLogger(t, func(c *Config) { c.LogPath, c.RotationSize = path, 1 })
		logger.out.(*fileSink).now = func() time.Time { now = now.Add(-time.Hour); return now }
		for i := range 5 {
			require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(5*restart + i)}))
		}
		require.NoError(t, logger.Close())
	}
	require.Len(t, closedFiles(t, path), 9)
	require.Equal(t, upTo(10), logged(t, path))
}

func TestRefusedRotationGoesOnInTheSameFile(t *testing.T) {
	logger, _ := probedLogger(t, func(c *Config) { c.RotationSize = 1000 })
	file := logger.out.(*fileSink)
	now, attempts := time.Now(), 0
	refused := errors.New("device or resource busy")
	file.now = func() time.Time { return now }
	file.rename = func(string, string) error { attempts++; return refused }
	for i := range 50 {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.Equal(t, 1, attempts, "a refused rename is not repeated for every line")
	require.Len(t, lines(t, logger.config.LogPath), 50)
	file.rename = os.Rename
	now = now.Add(rotationRetry)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "50"}))
	require.NoError(t, logger.Close())
	require.Len(t, closedFiles(t, logger.config.LogPath), 1)
	require.Equal(t, upTo(51), logged(t, logger.config.LogPath))
}

func TestRetentionRemovesOnlyExpiredFilesOfThisLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	name := func(age int) string { return path + "." + now.AddDate(0, 0, -age).Format(rotatedLayout) }
	write := func(path string) {
		require.NoError(t, os.WriteFile(path, []byte("{\"reason\":\"0\"}\n"), 0600))
	}
	kept := []string{name(29), name(30), path + ".1", path + ".2020-01-01", name(400) + ".gz", path + "-20200101",
		filepath.Join(dir, "other.log."+now.AddDate(-5, 0, 0).Format(rotatedLayout)), filepath.Join(dir, "encryption-audit.jsonl")}
	for _, file := range append([]string{name(31), name(400)}, kept...) {
		write(file)
	}
	require.NoError(t, os.Mkdir(name(500), 0700))

	logger, _ := probedLogger(t, func(c *Config) { c.LogPath, c.RetentionDays = path, 30 })
	logger.out.(*fileSink).now = func() time.Time { return now }
	require.FileExists(t, name(31), "nothing is removed before the first event")
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.NoFileExists(t, name(31))
	require.NoFileExists(t, name(400))
	for _, file := range kept {
		require.FileExists(t, file)
	}
	require.DirExists(t, name(500))

	expired := name(60)
	write(expired)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.FileExists(t, expired, "one search a day")
	now = now.Add(retentionInterval)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.NoFileExists(t, expired)
	require.NoError(t, logger.Close())
}

func TestWithoutRetentionNothingIsRemoved(t *testing.T) {
	logger, _ := probedLogger(t, nil)
	old := logger.config.LogPath + "." + time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC).Format(rotatedLayout)
	require.NoError(t, os.WriteFile(old, []byte("{}\n"), 0600))
	require.NoError(t, logger.Log(Event{Type: EventLogin}))
	require.NoError(t, logger.Close())
	require.FileExists(t, old)
}

// Every query sees the events 0 to n without a gap and without a repetition,
// whatever is rotated while it runs.
func TestQueryDuringRotationMissesAndRepeatsNothing(t *testing.T) {
	const events = 3000
	logger, _ := probedLogger(t, func(c *Config) { c.RotationSize, c.SyncWrites = 2500, false })
	var acknowledged atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range events {
			if logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}) != nil {
				return
			}
			acknowledged.Store(int64(i + 1))
		}
	}()
	for running := true; running; {
		select {
		case <-done:
			running = false
		default:
		}
		before := int(acknowledged.Load())
		seen := logged(t, logger.config.LogPath)
		require.GreaterOrEqual(t, len(seen), before, "events that were logged before the query are missing")
		for i, number := range seen {
			require.Equal(t, i, number)
		}
	}
	require.NoError(t, logger.Close())
	require.Equal(t, upTo(events), logged(t, logger.config.LogPath))
}

func TestReaderSkipsTornLines(t *testing.T) {
	event := func(number int) string {
		return fmt.Sprintf(`{"id":"a","timestamp":"2026-12-24T10:00:00Z","type":"LOGIN","success":true,"reason":"%d"}`, number) + "\n"
	}
	const torn = `{"id":"b","timest`
	for name, content := range map[string]string{
		"at the end":          event(0) + event(1) + torn,
		"followed by a line":  event(0) + torn + "\n" + event(1),
		"joined to a line":    event(0) + torn + event(7) + event(1),
		"an empty line":       event(0) + "\n" + event(1),
		"zeros after a crash": event(0) + strings.Repeat("\x00", 300) + "\n" + event(1),
		"no last line end":    event(0) + strings.TrimSuffix(event(1), "\n"),
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "audit.log")
			require.NoError(t, os.WriteFile(path, []byte(content), 0600))
			require.Equal(t, upTo(2), logged(t, path))
		})
	}
}

func TestLoggerEndsATornLineBeforeTheNextEvent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	require.NoError(t, os.WriteFile(path, []byte(`{"id":"b","timest`), 0600))
	logger, _ := probedLogger(t, func(c *Config) { c.LogPath = path })
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.NoError(t, logger.Close())
	require.Equal(t, upTo(1), logged(t, path))
}

// The server opens the log before it knows whether it has to move the damaged
// data directory the log lies in.
func TestDirectoryMayMoveBeforeTheFirstEvent(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	logger, err := NewLogger(Config{Enabled: true, LogPath: DefaultPath(data)})
	require.NoError(t, err)
	require.NoError(t, os.Rename(data, data+".corrupted"))
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.NoError(t, logger.Close())
	require.Equal(t, upTo(1), logged(t, DefaultPath(data)))
}

func TestLinkedLogIsRotatedBesideTheRealFile(t *testing.T) {
	dir := t.TempDir()
	real, link := filepath.Join(dir, "volume", "real.log"), filepath.Join(dir, "audit.log")
	require.NoError(t, os.Mkdir(filepath.Dir(real), 0700))
	if err := os.Symlink(real, link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	logger, err := NewLogger(Config{Enabled: true, LogPath: link, RotationSize: 1})
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	require.Len(t, closedFiles(t, real), 2)
	require.Equal(t, upTo(3), logged(t, link))
	target, err := os.Readlink(link)
	require.NoError(t, err)
	require.Equal(t, real, target)
}

func TestStreamIsNeitherFlushedNorRotated(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("needs a device file")
	}
	config := DefaultConfig()
	config.LogPath, config.RotationSize = os.DevNull, 1
	logger, err := NewLogger(config)
	require.NoError(t, err)
	for range 3 {
		require.NoError(t, logger.Log(Event{Type: EventLogin}))
	}
	require.NoError(t, logger.Close())
	require.Empty(t, closedFiles(t, os.DevNull))
}
