package audit

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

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

func closedFiles(t *testing.T, path string) []closedFile {
	t.Helper()
	files, err := resolveLog(path)
	require.NoError(t, err)
	closed, err := files.closed()
	require.NoError(t, err)
	return closed
}

func TestRotationBySizeLosesNoLine(t *testing.T) {
	const limit, statements = 2000, 100
	logger, disk := diskLogger(t, func(c *Config) { c.RotationSize = limit })
	// One batch that is many times larger than a file, and single lines after it.
	latch := hold(t, disk)
	readStatement(t, logger, "alice", 0)
	<-disk.Entered()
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
	for _, file := range append(closed, closedFile{path: path}) {
		info, err := os.Stat(file.path)
		require.NoError(t, err)
		require.LessOrEqual(t, info.Size(), int64(limit))
		total += len(lines(t, file.path)) // whole lines only
	}
	require.Equal(t, statements, total)
	require.Equal(t, upTo(statements), logged(t, path), "the Reader reads the closed files, oldest first")
	require.False(t, disk.ClosedUnflushed(), "a file was closed before it was flushed")
}

func TestLineLargerThanAFileIsKept(t *testing.T) {
	logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 50 })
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
		logger, _ := diskLogger(t, func(c *Config) { c.LogPath, c.RotationInterval = path, 24*time.Hour })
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
		logger, _ := diskLogger(t, func(c *Config) { c.LogPath, c.RotationSize = path, 1 })
		for i := range 5 {
			now = now.Add(-time.Hour)
			require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: strconv.Itoa(5*restart + i)}))
		}
		require.NoError(t, logger.Close())
	}
	require.Len(t, closedFiles(t, path), 9)
	require.Equal(t, upTo(10), logged(t, path))
}

// clockSetBack returns the time that time.Now returns after the system clock was
// set back by d: the wall clock is earlier, the time since the start is not.
func clockSetBack(d time.Duration) time.Time {
	now := time.Now()
	const secondsOfWall = 30 // see time.Time: hasMonotonic, 33 bits of seconds, 30 of nanoseconds
	*(*uint64)(unsafe.Pointer(&now)) -= uint64(d/time.Second) << secondsOfWall
	return now
}

func TestRotatedNamesGrowWhenTheSystemClockIsSetBack(t *testing.T) {
	before := time.Now()
	after := clockSetBack(time.Hour)
	require.True(t, after.After(before), "the time since the start has grown")
	require.True(t, after.Round(0).Before(before.Round(0)), "the clock was set back")

	logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 1 })
	for i, now := range []time.Time{before, before, after, after} {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	require.Len(t, closedFiles(t, logger.config.LogPath), 3)
	require.Equal(t, upTo(4), logged(t, logger.config.LogPath))
}

func TestFileIsNotHeldOpenBeforeTheFirstEvent(t *testing.T) {
	logger, _ := diskLogger(t, nil)
	file := logger.out.(*fileSink)
	require.Nil(t, file.file, "recovery may still have to move the directory, which Windows refuses for an open file")
	require.NoError(t, logger.Log(Event{Type: EventLogin}))
	require.NotNil(t, file.file)
	require.NoError(t, logger.Close())
}

// Links are followed in the order of the path, as the system does: link/.. is the
// folder of the link's target, not that of the link.
func TestLogIsTheFileThatTheSystemOpens(t *testing.T) {
	for _, through := range []string{"path", "target of a link"} {
		t.Run(through, func(t *testing.T) {
			dir := t.TempDir()
			require.NoError(t, os.MkdirAll(filepath.Join(dir, "private", "sub"), 0700))
			if err := os.Symlink(filepath.Join(dir, "private", "sub"), filepath.Join(dir, "link")); err != nil {
				t.Skipf("no symbolic links here: %v", err)
			}
			if runtime.GOOS == "windows" {
				t.Skip("this system shortens a path before it follows links")
			}
			configured := dir + "/link/../audit.log"
			if through != "path" {
				configured = filepath.Join(dir, "alias.log")
				require.NoError(t, os.Symlink("link/../audit.log", configured))
			}
			real := filepath.Join(dir, "private", "audit.log")
			for i := range 3 { // the file is missing, exists, exists beside closed ones
				logger, err := NewLogger(Config{Enabled: true, LogPath: configured, RotationSize: 1})
				require.NoError(t, err)
				require.Equal(t, real, logger.Path())
				require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
				require.NoError(t, logger.Close())
				content, err := os.ReadFile(configured)
				require.NoError(t, err)
				require.Contains(t, string(content), `"reason":"`+strconv.Itoa(i)+`"`, "the system finds another file")
			}
			require.Equal(t, upTo(3), logged(t, configured))
			require.Equal(t, upTo(3), logged(t, real))
			require.True(t, Exists(configured))
			require.NoFileExists(t, filepath.Join(dir, "audit.log"))
		})
	}
}

// The server can be stopped after a rotation has closed the file.
func TestLogGoesOnAfterAStopDuringTheRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	open := func() *Logger {
		logger, err := NewLogger(Config{Enabled: true, LogPath: path, RotationSize: 1})
		require.NoError(t, err)
		return logger
	}
	now := time.Now().Round(0)
	logger := open()
	require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: "0"}))
	require.NoError(t, logger.Close())
	require.NoError(t, os.Chmod(path, 0600))
	closed := path + "." + now.UTC().Format(closedLayout)
	require.NoError(t, os.Rename(path, closed))
	require.Equal(t, upTo(1), logged(t, path))
	logger = open()
	require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: "1"}))
	require.NoError(t, logger.Close())
	require.Equal(t, upTo(2), logged(t, path))
	require.Len(t, lines(t, closed), 1, "a closed file does not change")
	require.Len(t, lines(t, path), 1)
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0600), info.Mode().Perm(), "the new file has the access rights of the closed one")
	}
}

// moves are the ways to give a file its new name: the one of this system, and the
// one for file systems without it.
var moves = map[string]func(from, to string) error{"this system": moveNew, "without it": renameUnseen}

func TestMoveNewReplacesNothing(t *testing.T) {
	for name, move := range moves {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			from, to := filepath.Join(dir, "from"), filepath.Join(dir, "to")
			require.NoError(t, os.WriteFile(from, []byte("ours"), 0600))
			require.NoError(t, os.WriteFile(to, []byte("theirs"), 0600))
			require.ErrorIs(t, move(from, to), os.ErrExist)
			for path, content := range map[string]string{from: "ours", to: "theirs"} {
				got, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, content, string(got))
			}
			require.NoError(t, os.Remove(to))
			require.NoError(t, move(from, to))
			require.NoFileExists(t, from)
			got, err := os.ReadFile(to)
			require.NoError(t, err)
			require.Equal(t, "ours", string(got))
			require.Error(t, move(from, to+"2"), "nothing to move")
			require.NoFileExists(t, to+"2")
		})
	}
}

// Another program acts at every step of a rotation: it takes the chosen name, takes
// the closed file as soon as it can be seen, or puts its own file at the path.
func TestRotationLeavesTheFilesOfOthersAlone(t *testing.T) {
	const theirs = "not ours"
	for name, move := range moves {
		rotate := func(t *testing.T, act func(path, to string, before bool)) (path string, events []int) {
			logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 1 })
			path = logger.config.LogPath
			logger.out.(*fileSink).move = func(from, to string) error {
				require.NoFileExists(t, to, "a closed name can be seen before its file is there")
				act(path, to, true)
				err := move(from, to)
				if err == nil {
					act(path, to, false)
				}
				return err
			}
			for i := range 4 {
				require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
			}
			require.NoError(t, logger.Close())
			return path, logged(t, path)
		}
		t.Run(name+"/the chosen name is taken", func(t *testing.T) {
			taken := map[string]bool{}
			_, events := rotate(t, func(_, to string, before bool) {
				if before && len(taken) < 6 {
					taken[to] = true
					require.NoError(t, os.WriteFile(to, []byte(theirs), 0600))
				}
			})
			require.Equal(t, upTo(4), events)
			require.Len(t, taken, 6)
			for file := range taken {
				content, err := os.ReadFile(file)
				require.NoError(t, err)
				require.Equal(t, theirs, string(content))
			}
		})
		t.Run(name+"/a collector takes every closed file at once", func(t *testing.T) {
			collected, bytesSeen := []int{}, 0
			_, events := rotate(t, func(_, to string, before bool) {
				if before {
					return
				}
				for _, event := range lines(t, to) {
					number, err := strconv.Atoi(event.Reason)
					require.NoError(t, err)
					collected, bytesSeen = append(collected, number), bytesSeen+1
				}
				require.NoError(t, os.Rename(to, to+".collected"))
			})
			require.Equal(t, 3, bytesSeen, "one event in each closed file, and none is empty")
			require.Equal(t, upTo(4), append(collected, events...))
		})
		t.Run(name+"/a collector takes the closed file and puts another one there", func(t *testing.T) {
			put := map[string]bool{}
			path, events := rotate(t, func(_, to string, before bool) {
				if !before {
					put[to] = true
					require.NoError(t, os.Rename(to, to+".collected"))
					require.NoError(t, os.WriteFile(to, []byte(theirs+"\n"), 0600))
				}
			})
			require.Equal(t, []int{3}, events, "the current file has the last event only")
			require.Len(t, lines(t, path), 1, "their file did not become the log")
			require.Len(t, put, 3)
			for file := range put {
				content, err := os.ReadFile(file)
				require.NoError(t, err)
				require.Equal(t, theirs+"\n", string(content))
				require.Len(t, lines(t, file+".collected"), 1)
			}
		})
		t.Run(name+"/another file is at the path", func(t *testing.T) {
			acted := false
			path, events := rotate(t, func(path, _ string, before bool) {
				if before && !acted {
					acted = true
					require.NoError(t, os.Rename(path, path+".1"))
					require.NoError(t, os.WriteFile(path, []byte(theirs+"\n"), 0600))
				}
			})
			require.Len(t, lines(t, path+".1"), 1, "the lines up to here stay in the file they are in")
			require.Equal(t, []int{1, 2, 3}, events)
			kept := ""
			for _, file := range append(closedFiles(t, path), closedFile{path: path}) {
				content, err := os.ReadFile(file.path)
				require.NoError(t, err)
				kept += string(content)
			}
			require.Contains(t, kept, theirs+"\n")
		})
	}
}

// Closed files matter to rotation and retention only.
func TestFolderThatCannotBeListed(t *testing.T) {
	if runtime.GOOS == "windows" || os.Getuid() == 0 {
		t.Skip("everybody can list a folder here")
	}
	folder := filepath.Join(t.TempDir(), "logs")
	path := filepath.Join(folder, "audit.log")
	require.NoError(t, os.Mkdir(folder, 0700))
	require.NoError(t, os.WriteFile(path, nil, 0600))
	require.NoError(t, os.Chmod(folder, 0300))
	t.Cleanup(func() { _ = os.Chmod(folder, 0700) })

	logger, err := NewLogger(Config{Enabled: true, LogPath: path})
	require.NoError(t, err)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
	require.NoError(t, logger.Close())
	require.Len(t, lines(t, path), 1)

	for _, config := range []Config{{RotationSize: 1}, {RotationInterval: 1}, {RetentionDays: 1}} {
		config.Enabled, config.LogPath = true, path
		_, err := NewLogger(config)
		require.ErrorIs(t, err, os.ErrPermission)
		require.ErrorContains(t, err, "listing the folder "+folder+", which takes the right to read it")
	}
	// The choice of the place does not depend on it, so the start tells the reason.
	require.True(t, Exists(path))
	require.True(t, Writable(path))
	require.NoError(t, os.Remove(path))
	require.True(t, Exists(path), "there may be closed files")
}

func TestWritableClosesWhatItOpened(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("needs /proc/self/fd")
	}
	count := func() int {
		open, err := os.ReadDir("/proc/self/fd")
		require.NoError(t, err)
		return len(open)
	}
	before := count()
	for range 20 {
		require.True(t, Writable(os.DevNull))
		require.True(t, Writable(filepath.Join(t.TempDir(), "audit.log")))
	}
	require.Less(t, count(), before+20)
}

func TestRotationNeverReplacesAFile(t *testing.T) {
	t.Run("file", func(t *testing.T) {
		rotationKeepsWhatIsInItsWay(t, func(path string) error { return os.WriteFile(path, []byte("not ours"), 0600) })
	})
	t.Run("link, which is no closed file", func(t *testing.T) {
		target := filepath.Join(t.TempDir(), "target")
		require.NoError(t, os.WriteFile(target, []byte("not ours"), 0600))
		if err := os.Symlink(target, target+".link"); err != nil {
			t.Skipf("no symbolic links here: %v", err)
		}
		rotationKeepsWhatIsInItsWay(t, func(path string) error { return os.Symlink(target, path) })
	})
}

func rotationKeepsWhatIsInItsWay(t *testing.T, create func(path string) error) {
	logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 1 })
	now := time.Now().Round(0)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: "0"}))
	require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: "1"}))
	// Another program puts a file where the next one would go.
	taken := logger.config.LogPath + "." + now.Add(time.Nanosecond).UTC().Format(closedLayout)
	require.NoError(t, create(taken))
	require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: "2"}))
	require.NoError(t, logger.Close())
	content, err := os.ReadFile(taken)
	require.NoError(t, err)
	require.Equal(t, "not ours", string(content))
	require.Equal(t, upTo(3), logged(t, logger.config.LogPath))
}

func TestLogFollowsItsPathWhenAnotherProgramMovesTheFile(t *testing.T) {
	for name, interfere := range map[string]func(t *testing.T, path string){
		"moved": func(t *testing.T, path string) { require.NoError(t, os.Rename(path, path+".1")) },
		"moved and created anew": func(t *testing.T, path string) {
			require.NoError(t, os.Rename(path, path+".1"))
			require.NoError(t, os.WriteFile(path, nil, 0600))
		},
		"replaced": func(t *testing.T, path string) {
			require.NoError(t, os.WriteFile(path+".new", nil, 0600))
			require.NoError(t, os.Rename(path+".new", path))
		},
		"removed": func(t *testing.T, path string) { require.NoError(t, os.Remove(path)) },
	} {
		t.Run(name, func(t *testing.T) {
			var report bytes.Buffer
			logger, _ := diskLogger(t, func(c *Config) {
				c.Logger, c.RotationSize = slog.New(slog.NewTextHandler(&report, nil)), 200
			})
			path := logger.config.LogPath
			require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "before"}))
			if runtime.GOOS == "windows" {
				t.Skip("no other program can move an open file here")
			}
			interfere(t, path)
			// One line for the file at the path, and one that makes it rotate.
			require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "0"}))
			require.Len(t, lines(t, path), 1, "the next line goes to the log's path")
			require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "1"}))
			require.NoError(t, logger.Close())
			require.Equal(t, upTo(2), logged(t, path))
			require.Contains(t, report.String(), "moved, replaced or removed")
			if name == "moved" {
				require.Len(t, lines(t, path+".1"), 1)
			}
		})
	}
}

// During a rotation, and after one that was broken off, the link leads to a file
// that does not exist for the moment.
func TestReaderFindsClosedFilesBehindALinkWithoutItsFile(t *testing.T) {
	dir := t.TempDir()
	real, link := filepath.Join(dir, "volume", "real.log"), filepath.Join(dir, "audit.log")
	require.NoError(t, os.Mkdir(filepath.Dir(real), 0700))
	if err := os.Symlink(filepath.Join("volume", "real.log"), link); err != nil {
		t.Skipf("no symbolic links here: %v", err)
	}
	logger, err := NewLogger(Config{Enabled: true, LogPath: link})
	require.NoError(t, err)
	for i := range 3 {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	require.NoError(t, os.Rename(real, real+"."+time.Now().UTC().Format(closedLayout)))
	require.Equal(t, upTo(3), logged(t, link))

	logger, err = NewLogger(Config{Enabled: true, LogPath: link})
	require.NoError(t, err)
	require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: "3"}))
	require.NoError(t, logger.Close())
	require.FileExists(t, real)
	require.Equal(t, upTo(4), logged(t, link))
}

func TestRefusedRotationGoesOnInTheSameFile(t *testing.T) {
	var report bytes.Buffer
	logger, _ := diskLogger(t, func(c *Config) {
		c.Logger, c.RotationSize = slog.New(slog.NewTextHandler(&report, nil)), 1000
	})
	file := logger.out.(*fileSink)
	now, attempts, move := time.Now(), 0, file.move
	file.now = func() time.Time { return now }
	file.move = func(string, string) error { attempts++; return errors.New("operation not permitted") }
	count := 0
	log := func(events int) {
		for range events {
			require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(count)}))
			count++
		}
	}
	log(50)
	require.Equal(t, 1, attempts, "a refused rename is not repeated for every line")
	now = now.Add(rotationRetry)
	log(50)
	require.Equal(t, 2, attempts)
	require.Equal(t, 1, strings.Count(report.String(), "could not be rotated"), "it is said once")
	require.Len(t, lines(t, logger.config.LogPath), 100)
	entries, err := os.ReadDir(filepath.Dir(logger.config.LogPath))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no other file is left behind")
	file.move = move
	now = now.Add(rotationRetry)
	log(1)
	require.NoError(t, logger.Close())
	require.Len(t, closedFiles(t, logger.config.LogPath), 1)
	require.Equal(t, upTo(101), logged(t, logger.config.LogPath))
}

func TestRetentionRemovesOnlyExpiredFilesOfThisLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "audit.log")
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	name := func(age int) string { return path + "." + now.AddDate(0, 0, -age).Format(closedLayout) }
	write := func(path string) {
		require.NoError(t, os.WriteFile(path, []byte("{\"reason\":\"0\"}\n"), 0600))
	}
	kept := []string{name(29), name(30), path + ".1", path + ".2020-01-01", name(400) + ".gz", path + "-20200101",
		filepath.Join(dir, "other.log."+now.AddDate(-5, 0, 0).Format(closedLayout)), filepath.Join(dir, "encryption-audit.jsonl")}
	for _, file := range append([]string{name(31), name(400)}, kept...) {
		write(file)
	}
	require.NoError(t, os.Mkdir(name(500), 0700))

	logger, _ := diskLogger(t, func(c *Config) { c.LogPath, c.RetentionDays = path, 30 })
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

// A log that was idle for a week is closed late, but its last line is old.
func TestRetentionCountsFromTheLastLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "audit.log")
	start := time.Now().AddDate(0, 0, -20)
	logAt := func(now time.Time, number int) {
		logger, _ := diskLogger(t, func(c *Config) {
			c.LogPath, c.RotationInterval, c.RetentionDays = path, 24*time.Hour, 2
		})
		logger.out.(*fileSink).now = func() time.Time { return now }
		require.NoError(t, logger.Log(Event{Type: EventLogin, Timestamp: now, Reason: strconv.Itoa(number)}))
		require.NoError(t, logger.Close())
	}
	logAt(start, 0)
	logAt(start.Add(time.Hour), 1)
	logAt(start.AddDate(0, 0, 8), 2) // closes the file
	closed := closedFiles(t, path)
	require.Len(t, closed, 1)
	require.WithinDuration(t, start.Add(time.Hour), closed[0].until, time.Second, "a closed file has the time of its last line")
	logAt(start.AddDate(0, 0, 8).Add(25*time.Hour), 3)
	result, err := NewReader(path).Query(Query{})
	require.NoError(t, err)
	require.Len(t, result.Events, 2, "the lines of the first day are nine days old")
	require.Equal(t, "2", result.Events[0].Reason)
}

func TestNewFileGetsTheAccessRightsOfTheOldOne(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no modes here")
	}
	for _, mode := range []os.FileMode{0600, 0644, 0660} {
		logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 1 })
		path := logger.config.LogPath
		require.NoError(t, logger.Log(Event{Type: EventLogin}))
		require.NoError(t, os.Chmod(path, mode))
		group := os.Getgid()
		if os.Getuid() == 0 {
			group = 12345
			require.NoError(t, os.Chown(path, 0, group))
		}
		require.NoError(t, logger.Log(Event{Type: EventLogin}))
		require.NoError(t, logger.Close())
		closed := closedFiles(t, path)
		require.Len(t, closed, 1)
		for _, file := range []string{path, closed[0].path} {
			info, err := os.Stat(file)
			require.NoError(t, err)
			require.Equal(t, mode, info.Mode().Perm(), file)
			require.EqualValues(t, group, reflect.Indirect(reflect.ValueOf(info.Sys())).FieldByName("Gid").Uint(), file)
		}
	}
}

func TestQueryKeepsOnlyItsPage(t *testing.T) {
	logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 2000 })
	for i := range 100 {
		require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(i)}))
	}
	require.NoError(t, logger.Close())
	for _, tc := range []struct {
		offset, limit, first, count int
		more                        bool
	}{{0, 10, 0, 10, true}, {95, 10, 95, 5, false}, {90, 10, 90, 10, false}, {40, 0, 40, 60, false}, {100, 10, 0, 0, false}, {0, 0, 0, 100, false}} {
		result, err := NewReader(logger.config.LogPath).Query(Query{Offset: tc.offset, Limit: tc.limit})
		require.NoError(t, err)
		require.Equal(t, 100, result.TotalCount)
		require.Len(t, result.Events, tc.count, "%+v", tc)
		require.Equal(t, tc.more, result.HasMore, "%+v", tc)
		if tc.limit > 0 {
			require.LessOrEqual(t, cap(result.Events), 2*tc.limit, "events outside the page were kept")
		}
		if tc.count > 0 {
			require.Equal(t, strconv.Itoa(tc.first), result.Events[0].Reason)
		}
	}
}

func TestWithoutRetentionNothingIsRemoved(t *testing.T) {
	logger, _ := diskLogger(t, nil)
	old := logger.config.LogPath + "." + time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC).Format(closedLayout)
	require.NoError(t, os.WriteFile(old, []byte("{}\n"), 0600))
	require.NoError(t, logger.Log(Event{Type: EventLogin}))
	require.NoError(t, logger.Close())
	require.FileExists(t, old)
}

func TestLogRotatedWhileItIsListedIsReadOnce(t *testing.T) {
	for _, step := range []string{"before the files are listed", "after the files are listed"} {
		t.Run(step, func(t *testing.T) {
			logger, _ := diskLogger(t, func(c *Config) { c.RotationSize = 1 }) // one line in each file
			log := func(number int) {
				require.NoError(t, logger.Log(Event{Type: EventLogin, Reason: strconv.Itoa(number)}))
			}
			for i := range 3 {
				log(i)
			}
			rotated := false
			files, err := resolveLog(logger.config.LogPath)
			require.NoError(t, err)
			list := func() ([]closedFile, error) {
				listed, err := files.closed()
				if !rotated {
					rotated = true
					log(3)
					log(4)
					if step == "before the files are listed" {
						return files.closed()
					}
				}
				return listed, err
			}
			var seen []int
			require.NoError(t, files.readLog(list, func(event Event) {
				number, err := strconv.Atoi(event.Reason)
				require.NoError(t, err)
				seen = append(seen, number)
			}))
			require.Equal(t, upTo(5), seen)
			require.NoError(t, logger.Close())
		})
	}
}

// Every query sees the events 0 to n without a gap and without a repetition,
// whatever is rotated while it runs.
func TestQueryDuringRotationMissesAndRepeatsNothing(t *testing.T) {
	const events = 3000
	logger, _ := diskLogger(t, func(c *Config) { c.RotationSize, c.SyncWrites = 2500, false })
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
	logger, _ := diskLogger(t, func(c *Config) { c.LogPath = path })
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
