package audit

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const (
	// rotatedLayout is the UTC time that follows the log's name and a dot in
	// the name of a closed file. Its width is fixed, so names sort by time.
	rotatedLayout = "20060102T150405.000000000Z"

	// rotationRetry is the time after which a refused rename is tried again.
	rotationRetry = time.Hour

	// retentionInterval is the time between two searches for expired files.
	retentionInterval = 24 * time.Hour
)

// DefaultPath is the place of the audit log of a server that sets none: in the
// data directory, where the server can always write.
func DefaultPath(dataDir string) string {
	return filepath.Join(dataDir, "audit", "audit.log")
}

// logFile is what the sink needs of its open file.
type logFile interface {
	io.Writer
	Stat() (os.FileInfo, error)
	Sync() error
	Close() error
}

// fileSink writes the log to a file, rotates it and removes expired files. Only
// the owner (Logger.drain) uses it.
type fileSink struct {
	path   string
	config Config
	warn   func(message string, err error)

	// The system calls that tests hold or fail.
	open   func(path string) (logFile, error)
	rename func(from, to string) error
	now    func() time.Time

	file    logFile   // nil before the first line, and when it could not be opened again
	stream  bool      // not a regular file: neither flushed nor rotated
	size    int64     // of file
	since   time.Time // time of the first line in file
	torn    bool      // file does not end at the end of a line
	written int       // lines since the last flush

	lastRotated time.Time // the latest time in the name of a closed file
	rotateAfter time.Time // no rename before this time, after a refused one
	expireAfter time.Time // no search for expired files before this time
}

func openLogFile(path string) (logFile, error) {
	return os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0640)
}

// newFileSink opens the file once to prove that it can be written, and closes
// it again: until the first line nothing keeps the server from moving the data
// directory the log may lie in.
func newFileSink(config Config, warn func(string, error)) (*fileSink, error) {
	s := &fileSink{path: config.LogPath, config: config, warn: warn, open: openLogFile, rename: os.Rename, now: time.Now}
	if err := s.openFile(); err != nil {
		return nil, err
	}
	s.path = resolveLogPath(s.path)
	if s.stream {
		return s, nil
	}
	err := s.file.Close()
	s.file = nil
	return s, err
}

// resolveLogPath follows a link to the real file, so a closed file stays beside
// it. A path that cannot be resolved, as that of a stream, is used as it is.
func resolveLogPath(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	return path
}

func (s *fileSink) openFile() error {
	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("creating audit log directory: %w", err)
	}
	file, err := s.open(s.path)
	if err != nil {
		return fmt.Errorf("opening audit log file: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("opening audit log file: %w", errors.Join(err, file.Close()))
	}
	s.file, s.stream, s.size, s.since, s.torn = file, !info.Mode().IsRegular(), 0, time.Time{}, false
	if s.stream {
		return nil
	}
	s.size = info.Size()
	if s.size > 0 {
		s.since, s.torn = inspectLog(s.path, info)
	} else if s.config.SyncWrites {
		// The name of a new file, and of the one it replaces, must be durable too.
		if err := syncDir(dir); err != nil {
			s.warn("the directory of the audit log could not be flushed", err)
		}
	}
	return nil
}

// inspectLog returns when the first line of an existing file was logged, else
// the file's own time, and whether its last line is incomplete.
func inspectLog(path string, info os.FileInfo) (since time.Time, torn bool) {
	since, torn = info.ModTime(), true
	file, err := os.Open(path)
	if err != nil {
		return since, torn
	}
	defer file.Close()
	var last [1]byte
	if _, err := file.ReadAt(last[:], info.Size()-1); err == nil {
		torn = last[0] != '\n'
	}
	var first struct {
		Timestamp time.Time `json:"timestamp"`
	}
	line, _ := bufio.NewReader(file).ReadBytes('\n')
	if json.Unmarshal(line, &first) == nil && !first.Timestamp.IsZero() {
		since = first.Timestamp
	}
	return since, torn
}

// syncDir makes the names in a directory durable. Windows has no such call and
// keeps names durable itself.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	file, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close())
}

// write appends whole lines, in as many files as RotationSize and
// RotationInterval ask for.
func (s *fileSink) write(lines []byte) (lost int, err error) {
	for len(lines) > 0 {
		if s.file == nil {
			if openErr := s.openFile(); openErr != nil {
				return lost + countLines(lines), errors.Join(err, openErr)
			}
		}
		now := s.now()
		s.expire(now)
		if s.full(lines, now) {
			unflushed, rotateErr := s.rotate(now)
			lost, err = lost+unflushed, errors.Join(err, rotateErr)
			continue
		}
		part := s.fitting(lines, now)
		if s.torn {
			// End the torn line, so that only this one cannot be read.
			if _, writeErr := s.file.Write([]byte{'\n'}); writeErr != nil {
				return lost + countLines(lines), errors.Join(err, fmt.Errorf("writing audit event: %w", writeErr))
			}
			s.size, s.torn = s.size+1, false
		}
		if s.size == 0 {
			s.since = now
		}
		n, writeErr := s.file.Write(part)
		whole := countLines(part[:n])
		s.size += int64(n)
		if s.config.SyncWrites && !s.stream {
			s.written += whole
		}
		if writeErr != nil {
			s.torn = n > 0 && part[n-1] != '\n'
			return lost + countLines(lines) - whole, errors.Join(err, fmt.Errorf("writing audit event: %w", writeErr))
		}
		lines = lines[len(part):]
	}
	return lost, err
}

// full reports whether the file has to be closed before the next line.
func (s *fileSink) full(lines []byte, now time.Time) bool {
	if s.stream || s.size == 0 || now.Before(s.rotateAfter) {
		return false
	}
	if s.config.RotationInterval > 0 && now.Sub(s.since) >= s.config.RotationInterval {
		return true
	}
	next := int64(bytes.IndexByte(lines, '\n') + 1)
	if s.config.RotationSize <= 0 || s.size+next <= s.config.RotationSize {
		return false
	}
	// A collector may have emptied the file in the meantime.
	if info, err := s.file.Stat(); err == nil {
		s.size = info.Size()
	}
	return s.size > 0 && s.size+next > s.config.RotationSize
}

// fitting returns the whole lines that the file still takes, at least one.
func (s *fileSink) fitting(lines []byte, now time.Time) []byte {
	if s.stream || s.config.RotationSize <= 0 || now.Before(s.rotateAfter) {
		return lines
	}
	room := s.config.RotationSize - s.size
	if int64(len(lines)) <= room {
		return lines
	}
	end := bytes.IndexByte(lines, '\n') + 1
	if room > int64(end) {
		end = bytes.LastIndexByte(lines[:room], '\n') + 1
	}
	return lines[:end]
}

// rotate closes the file and gives it the name of this moment; write opens the
// next one. The file is closed first because Windows does not rename an open
// one. If the name is refused, the log goes on in the same file.
func (s *fileSink) rotate(now time.Time) (lost int, err error) {
	lost, err = s.close()
	name, renameErr := s.nextRotatedPath(now)
	if renameErr == nil {
		renameErr = s.rename(s.path, name)
	}
	if renameErr != nil {
		s.rotateAfter = now.Add(rotationRetry)
		s.warn("the audit log could not be rotated and goes on in the same file", renameErr)
	}
	return lost, err
}

// nextRotatedPath returns a name that no file has and that sorts after all
// closed files, also when the clock was set back.
func (s *fileSink) nextRotatedPath(now time.Time) (string, error) {
	if s.lastRotated.IsZero() {
		closed, err := rotatedFiles(s.path)
		if err != nil {
			return "", err
		}
		if len(closed) > 0 {
			s.lastRotated = closed[len(closed)-1].rotated
		}
	}
	if !now.After(s.lastRotated) {
		now = s.lastRotated.Add(time.Nanosecond)
	}
	s.lastRotated = now
	return s.path + "." + now.UTC().Format(rotatedLayout), nil
}

// expire removes the closed files whose last line is older than RetentionDays.
func (s *fileSink) expire(now time.Time) {
	if s.stream || s.config.RetentionDays <= 0 || now.Before(s.expireAfter) {
		return
	}
	s.expireAfter = now.Add(retentionInterval)
	closed, err := rotatedFiles(s.path)
	limit := now.AddDate(0, 0, -s.config.RetentionDays)
	for _, file := range closed {
		// The time in the name is that of the rotation, never before the last line.
		if file.rotated.Before(limit) {
			err = errors.Join(err, os.Remove(file.path))
		}
	}
	if err != nil {
		s.warn("expired audit log files could not be removed", err)
	}
}

func (s *fileSink) unflushed() bool { return s.written > 0 }

func (s *fileSink) flush() (lost int, err error) {
	if s.written == 0 {
		return 0, nil
	}
	written := s.written
	s.written = 0
	if err := s.file.Sync(); err != nil {
		return written, fmt.Errorf("syncing audit log: %w", err)
	}
	return 0, nil
}

func (s *fileSink) close() (lost int, err error) {
	if s.file == nil {
		return 0, nil
	}
	lost, err = s.flush()
	err = errors.Join(err, s.file.Close())
	s.file = nil
	return lost, err
}

// rotatedFile is a closed file of a log.
type rotatedFile struct {
	path    string
	rotated time.Time
}

// rotatedFiles returns the closed files of the log at path, oldest first. Other
// files, also those a collector has renamed, are not part of the log.
func rotatedFiles(path string) ([]rotatedFile, error) {
	dir, base := filepath.Split(path)
	if dir == "" {
		dir = "."
	}
	entries, err := os.ReadDir(dir) // sorted by name, and so by time
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var files []rotatedFile
	for _, entry := range entries {
		suffix, found := strings.CutPrefix(entry.Name(), base+".")
		if !found || !entry.Type().IsRegular() {
			continue
		}
		rotated, err := time.Parse(rotatedLayout, suffix)
		if err != nil || rotated.Format(rotatedLayout) != suffix {
			continue
		}
		files = append(files, rotatedFile{path: filepath.Join(dir, entry.Name()), rotated: rotated})
	}
	return files, nil
}

// readLog visits every event of the log at path, closed files first.
func readLog(path string, visit func(Event)) error {
	current, closed, err := openLog(resolveLogPath(path))
	if err != nil {
		return fmt.Errorf("opening audit log: %w", err)
	}
	if current != nil {
		defer current.Close()
	}
	for _, rotated := range closed {
		file, err := os.Open(rotated.path)
		if os.IsNotExist(err) {
			continue // expired since it was listed
		}
		if err != nil {
			return fmt.Errorf("opening audit log: %w", err)
		}
		if err := errors.Join(readEvents(file, visit), file.Close()); err != nil {
			return fmt.Errorf("reading audit log: %w", err)
		}
	}
	if current != nil {
		if err := readEvents(current, visit); err != nil {
			return fmt.Errorf("reading audit log: %w", err)
		}
	}
	return nil
}

// openLog returns the current file, nil if there is none, and the files closed
// before it. If the log was rotated while the files were listed, it looks
// again, so a rotation neither hides events nor shows them twice.
func openLog(path string) (current *os.File, closed []rotatedFile, err error) {
	for {
		current, err = os.Open(path)
		if err != nil && !os.IsNotExist(err) {
			return nil, nil, err
		}
		closed, err = rotatedFiles(path)
		if err == nil && isCurrent(path, current) {
			return current, closed, nil
		}
		if current != nil {
			err = errors.Join(err, current.Close())
		}
		if err != nil {
			return nil, nil, err
		}
	}
}

// isCurrent reports whether path still names file, or still nothing if file is nil.
func isCurrent(path string, file *os.File) bool {
	now, err := os.Stat(path)
	if file == nil || err != nil {
		return file == nil && os.IsNotExist(err)
	}
	opened, err := file.Stat()
	return err == nil && os.SameFile(now, opened)
}

// readEvents visits the event of every line. A malformed line, such as one that
// a full disk or a power cut has torn, is skipped.
func readEvents(file io.Reader, visit func(Event)) error {
	lines := bufio.NewReader(file)
	for {
		line, err := lines.ReadBytes('\n')
		var event Event
		if len(bytes.TrimSpace(line)) > 0 && json.Unmarshal(line, &event) == nil {
			visit(event)
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
	}
}
