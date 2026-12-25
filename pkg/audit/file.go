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
	"time"
)

const (
	// rotationRetry is the time after which a refused rename is tried again.
	rotationRetry = time.Hour

	// retentionInterval is the time between two searches for expired files.
	retentionInterval = 24 * time.Hour

	// inspectBytes bounds what is read at each end of an existing file to find
	// its first and its last line.
	inspectBytes = 1 << 20
)

// DefaultPath is the place of the audit log of a server that sets none: in the
// data directory, where the server can always write.
func DefaultPath(dataDir string) string {
	return filepath.Join(dataDir, "audit", "audit.log")
}

// fileSink writes the log to a file, rotates it and removes expired files. Only
// the owner (Logger.drain) uses it.
type fileSink struct {
	files  logFiles
	config Config
	warn   func(message string, err error)

	// The system calls that tests replace.
	move func(from, to string) error
	now  func() time.Time

	file    File // nil before the first line, and when it could not be opened again
	opened  os.FileInfo
	size    int64     // of file
	since   time.Time // time of the first line in file
	torn    bool      // file does not end at the end of a line
	written int       // lines since the last flush

	listed bool // newest is known; from then on it is kept here, and no rotation reads the folder
	newest newestClosed

	rotateAfter time.Time // no rename before this time, after a refused one
	refused     bool      // the last rename was refused, and that has been said
	expireAfter time.Time // no search for expired files before this time
}

func openLogFile(path string) (File, error) {
	return os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
}

// newFileSink opens the file once to prove that it can be written, and closes
// it again: until the first line nothing keeps the server from moving the data
// directory the log may lie in.
func newFileSink(config Config, warn func(string, error)) (*fileSink, error) {
	if config.OpenFile == nil {
		config.OpenFile = openLogFile
	}
	s := &fileSink{config: config, warn: warn, move: moveNew, now: time.Now}
	folder, _ := split(config.LogPath)
	if err := os.MkdirAll(folder, 0750); err != nil {
		return nil, fmt.Errorf("creating audit log directory: %w", err)
	}
	var err error
	if s.files, err = resolveLog(config.LogPath); err != nil {
		return nil, fmt.Errorf("opening audit log file: %w", err)
	}
	if err := s.openFile(); err != nil {
		return nil, err
	}
	if s.files.stream {
		return s, nil
	}
	err = s.file.Close()
	s.file, s.opened, s.listed = nil, nil, false
	return s, err
}

// needsClosed reports whether the closed files matter to the writer.
func (s *fileSink) needsClosed() bool {
	return s.config.RotationSize > 0 || s.config.RotationInterval > 0 || s.config.RetentionDays > 0
}

func (s *fileSink) openFile() error {
	folder := filepath.Dir(s.files.path)
	if !s.files.stream {
		if err := os.MkdirAll(folder, 0750); err != nil {
			return fmt.Errorf("creating audit log directory: %w", err)
		}
		if !s.listed && s.needsClosed() {
			newest, err := s.files.newest()
			if err != nil {
				return fmt.Errorf("listing the folder %s, which takes the right to read it and is needed to rotate the audit log and to remove expired files: %w", folder, err)
			}
			s.newest, s.listed = newest, true
		}
		if err := s.files.create(s.newest); err != nil {
			return fmt.Errorf("opening audit log file: %w", err)
		}
	}
	file, err := s.config.OpenFile(s.files.path)
	if err != nil {
		return fmt.Errorf("opening audit log file: %w", err)
	}
	info, err := file.Stat()
	if err != nil {
		return fmt.Errorf("opening audit log file: %w", errors.Join(err, file.Close()))
	}
	s.file, s.opened, s.size, s.torn = file, info, 0, false
	if s.files.stream {
		return nil
	}
	s.size = info.Size()
	if s.size > 0 {
		s.since, _, s.torn = inspectLog(s.files.path, info)
	} else if s.config.SyncWrites {
		// The name of a new file, and of the one it replaces, must be durable too.
		if err := syncDir(folder); err != nil {
			s.warn("the directory of the audit log could not be flushed", err)
		}
	}
	return nil
}

// inspectLog returns when the first and the last line of an existing file were
// logged, and whether the last one is incomplete. For a time that no line tells
// it returns that of the file's last change.
func inspectLog(path string, info os.FileInfo) (since, until time.Time, torn bool) {
	since, until, torn = info.ModTime(), info.ModTime(), true
	file, err := os.Open(path)
	if err != nil {
		return since, until, torn
	}
	defer file.Close()
	if line, _ := bufio.NewReader(io.LimitReader(file, inspectBytes)).ReadBytes('\n'); true {
		since = lineTime(line, since)
	}
	end := make([]byte, min(info.Size(), inspectBytes))
	if _, err := file.ReadAt(end, info.Size()-int64(len(end))); err != nil {
		return since, until, torn
	}
	torn = end[len(end)-1] != '\n'
	for whole := bytes.LastIndexByte(end, '\n'); whole >= 0; whole = bytes.LastIndexByte(end[:whole], '\n') {
		if at := lineTime(end[bytes.LastIndexByte(end[:whole], '\n')+1:whole], time.Time{}); !at.IsZero() {
			return since, at, torn
		}
	}
	return since, until, torn
}

// lineTime returns the time of the event in line, or other if there is none.
func lineTime(line []byte, other time.Time) time.Time {
	var event struct {
		Timestamp time.Time `json:"timestamp"`
	}
	if json.Unmarshal(line, &event) != nil || event.Timestamp.IsZero() {
		return other
	}
	return event.Timestamp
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

// follow closes the open file if it is not the log's current file any more,
// because another program has moved, replaced or removed it; write opens the
// current one. The lines up to here stay in the file they are in.
func (s *fileSink) follow() (lost int, err error) {
	if s.file == nil || s.files.stream {
		return 0, nil
	}
	now, ours, statErr := s.files.isCurrent(s.opened)
	if statErr != nil {
		return 0, nil // no proof that it is not
	}
	if ours {
		// A collector may have emptied the file.
		s.size = now.Size()
		return 0, nil
	}
	s.warn("the audit log goes on in a new file, because the old one was moved, replaced or removed", errors.New("its path no longer leads to the open file"))
	return s.close()
}

// write appends whole lines, in as many files as RotationSize and
// RotationInterval ask for.
func (s *fileSink) write(lines []byte) (lost int, err error) {
	lost, err = s.follow()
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
		if s.torn {
			// End the torn line, so that only this one cannot be read.
			if _, writeErr := s.file.Write([]byte{'\n'}); writeErr != nil {
				return lost + countLines(lines), errors.Join(err, fmt.Errorf("writing audit event: %w", writeErr))
			}
			s.size, s.torn = s.size+1, false
		}
		if s.size == 0 {
			s.since = lineTime(lines[:bytes.IndexByte(lines, '\n')], now)
		}
		part := s.fitting(lines, now)
		n, writeErr := s.file.Write(part)
		whole := countLines(part[:n])
		s.size += int64(n)
		if s.config.SyncWrites && !s.files.stream {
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
	if s.files.stream || s.size == 0 || now.Before(s.rotateAfter) {
		return false
	}
	if s.config.RotationInterval > 0 && now.Sub(s.since) >= s.config.RotationInterval {
		return true
	}
	next := int64(bytes.IndexByte(lines, '\n') + 1)
	return s.config.RotationSize > 0 && s.size+next > s.config.RotationSize
}

// fitting returns the whole lines that the file still takes, at least one.
func (s *fileSink) fitting(lines []byte, now time.Time) []byte {
	if s.files.stream || s.config.RotationSize <= 0 || now.Before(s.rotateAfter) {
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

// rotate closes the file and gives it the name of a closed one; write opens the
// next one. The file is closed first because Windows does not rename an open
// one. If the name is refused, the log goes on in the same file.
func (s *fileSink) rotate(now time.Time) (lost int, err error) {
	lost, err = s.close()
	newest, closeErr := s.files.closeCurrent(s.opened, s.newest, s.move)
	if closeErr != nil {
		s.rotateAfter = now.Add(rotationRetry)
		if !s.refused {
			s.warn("the audit log could not be rotated and goes on in the same file; it is tried again every hour, without another message", closeErr)
		}
		s.refused = true
		return lost, err
	}
	s.newest, s.refused = newest, false
	return lost, err
}

// expire removes the closed files whose last line is older than RetentionDays.
func (s *fileSink) expire(now time.Time) {
	if s.files.stream || s.config.RetentionDays <= 0 || now.Before(s.expireAfter) {
		return
	}
	s.expireAfter = now.Add(retentionInterval)
	closed, err := s.files.closed()
	limit := now.AddDate(0, 0, -s.config.RetentionDays)
	for _, file := range closed {
		if file.until.Before(limit) {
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

// readLog visits every event of a log, closed files first. list is l.closed; a
// test rotates the log while it is listed.
func (l logFiles) readLog(list func() ([]closedFile, error), visit func(Event)) error {
	current, closed, err := l.open(list)
	if err != nil {
		return fmt.Errorf("opening audit log: %w", err)
	}
	if current != nil {
		defer current.Close()
	}
	for _, listed := range closed {
		file, err := os.Open(listed.path)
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

// open returns the current file, nil if there is none, and the files closed
// before it. If the log was rotated while the files were listed, it looks again,
// so a rotation neither hides events nor shows them twice.
func (l logFiles) open(list func() ([]closedFile, error)) (current *os.File, closed []closedFile, err error) {
	for {
		var info os.FileInfo
		current, err = os.Open(l.path)
		if err == nil {
			info, err = current.Stat()
		} else if os.IsNotExist(err) {
			current, err = nil, nil
		}
		same := false
		if err == nil {
			closed, err = list()
		}
		if err == nil {
			_, same, err = l.isCurrent(info)
		}
		if err == nil && same {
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
