package audit

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// closedLayout is the UTC time that follows the log's name and a dot in the name
// of a closed file. Its width is fixed, so names sort by time.
const closedLayout = "20060102T150405.000000000Z"

// logFiles is the one owner of the question which files belong to a log. The
// writer, the readers, the retention and the choice of the default place get it
// from resolveLog and use no other path.
//
// The current file is at path. The closed files lie beside it and have its name
// and the time of their last line.
type logFiles struct {
	path   string // absolute and without links, or a stream as it was configured
	stream bool   // not a regular file, for example /dev/stdout
}

// resolveLog finds the log that configured leads to, as the system does when it
// opens the path: links are followed in the order of the path, so nothing is
// shortened before (a/link/../b is beside the target of link). The folder must
// exist, the file need not.
func resolveLog(configured string) (logFiles, error) {
	if info, err := os.Stat(configured); err == nil && !info.Mode().IsRegular() {
		return logFiles{configured, true}, nil
	}
	path := configured
	for range 40 { // more links than any system follows are a loop
		folder, name := split(path)
		if name == "" || name == "." || name == ".." {
			return logFiles{}, fmt.Errorf("%s is not the path of a file: %w", configured, fs.ErrInvalid)
		}
		folder, err := filepath.EvalSymlinks(folder)
		if err != nil {
			return logFiles{}, err
		}
		if folder, err = filepath.Abs(folder); err != nil {
			return logFiles{}, err
		}
		target, err := os.Readlink(filepath.Join(folder, name))
		if err != nil { // not a link, or nothing there
			return logFiles{path: filepath.Join(folder, name)}, nil
		}
		if path = target; !filepath.IsAbs(target) {
			path = folder + string(filepath.Separator) + target
		}
	}
	return logFiles{}, fmt.Errorf("%s: too many links: %w", configured, fs.ErrInvalid)
}

// split separates the folder from the name without shortening the folder.
func split(path string) (folder, name string) {
	if folder, name = filepath.Split(path); folder == "" {
		folder = "."
	}
	return folder, name
}

// closedFile is a closed file of a log.
type closedFile struct {
	path  string
	until time.Time // of its last line
}

// isCurrent reports whether the file that opened describes is still at the log's
// path. now is the file that is there, nil if there is none.
func (l logFiles) isCurrent(opened os.FileInfo) (now os.FileInfo, same bool, err error) {
	now, err = os.Stat(l.path)
	if os.IsNotExist(err) {
		return nil, opened == nil, nil
	}
	if err != nil {
		return nil, false, err
	}
	return now, opened != nil && os.SameFile(now, opened), nil
}

// closed returns the closed files, oldest first. Other files, also those that
// another program has renamed or compressed, are not part of the log.
func (l logFiles) closed() ([]closedFile, error) {
	if l.stream {
		return nil, nil
	}
	folder, name := filepath.Split(l.path)
	entries, err := os.ReadDir(folder) // sorted by name, and so by time
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var files []closedFile
	for _, entry := range entries {
		suffix, found := strings.CutPrefix(entry.Name(), name+".")
		if !found || !entry.Type().IsRegular() {
			continue
		}
		until, err := time.Parse(closedLayout, suffix)
		if err != nil || until.Format(closedLayout) != suffix {
			continue
		}
		files = append(files, closedFile{path: filepath.Join(folder, entry.Name()), until: until})
	}
	return files, nil
}

// newestClosed is what the next closed file and the next current one depend on.
type newestClosed struct {
	until time.Time   // the next name is later
	info  os.FileInfo // the next current file gets its access rights; nil if there is none
}

func (l logFiles) newest() (newestClosed, error) {
	closed, err := l.closed()
	if err != nil || len(closed) == 0 {
		return newestClosed{}, err
	}
	last := closed[len(closed)-1]
	info, err := os.Lstat(last.path)
	return newestClosed{last.until, info}, err
}

// create makes sure that there is a current file. A new one is empty and gets the
// access rights of the newest closed file, so that nobody gains or loses access.
func (l logFiles) create(newest newestClosed) error {
	if info, _, err := l.isCurrent(nil); err != nil || info != nil {
		return err
	}
	mode := os.FileMode(0640)
	if newest.info != nil {
		mode = newest.info.Mode().Perm()
	}
	file, err := os.OpenFile(l.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if newest.info != nil {
		// Creation takes the process's mask off the mode. A process that may
		// not give a file away keeps it.
		err = file.Chmod(mode)
		_ = chownLike(l.path, newest.info)
	}
	return errors.Join(err, file.Close())
}

// closeCurrent gives the current file, which this log has just closed and opened
// describes, the name of a closed file. The name has the time of the file's last
// line and is later than all others, also when the clock was set back. The move is
// one step that never replaces a file, so a closed file is complete as soon as it
// can be seen, and from then on it belongs to whoever takes it.
func (l logFiles) closeCurrent(opened os.FileInfo, newest newestClosed, move func(from, to string) error) (newestClosed, error) {
	now, ours, err := l.isCurrent(opened)
	if err != nil || !ours {
		return newest, err
	}
	_, until, _ := inspectLog(l.path, now)
	if !until.After(newest.until) {
		until = newest.until.Add(time.Nanosecond)
	}
	for ; ; until = until.Add(time.Nanosecond) {
		name := l.path + "." + until.UTC().Format(closedLayout)
		err := move(l.path, name)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return newest, err
		}
		return newestClosed{until, now}, nil
	}
}

// Exists reports whether the audit log at path has any file, current or closed. A
// folder that cannot be listed may have closed ones.
func Exists(path string) bool {
	files, err := resolveLog(path)
	if err != nil || files.stream {
		return false
	}
	if info, _, err := files.isCurrent(nil); err == nil && info != nil {
		return true
	}
	closed, err := files.closed()
	return err != nil || len(closed) > 0
}

// Writable reports whether the audit log at path can be opened for writing. It
// does not say whether its folder can be listed, which NewLogger may need, too.
func Writable(path string) bool {
	sink, err := newFileSink(Config{LogPath: path}, func(string, error) {})
	if err == nil {
		_, err = sink.close() // a stream is still open
	}
	return err == nil
}
