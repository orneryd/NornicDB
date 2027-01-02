package storage

import (
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	// startStepQuiet is how long a step of a start may take without a line in the log.
	startStepQuiet = time.Second
	// startStepEvery is the time between two lines while it goes on.
	startStepEvery = 10 * time.Second
)

// StartStep tells an operator that a long step of opening a store is under way, and how far
// it is, if the step can say so. One that ends within a second leaves no line.
type StartStep struct {
	log      *slog.Logger
	name     string
	size     []any
	progress func() []any
	began    time.Time

	mu    sync.Mutex
	timer *time.Timer
	told  bool
	ended bool
}

// BeginStartStep begins a step. size says how much there is to do, as attributes of its
// first line; progress, which may be nil, says how far it is, as those of the later ones.
// It is called while the step runs.
func BeginStartStep(log *slog.Logger, name string, progress func() []any, size ...any) *StartStep {
	s := &StartStep{log: log, name: name, size: size, progress: progress, began: time.Now()}
	if log == nil {
		return s
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.timer = time.AfterFunc(startStepQuiet, s.tell)
	return s
}

func (s *StartStep) tell() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	if !s.told {
		s.told = true
		s.log.Info("start: "+s.name, s.size...)
	} else {
		attributes := []any{"for_seconds", int(time.Since(s.began).Seconds())}
		if s.progress != nil {
			attributes = append(attributes, s.progress()...)
		}
		s.log.Info("start: still "+s.name, attributes...)
	}
	s.timer.Reset(startStepEvery)
}

// End ends the step, whether it has succeeded or not: an error is told by whoever gets it.
func (s *StartStep) End() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return
	}
	s.ended = true
	if s.timer != nil {
		s.timer.Stop()
	}
	if s.told {
		s.log.Info("start: ended "+s.name, "seconds", time.Since(s.began).Round(10*time.Millisecond).Seconds())
	}
}

// storeFileSize describes the files of a folder with one of these endings, for the size of
// a step. What cannot be read is left out: the step itself reports it.
func storeFileSize(dir string, endings ...string) []any {
	files, size := filesWithEnding(dir, endings...)
	return []any{"store", dir, "files", files, "megabytes", size >> 20}
}

// walFolderSize describes the files of a journal.
func walFolderSize(dir string) []any {
	files, size := filesWithEnding(dir, ".log")
	finished, finishedSize := filesWithEnding(walSegmentsDir(dir), ".wal")
	return []any{"journal", dir, "files", files + finished, "megabytes", (size + finishedSize) >> 20}
}

func filesWithEnding(dir string, endings ...string) (files int, size int64) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, 0
	}
	for _, entry := range entries {
		for _, ending := range endings {
			if filepath.Ext(entry.Name()) != ending {
				continue
			}
			if info, err := entry.Info(); err == nil {
				files, size = files+1, size+info.Size()
			}
		}
	}
	return files, size
}
