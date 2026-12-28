package testfixture

import (
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// KeepSnapshotsDue makes every recovery snapshot published below root look two
// days older than it is until the test ends. Automatic compaction then takes a
// new snapshot for each change it finds, however small, which is what a test of
// frequent snapshots needs. The snapshots keep their order.
func KeepSnapshotsDue(t testing.TB, root string) {
	t.Helper()
	const back = 48 * time.Hour
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			// A store creates, renames and prunes these files meanwhile: what
			// one pass misses, the next one finds.
			_ = filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return nil
				}
				if matched, _ := filepath.Match("snapshot-*.json", entry.Name()); !matched {
					return nil
				}
				if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) < back {
					aged := info.ModTime().Add(-back)
					_ = os.Chtimes(path, aged, aged)
				}
				return nil
			})
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	t.Cleanup(func() { close(stop); <-done })
}
