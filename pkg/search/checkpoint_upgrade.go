package search

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// DiscardPlaintextSearchCheckpoints removes pre-encryption text checkpoints
// under a database's search directory. Call only at open while holding the
// store lock, before any service may read or write its generations. Cached
// bytes are never promoted into authenticated files. The existing population
// owner rebuilds the missing projections from committed graph data.
func DiscardPlaintextSearchCheckpoints(base string) error {
	return filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Only visit generation and private build destinations.
			if path != base && !strings.HasPrefix(d.Name(), "g-") && !strings.HasPrefix(d.Name(), ".search-population-") {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		name := strings.TrimSuffix(strings.TrimSuffix(d.Name(), ".tmp"), ".previous")
		switch name {
		case "bm25", "bm25.v2", "vectors.meta", "vectors.meta.next":
		default:
			return nil
		}
		encrypted, err := storage.IsEncryptedSnapshot(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil || encrypted {
			return err
		}
		if name == d.Name() && strings.HasPrefix(name, "vectors.") {
			// Its prepared publication cannot be recovered without the
			// corresponding metadata. Retire the tuple through its owner.
			return removeVectorCheckpoint(filepath.Join(filepath.Dir(path), "vectors"))
		}
		return security.RemoveRootedPath(path)
	})
}
