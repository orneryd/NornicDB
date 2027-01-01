package search

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// DiscardPlaintextSearchCheckpoints removes the saved search files under a
// database's search directory that are not encrypted: those of an earlier
// version, which wrote some or all of them in the clear. The files of a vector
// tuple go together, also when only one of them is in the clear. It logs how many
// it removed. Call only at open while holding the store lock, before any service
// may read or write its generations. Cached bytes are never promoted into
// authenticated files. The existing population owner rebuilds the missing
// projections from committed graph data.
func DiscardPlaintextSearchCheckpoints(base string) error {
	removed, err := removePlaintextSearchFiles(base)
	if removed > 0 {
		logSearchPrintf("🔒 Search: removed %d saved search files under %s that were in the clear (from an earlier version), damaged at their beginning, or belong with such a file, as vectors.vec and vectors.meta do; the indexes they held are built again when they are needed", removed, base)
	}
	return err
}

func removePlaintextSearchFiles(base string) (removed int, err error) {
	err = filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != base && !savedSearchDir(d.Name()) {
				return fs.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || !savedSearchFile(filepath.Base(filepath.Dir(path)), d.Name()) {
			return nil
		}
		sealed, err := isSealedSearchFile(path)
		if errors.Is(err, os.ErrNotExist) {
			return nil // Removed with its tuple before.
		}
		if err != nil || sealed {
			return err
		}
		switch d.Name() {
		case "vectors.vec", "vectors.meta", "vectors.checkpoint", "vectors.vec.next", "vectors.meta.next":
			// Neither half of a vector tuple can be used without the other.
			// Retire it through its owner.
			tuple := filepath.Join(filepath.Dir(path), "vectors")
			for _, suffix := range vectorCheckpointSuffixes {
				if _, err := security.RootedStat(tuple + suffix); err == nil {
					removed++
				}
			}
			return removeVectorCheckpoint(tuple)
		}
		removed++
		return security.RemoveRootedPath(path)
	})
	return removed, err
}

// savedSearchDir reports whether a directory below a database's search
// directory holds saved search files: a generation, a build's private
// destination, an index bundle, or a bundle a kill left half moved.
func savedSearchDir(name string) bool {
	switch strings.TrimSuffix(name, ".previous") {
	case ivfHNSWDirName, ivfpqDirName:
		return true
	}
	for _, prefix := range []string{"g-", ".search-population-", ".tmp-", ".bak-"} {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// savedSearchFile reports whether name, in a directory of that kind, is a file
// this package writes or wrote.
func savedSearchFile(dir, name string) bool {
	if bundle := strings.TrimSuffix(dir, ".previous"); bundle == ivfHNSWDirName || bundle == ivfpqDirName ||
		strings.HasPrefix(dir, ".tmp-") || strings.HasPrefix(dir, ".bak-") {
		return true
	}
	if strings.HasPrefix(name, ".relationship-vectors-") {
		return true
	}
	switch strings.TrimSuffix(strings.TrimSuffix(name, ".tmp"), ".previous") {
	case "bm25", "bm25.v2", "bm25" + relationshipVectorsFileSuffix, "bm25.v2" + relationshipVectorsFileSuffix,
		"vectors", "vectors.gob", "vectors.vec", "vectors.vec" + rowcodes.Suffix, "vectors.meta", "vectors.checkpoint", "vectors.vec.next", "vectors.meta.next",
		"hnsw", "hnsw.gob", "build_settings", "build_settings.population", savedFileListName:
		return true
	}
	return false
}

// isSealedSearchFile reports whether the file has one of the three sealed
// forms. Whether it opens is for its reader to find out.
func isSealedSearchFile(path string) (bool, error) {
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		return false, err
	}
	defer file.Close()
	magic := make([]byte, len(vecSealedFileMagic))
	if n, err := file.ReadAt(magic, 0); n == len(magic) && string(magic) == vecSealedFileMagic {
		return true, nil
	} else if err != nil && n < len(magic) {
		// Too short for any form: a write a kill cut off, or an empty file.
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return false, err
		}
		return false, nil
	}
	if _, err := storage.SearchCheckpointID(file); err == nil {
		return true, nil
	}
	return isSealedRelationshipSnapshot(file)
}
