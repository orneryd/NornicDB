package storage

import (
	"fmt"
	"math"
	"os"
)

// PendingBytes reports the size of active and sealed journal records that a
// snapshot has not retired. It excludes Badger's independent value log and
// snapshot-covered segments retained for age or replication. The estimate
// includes buffered active records accepted by this WAL instance.
func (w *WAL) PendingBytes() (int64, error) {
	if w == nil {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return 0, fmt.Errorf("wal: read pending bytes: %w", err)
	}
	total := w.segmentBytes
	if total < 0 {
		return 0, fmt.Errorf("wal: invalid active segment byte count")
	}
	coveredThrough := max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough)
	for _, segment := range manifest.Segments {
		if segment.LastSeq <= coveredThrough {
			continue
		}
		size := segment.SizeBytes
		if size == 0 { // older manifests did not record every segment size
			path, err := resolveWALSegmentPath(w.config.Dir, segment.Path)
			if err != nil {
				return 0, err
			}
			info, err := os.Stat(path)
			if err != nil {
				return 0, fmt.Errorf("wal: stat pending segment: %w", err)
			}
			size = info.Size()
		}
		if size < 0 || size > math.MaxInt64-total {
			return 0, fmt.Errorf("wal: invalid pending segment byte count")
		}
		total += size
	}
	return total, nil
}
