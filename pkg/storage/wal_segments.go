package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const walManifestVersion = 1

// WALSegment describes a sealed WAL segment stored on disk.
type WALSegment struct {
	FirstSeq  uint64    `json:"first_seq"`
	LastSeq   uint64    `json:"last_seq"`
	SizeBytes int64     `json:"size_bytes"`
	CreatedAt time.Time `json:"created_at"`
	Path      string    `json:"path"`
	// Records is how many records the file holds, as its writer counted them. The
	// numbers cannot tell: after a full disk one can be left out in a healthy
	// file. Whatever rewrites the file leaves it as it is, so a record lost there
	// is noticed as well. Zero: a version that did not count has listed the file.
	Records int64 `json:"records,omitempty"`

	unlisted bool // found by its name: nobody has said how long it was
}

// WALManifest indexes all sealed WAL segments.
type WALManifest struct {
	Version  int          `json:"version"`
	Segments []WALSegment `json:"segments"`
	// RetiredThrough prevents snapshot-covered segment files left behind by
	// a crash from being rediscovered and preserves sequence monotonicity.
	RetiredThrough uint64 `json:"retired_through,omitempty"`
	// SnapshotCoveredThrough records a successful snapshot boundary even when
	// sealed segments remain on disk for retention. A start replays only what is
	// behind it: the store was synced at that cut. The files before it are
	// history for their own readers.
	SnapshotCoveredThrough uint64 `json:"snapshot_covered_through,omitempty"`
	// ManagedVectorSnapshotSequence and Name identify a completed recovery
	// snapshot whose managed vectors can serve as predecessors for later WAL
	// references. They are cleared whenever a newer snapshot retires records;
	// older manifests simply lack this optional proof.
	ManagedVectorSnapshotSequence uint64 `json:"managed_vector_snapshot_sequence,omitempty"`
	ManagedVectorSnapshotName     string `json:"managed_vector_snapshot_name,omitempty"`
}

func walSegmentsDir(walDir string) string {
	return filepath.Join(walDir, "segments")
}

func walManifestPath(walDir string) string {
	return filepath.Join(walSegmentsDir(walDir), "manifest.json")
}

func walActivePath(walDir string) string {
	return filepath.Join(walDir, "wal.log")
}

type walManifestAccess uint8

const (
	walReadManifest walManifestAccess = iota
	walPublishManifest
)

// syncWALManifest makes sure that the manifest as it is now, and its name, are on
// the disk.
func syncWALManifest(walDir string) error {
	file, err := os.OpenFile(walManifestPath(walDir), os.O_RDWR, 0)
	if err != nil {
		return err
	}
	return errors.Join(file.Sync(), file.Close(), syncDir(walSegmentsDir(walDir)))
}

// walManifestChecksum begins the last line of the manifest. A start and a rebuild
// leave out every record up to the numbers in the document, and one wrong digit
// there would be a lost write that nobody notices. The checksum covers all bytes
// before this line. A manifest without it comes from v1.5.6 or older, and those
// versions ignore the line and write their own manifest without it.
const walManifestChecksum = ",\n  \"checksum\": "

func sealWALManifest(document []byte) []byte {
	document = bytes.TrimSuffix(document, []byte("\n}\n"))
	sum := crc32Checksum(document)
	return fmt.Appendf(document, "%s%d\n}\n", walManifestChecksum, sum)
}

func checkWALManifest(path string, document []byte) error {
	at := bytes.LastIndex(document, []byte(walManifestChecksum))
	if at < 0 {
		return nil
	}
	var sum uint32
	if _, err := fmt.Sscanf(string(document[at+len(walManifestChecksum):]), "%d", &sum); err != nil || sum != crc32Checksum(document[:at]) {
		return fmt.Errorf("%w: the checksum of %s does not match", ErrWALCorrupted, path)
	}
	return nil
}

// accessWALManifest owns the manifest document, version and filesystem lifecycle.
// Reads recover only an unlisted tail. Publications atomically replace a synced
// temporary file.
func accessWALManifest(walDir string, access walManifestAccess, manifest *WALManifest) (*WALManifest, error) {
	path := walManifestPath(walDir)
	switch access {
	case walReadManifest:
		manifest = &WALManifest{}
		document, err := os.ReadFile(path)
		if err == nil {
			if err := checkWALManifest(path, document); err != nil {
				return nil, err
			}
			if err := json.NewDecoder(bytes.NewReader(document)).Decode(manifest); err != nil {
				return nil, fmt.Errorf("wal: read %s: %w", path, err)
			}
		} else if !os.IsNotExist(err) {
			return nil, err
		}
	case walPublishManifest:
		if manifest == nil {
			return nil, fmt.Errorf("wal: manifest is nil")
		}
	default:
		return nil, fmt.Errorf("wal: invalid manifest access: %d", access)
	}
	if manifest.Version == 0 {
		manifest.Version = walManifestVersion
	}
	if access == walReadManifest {
		// A rotation renames the active file before publishing its manifest. A
		// crash in that interval leaves an unlisted newest segment on disk. Merge
		// only an unlisted tail: older unlisted files can be leftovers from
		// compaction and must not resurrect an intentionally retired segment.
		listed := make(map[string]bool, len(manifest.Segments))
		last := manifest.RetiredThrough
		for i, segment := range manifest.Segments {
			listed[segment.Path] = true
			// The name of a file has its range too. The order of the files, and
			// whether one is still needed, must not hang on a number in a manifest
			// from a version that wrote no checksum. Of two last numbers the higher
			// one counts: none is ever given to another record.
			start, end, ok := parseSegmentFilename(segment.Path)
			end = max(end, segment.LastSeq)
			if ok {
				manifest.Segments[i].FirstSeq, manifest.Segments[i].LastSeq = start, end
			}
			if end > last {
				last = end
			}
		}
		scanned, err := scanSegmentsFromDir(walDir)
		if err != nil {
			return nil, err
		}
		for _, segment := range scanned {
			if listed[segment.Path] {
				continue
			}
			if segment.LastSeq <= manifest.RetiredThrough {
				continue
			}
			if segment.FirstSeq > last {
				manifest.Segments = append(manifest.Segments, segment)
				last = segment.LastSeq
			} else if segment.LastSeq > last {
				return nil, fmt.Errorf("wal: unlisted segment %q overlaps the manifest %s", segment.Path, path)
			}
		}
		sort.Slice(manifest.Segments, func(i, j int) bool {
			return manifest.Segments[i].FirstSeq < manifest.Segments[j].FirstSeq
		})
		return manifest, nil
	}
	segmentDir := walSegmentsDir(walDir)
	if err := os.MkdirAll(segmentDir, 0755); err != nil {
		return nil, err
	}
	document, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	tmpPath := path + ".tmp"
	file, err := os.Create(tmpPath)
	if err != nil {
		return nil, err
	}
	if _, err := file.Write(sealWALManifest(append(document, '\n'))); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return nil, err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		os.Remove(tmpPath)
		return nil, err
	}
	if err := file.Close(); err != nil {
		os.Remove(tmpPath)
		return nil, err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		os.Remove(tmpPath)
		return nil, err
	}
	// The manifest is visible now. It is returned with an error if it is not
	// known to survive a power loss: the caller can only go forward from here.
	return manifest, syncDir(segmentDir)
}

func scanSegmentsFromDir(walDir string) ([]WALSegment, error) {
	segmentDir := walSegmentsDir(walDir)
	entries, err := os.ReadDir(segmentDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}

	var segments []WALSegment
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		firstSeq, lastSeq, ok := parseSegmentFilename(entry.Name())
		if !ok {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, fmt.Errorf("wal: inspect segment %q: %w", entry.Name(), err)
		}
		segments = append(segments, WALSegment{
			FirstSeq:  firstSeq,
			LastSeq:   lastSeq,
			SizeBytes: info.Size(),
			CreatedAt: info.ModTime(),
			Path:      entry.Name(),
			unlisted:  true,
		})
	}

	sort.Slice(segments, func(i, j int) bool {
		return segments[i].FirstSeq < segments[j].FirstSeq
	})
	return segments, nil
}

func parseSegmentFilename(name string) (uint64, uint64, bool) {
	var first, last uint64
	if _, err := fmt.Sscanf(name, "seg-%d-%d.wal", &first, &last); err != nil {
		return 0, 0, false
	}
	return first, last, true
}

func resolveWALSegmentPath(walDir, segmentName string) (string, error) {
	if segmentName == "" {
		return "", fmt.Errorf("wal: empty segment path in manifest.json")
	}
	if filepath.IsAbs(segmentName) {
		return "", fmt.Errorf("wal: invalid absolute segment path in manifest.json: %q", segmentName)
	}

	cleanName := filepath.Clean(segmentName)
	if cleanName == "." || cleanName == ".." {
		return "", fmt.Errorf("wal: invalid segment path in manifest.json: %q", segmentName)
	}
	// Segments are single files directly under the segments dir; disallow nested paths.
	if filepath.Base(cleanName) != cleanName || strings.Contains(cleanName, string(filepath.Separator)) {
		return "", fmt.Errorf("wal: invalid segment path in manifest.json: %q", segmentName)
	}
	if _, _, ok := parseSegmentFilename(cleanName); !ok {
		return "", fmt.Errorf("wal: invalid segment filename in manifest.json: %q", segmentName)
	}

	segmentDir := walSegmentsDir(walDir)
	segmentPath := filepath.Join(segmentDir, cleanName)
	rel, err := filepath.Rel(segmentDir, segmentPath)
	if err != nil {
		return "", fmt.Errorf("wal: resolve segment path %q: %w", segmentName, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("wal: segment path escapes segments directory: %q", segmentName)
	}
	return segmentPath, nil
}

// ReadWALEntriesFromDir reads WAL entries across all segments and the active WAL file.
func ReadWALEntriesFromDir(ctx context.Context, walDir string) ([]WALEntry, error) {
	return readWALEntriesFromDir(ctx, walDir, 0, walFrameReader{})
}

// readWALEntriesFromDir reads the entries after afterSeq, or all with zero, from
// the retained segments and the active file of one journal directory in
// frameReader's format.
func readWALEntriesFromDir(ctx context.Context, walDir string, afterSeq uint64, frameReader walFrameReader) ([]WALEntry, error) {
	info, err := os.Stat(walDir)
	if err != nil && !os.IsNotExist(err) {
		return nil, err
	}
	if err == nil && !info.IsDir() {
		return nil, fmt.Errorf("WAL path %q is not a directory", walDir)
	}
	manifest, err := accessWALManifest(walDir, walReadManifest, nil)
	if err != nil {
		return nil, err
	}

	var entries []WALEntry
	if err := visitWALFiles(ctx, walDir, manifest, afterSeq, walPayloadRetained, frameReader, func(entry WALEntry) error {
		if afterSeq == 0 || entry.Sequence > afterSeq {
			entries = append(entries, entry)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return entries, nil
}

// VisitWALEntriesAfterFromDir visits WAL entries after the given sequence in
// segment order without retaining the complete WAL in memory.
func VisitWALEntriesAfterFromDir(ctx context.Context, walDir string, afterSeq uint64, visit func(WALEntry) error) error {
	return visitWALEntriesAfterFromDir(ctx, walDir, afterSeq, walFrameReader{}, visit)
}

// visitWALEntriesAfterFromDir visits entries in frameReader's format.
func visitWALEntriesAfterFromDir(ctx context.Context, walDir string, afterSeq uint64, frameReader walFrameReader, visit func(WALEntry) error) error {
	manifest, err := accessWALManifest(walDir, walReadManifest, nil)
	if err != nil {
		return err
	}

	return visitWALFiles(ctx, walDir, manifest, afterSeq, walPayloadRetained, frameReader, func(entry WALEntry) error {
		if entry.Sequence <= afterSeq {
			return nil
		}
		return visit(entry)
	})
}

// visitWALFiles preserves manifest order and the caller's payload lifetime. A
// finished file that holds nothing after afterSeq is not read.
func visitWALFiles(ctx context.Context, walDir string, manifest *WALManifest, afterSeq uint64, lifetime walPayloadLifetime, frameReader walFrameReader, visit func(WALEntry) error) error {
	for _, segment := range manifest.Segments {
		if afterSeq > 0 && segment.LastSeq <= afterSeq {
			continue
		}
		if _, _, err := readFinishedWALFile(ctx, walDir, segment, lifetime, frameReader, visit); err != nil {
			return err
		}
	}

	activePath := walActivePath(walDir)
	if _, err := os.Stat(activePath); err == nil {
		return visitWALEntriesWithLogger(ctx, activePath, nil, lifetime, frameReader, visit)
	} else if !os.IsNotExist(err) {
		return err
	}
	return nil
}

// ReadWALEntriesRangeFromDir reads entries in [fromSeq, toSeq] (inclusive).
func ReadWALEntriesRangeFromDir(ctx context.Context, walDir string, fromSeq, toSeq uint64) ([]WALEntry, error) {
	all, err := ReadWALEntriesFromDir(ctx, walDir)
	if err != nil {
		return nil, err
	}

	filtered := make([]WALEntry, 0, len(all))
	for _, entry := range all {
		if entry.Sequence < fromSeq {
			continue
		}
		if toSeq > 0 && entry.Sequence > toSeq {
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered, nil
}

// FindWALEntriesByTxID scans entries and returns those with a matching tx_id.
// Use maxEntries <= 0 to return all matches.
func FindWALEntriesByTxID(ctx context.Context, walDir, txID string, maxEntries int) ([]WALEntry, error) {
	if txID == "" {
		return nil, fmt.Errorf("tx_id is required")
	}

	all, err := ReadWALEntriesFromDir(ctx, walDir)
	if err != nil {
		return nil, err
	}

	matches := make([]WALEntry, 0)
	for _, entry := range all {
		if entryTxID := GetEntryTxID(entry); entryTxID == txID {
			matches = append(matches, entry)
			if maxEntries > 0 && len(matches) >= maxEntries {
				break
			}
		}
	}

	return matches, nil
}
