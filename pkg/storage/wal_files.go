package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"time"
)

// walFile is what the journal knows about one of its files. WAL.active
// describes wal.log and WAL.finished the sealed files in journal order. They are
// the one record of what the journal holds: opening reads it from the files, an
// append adds to the active one, a roll-over moves it to the finished ones, a
// repaired writer reads the active file again, and a retirement drops files.
type walFile struct {
	name      string // of a finished file
	first     uint64
	end       uint64 // its last record
	last      uint64 // the highest number it may hold, for a range an older writer recorded too high
	records   int64
	changes   int64 // the records that changed the store
	bytes     int64 // on the disk, property epoch records included
	createdAt time.Time
}

// walStep names a step of a roll-over or a retirement for a test that fails or
// stops there.
type walStep string

const (
	walStepMoved  walStep = "the active file is moved"
	walStepListed walStep = "the sealed file is listed"
	walStepOpen   walStep = "the active file is opened"
	walStepRead   walStep = "finished files are read beside commits"
	walStepRetire walStep = "the retirement is published"
	walStepDelete walStep = "a retired file is deleted"
)

func (w *WAL) reached(step walStep) error {
	if w.atStep == nil {
		return nil
	}
	return w.atStep(step)
}

// add takes one record in file order.
func (f *walFile) add(entry *WALEntry) {
	if f.records == 0 {
		f.first, f.createdAt = entry.Sequence, entry.Timestamp
	}
	f.records++
	f.end = entry.Sequence
	f.last = max(f.last, entry.Sequence)
	if isWALChange(entry.Operation) {
		f.changes++
	}
}

// isWALChange reports whether a record changes the store. A COMMIT is one such
// record, whatever number of entities it changes. The markers around a
// transaction, checkpoints and the vector anchors written ahead of a COMMIT are
// none.
func isWALChange(op OperationType) bool {
	return !isWALControlRecord(op) && op != opManagedVectorAnchor
}

// readWALFile reads one journal file from its first record on. gaps says what it
// could not deliver.
func readWALFile(ctx context.Context, path string, lifetime walPayloadLifetime, scan walFrameReader, visit func(WALEntry) error) (file walFile, gaps walReadGaps, err error) {
	scan.gaps = &gaps
	if err := visitWALEntriesWithLogger(ctx, path, nil, lifetime, scan, func(entry WALEntry) error {
		file.add(&entry)
		return visit(entry)
	}); err != nil {
		return file, gaps, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return file, gaps, err
	}
	file.bytes = info.Size()
	return file, gaps, nil
}

// readFinishedWALFile reads one finished file, and it has to be whole. A crash
// can cut off only the active file: what cannot be read in a finished one is
// damage, and there may be intact records behind it. It is whole if it holds the
// last record that the manifest names. An older writer could name a number that
// was never written; then the file is whole if it is read to its end and has the
// length that was recorded. Everything that needs the records of a finished file
// reads it here.
func readFinishedWALFile(ctx context.Context, walDir string, segment WALSegment, lifetime walPayloadLifetime, scan walFrameReader, visit func(WALEntry) error) (walFile, walReadGaps, error) {
	path, err := resolveWALSegmentPath(walDir, segment.Path)
	if err != nil {
		return walFile{}, walReadGaps{}, err
	}
	file, gaps, err := readWALFile(ctx, path, lifetime, scan, visit)
	if err == nil && file.end < segment.LastSeq && (gaps.stopped || file.bytes < segment.SizeBytes && !convertedSince(walDir, segment)) {
		err = fmt.Errorf("%w: finished journal file %s goes up to record %d, but nothing can be read after record %d", ErrWALCorrupted, segment.Path, segment.LastSeq, file.end)
	}
	known := segment.file()
	file.name, file.last = known.name, max(file.last, known.last)
	if gaps != (walReadGaps{}) {
		file.end = file.last
	}
	if file.records == 0 {
		file.first, file.createdAt = known.first, known.createdAt
	}
	return file, gaps, err
}

// convertedSince says that the recorded length is that of the file before the
// format upgrade converted it. The upgrade leaves the original beside the journal.
func convertedSince(walDir string, segment WALSegment) bool {
	info, err := os.Stat(filepath.Join(walSegmentsDir(walDir+v4WALBackupSuffix), segment.Path))
	return err == nil && info.Size() == segment.SizeBytes
}

// file is what the manifest alone knows of a finished file.
func (s WALSegment) file() walFile {
	return walFile{name: s.Path, first: s.FirstSeq, end: s.LastSeq, last: s.LastSeq, bytes: s.SizeBytes, createdAt: s.CreatedAt}
}

// sinceLocked adds up the files that hold a record behind sequence. Every
// snapshot cut lies between two files (cutForSnapshot).
func (w *WAL) sinceLocked(sequence uint64) (changes, bytes int64) {
	for _, file := range w.finished {
		if file.last > sequence {
			changes, bytes = changes+file.changes, bytes+file.bytes
		}
	}
	return changes + w.active.changes, bytes + w.active.bytes
}

// followManifestLocked brings finished in line with the manifest, whose reader
// also finds a file that a crash or a failed roll-over left unlisted.
func (w *WAL) followManifestLocked(ctx context.Context, manifest *WALManifest) error {
	known := make(map[string]walFile, len(w.finished))
	for _, file := range w.finished {
		known[file.name] = file
	}
	finished := make([]walFile, 0, len(manifest.Segments)+1)
	for _, segment := range manifest.Segments {
		file, ok := known[segment.Path]
		if !ok {
			var err error
			if file, _, err = readFinishedWALFile(ctx, w.config.Dir, segment, walPayloadBorrowed, w.frameReader().borrowing(), func(WALEntry) error { return nil }); err != nil {
				return err
			}
		}
		file.last, file.createdAt = max(file.last, segment.LastSeq), segment.CreatedAt
		finished = append(finished, file)
	}
	w.finished = finished
	return nil
}

// cutForSnapshot returns the sequence a recovery snapshot of the settled store
// covers, and seals the active file there: a cut always lies between two files,
// so retiring it removes whole files and never rewrites one.
func (w *WAL) cutForSnapshot() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	cut := w.sequence.Load()
	if err := w.readyActiveLocked(); err != nil {
		return cut, err
	}
	return cut, w.rotateSegmentLocked(cut)
}

// readyActiveLocked opens the active file again after a roll-over that could not
// finish.
func (w *WAL) readyActiveLocked() error {
	if !w.activeClosed {
		return nil
	}
	return w.reopenWAL()
}

// moveToFinishedLocked makes the closed active file a finished one. It reports
// whether it has: until the manifest lists the file, a failure (a full disk)
// moves it back, and the journal goes on as before.
func (w *WAL) moveToFinishedLocked(name string, lastSeq uint64) (moved bool, err error) {
	active, target := walActivePath(w.config.Dir), filepath.Join(walSegmentsDir(w.config.Dir), name)
	if err := os.MkdirAll(walSegmentsDir(w.config.Dir), 0755); err != nil {
		return false, err
	}
	if err := os.Rename(active, target); err != nil {
		return false, err
	}
	_ = syncDir(walSegmentsDir(w.config.Dir))
	manifest, err := (*WALManifest)(nil), w.reached(walStepMoved)
	if err == nil {
		manifest, err = accessWALManifest(w.config.Dir, walReadManifest, nil)
	}
	if err == nil {
		segment := WALSegment{FirstSeq: w.active.first, LastSeq: lastSeq, SizeBytes: w.active.bytes, CreatedAt: w.active.createdAt, Path: name}
		// The reader may have found the file, which is not listed yet, by its name.
		if i := slices.IndexFunc(manifest.Segments, func(s WALSegment) bool { return s.Path == name }); i >= 0 {
			manifest.Segments[i] = segment
		} else {
			manifest.Segments = append(manifest.Segments, segment)
		}
		sort.Slice(manifest.Segments, func(i, j int) bool { return manifest.Segments[i].FirstSeq < manifest.Segments[j].FirstSeq })
		var published *WALManifest
		if published, err = accessWALManifest(w.config.Dir, walPublishManifest, manifest); published != nil {
			return true, errors.Join(err, w.reached(walStepListed))
		}
	}
	if back := os.Rename(target, active); back != nil {
		// The file stays where it is. The manifest's reader finds it there.
		return true, errors.Join(err, back)
	}
	return false, err
}
