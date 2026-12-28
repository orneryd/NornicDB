package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"
)

// walFile is what the journal knows about one of its files. WAL.active
// describes wal.log and WAL.finished the sealed files in journal order. They are
// the one record of what the journal holds: opening reads it from the files, an
// append adds to the active one, a roll-over moves it to the finished ones, a
// repaired writer reads the active file again, and a retirement drops files.
type walFile struct {
	name      string // of a finished file
	first     uint64 // the first and the last record that are in it
	end       uint64
	last      uint64 // the highest number it may hold, for a range an older writer recorded too high
	counted   int64  // its records, damaged embedding audits included, which no reader delivers
	changes   int64  // the records that changed the store
	bytes     int64  // on the disk, property epoch records included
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
	if f.end == 0 {
		f.first, f.createdAt = entry.Sequence, entry.Timestamp
	}
	f.counted++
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
	file.counted += int64(gaps.skipped)
	return file, gaps, nil
}

// readFinishedWALFile reads one finished file, and it has to be whole
// (missingRecords). A crash can cut off only the active file: what is missing in a
// finished one is damage, and it was acknowledged. Everything that needs the
// records of a finished file reads it here, and every refusal names the file.
func readFinishedWALFile(ctx context.Context, walDir string, segment WALSegment, lifetime walPayloadLifetime, scan walFrameReader, visit func(WALEntry) error) (walFile, walReadGaps, error) {
	path, err := resolveWALSegmentPath(walDir, segment.Path)
	if err != nil {
		return walFile{}, walReadGaps{}, err
	}
	var stopped error // by the caller, not by the file
	file, gaps, err := readWALFile(ctx, path, lifetime, scan, func(entry WALEntry) error {
		stopped = visit(entry)
		return stopped
	})
	known := segment.file()
	if err == nil {
		err = missingRecords(path, scan, known, file, gaps, func() (uint64, error) { return lastFinishedRecord(walDir, segment, file, gaps) })
	}
	if err != nil && stopped == nil {
		err = fmt.Errorf("finished journal file %s: %w", segment.Path, err)
	}
	file.name, file.last = known.name, max(file.last, known.last)
	if file.end == 0 {
		file.first, file.createdAt = known.first, known.createdAt
	}
	return file, gaps, err
}

// missingRecords is the error for a journal file that is not whole, nil if it is.
// known is what its writer has said of the file, found and gaps what could be read
// of it. No other place judges this, for the finished files and the active one.
//
// The writer has counted its records, and the count alone decides: neither the
// length of the file, nor that it can be read to its end, nor a number says
// anything about records that are gone. A number that a full disk has refused is
// missing in a healthy file, in the middle or behind its last record.
//
// Only a file that a version before v1.5.7 has listed, or that a crash has left
// unlisted, has no count. There the number of its last record has to do, and older
// knows better than the name of the file which one that is. A record missing in the
// middle of such a file goes unnoticed.
func missingRecords(path string, scan walFrameReader, known, found walFile, gaps walReadGaps, older func() (uint64, error)) (err error) {
	if known.counted > 0 {
		if found.counted == known.counted {
			return nil
		}
		err = fmt.Errorf("%w: it was written with %d records and has %d, nothing can be read after record %d", ErrWALCorrupted, known.counted, found.counted, found.end)
	} else {
		held, last := max(found.end, gaps.end), known.last // damaged embedding audits are made anew
		if held < last && older != nil {
			last, err = older()
		}
		if held >= last && err == nil {
			return nil
		}
		err = errors.Join(fmt.Errorf("%w: it goes up to record %d, but nothing can be read after record %d", ErrWALCorrupted, last, found.end), err)
	}
	// An incomplete frame can also hide a format this build cannot read.
	if version := validateWALFileVersion(path, false, scan); errors.Is(version, ErrWALUnsupportedVersion) {
		err = errors.Join(err, version)
	}
	return err
}

// lastFinishedRecord is the number of the last record in a finished file that has
// no count. Its name can go one or more too far: older versions named it after the
// last number they had given out, also if the disk had refused that record.
//
// Before v1.5.0 they wrote older frames, so the format upgrade has converted the
// file, and its original beside the journal has the exact answer, as long as it is
// as long as its writer has recorded. Since v1.5.0 they list how long the file
// was. If it still is, and can be read to its end, nothing of it is gone.
func lastFinishedRecord(walDir string, segment WALSegment, found walFile, gaps walReadGaps) (uint64, error) {
	beside, err := os.ReadDir(filepath.Dir(walDir))
	if err != nil {
		return segment.LastSeq, err
	}
	for _, entry := range beside {
		if name := filepath.Base(walDir); entry.Name() != name+v4WALBackupSuffix && !strings.HasPrefix(entry.Name(), name+v4WALArchiveSuffix) {
			continue
		}
		dir := filepath.Join(filepath.Dir(walDir), entry.Name())
		manifest, err := accessWALManifest(dir, walReadManifest, nil)
		if err != nil {
			return segment.LastSeq, fmt.Errorf("read the manifest of the originals in %s: %w", entry.Name(), err)
		}
		original, last := filepath.Join(walSegmentsDir(dir), segment.Path), uint64(0)
		info, err := os.Stat(original)
		i := slices.IndexFunc(manifest.Segments, func(s WALSegment) bool { return s.Path == segment.Path })
		if i < 0 && os.IsNotExist(err) {
			continue // written after that upgrade
		}
		if i < 0 {
			err = errors.Join(err, fmt.Errorf("%w: manifest.json does not list it", ErrWALCorrupted))
		} else if err == nil && info.Size() < manifest.Segments[i].SizeBytes {
			err = fmt.Errorf("%w: it has %d of the %d bytes listed in manifest.json", ErrWALCorrupted, info.Size(), manifest.Segments[i].SizeBytes)
		}
		if err == nil {
			err = scanV4MigrationWAL(original, false, true, func(entry WALEntry, control *walPropertyEpochFrame, _, _ uint64) error {
				if control == nil {
					last = max(last, entry.Sequence)
				}
				return nil
			})
		}
		if err != nil {
			return segment.LastSeq, fmt.Errorf("read the original of the journal file in %s: %w", entry.Name(), err)
		}
		return last, nil
	}
	if !segment.unlisted && !gaps.stopped && found.bytes == segment.SizeBytes {
		return max(found.end, gaps.end), nil
	}
	return segment.LastSeq, nil
}

// file is what the manifest alone knows of a finished file.
func (s WALSegment) file() walFile {
	return walFile{name: s.Path, first: s.FirstSeq, end: s.LastSeq, last: s.LastSeq, counted: s.Records, bytes: s.SizeBytes, createdAt: s.CreatedAt}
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

// lastRecordLocked is the number of the last record in the journal, or of the last
// one that a snapshot has covered if nothing has come since. Whatever covers the
// journal up to a number takes this one, and not the counter: a number whose
// record a full disk has refused is in no file. If nothing has come behind it, the
// next start gives it out again. A native restore that said it covered that number
// would hide the new record, and so would a snapshot, if a power loss has taken the
// checkpoint behind it.
func (w *WAL) lastRecordLocked() uint64 { return max(w.snapshotCut, w.written) }

// LastRecord returns the number of the last record in the journal, which can be
// lower than Sequence. A program that takes a snapshot itself names it after this.
func (w *WAL) LastRecord() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	_ = w.flushWriterLocked() // what the disk refuses is no record, and its appender knows
	return w.lastRecordLocked()
}

// NativeRestoreBoundary returns the last record of the store that a native restore
// is about to replace. A write that failed can have left a whole record in the
// file, which belongs to that store as well, so the writer is repaired first.
func (w *WAL) NativeRestoreBoundary() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.settleWriterForRecoveryReadLocked(); err != nil {
		return 0, err
	}
	return w.lastRecordLocked(), nil
}

// cutForSnapshot returns the last record a recovery snapshot of the settled store
// covers, and seals the active file there: a cut always lies between two files,
// so retiring it removes whole files and never rewrites one.
func (w *WAL) cutForSnapshot() (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	err := w.readyActiveLocked()
	if err == nil {
		err = w.rotateSegmentLocked() // writes what still waits in the writer
	}
	return w.lastRecordLocked(), err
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
func (w *WAL) moveToFinishedLocked(name string) (moved bool, err error) {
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
		segment := WALSegment{FirstSeq: w.active.first, LastSeq: w.active.end, SizeBytes: w.active.bytes, CreatedAt: w.active.createdAt, Path: name, Records: w.active.counted}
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
