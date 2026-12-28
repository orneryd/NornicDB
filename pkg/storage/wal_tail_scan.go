package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"
)

const (
	// walLockedTailBytes is how much of the journal a retirement normally leaves
	// to read under w.mu, which every COMMIT needs.
	walLockedTailBytes = 1 << 20
	// walLockedTailMost is the most it ever reads there, of all files together.
	walLockedTailMost = 32 << 20
	// walTailRounds is how often the reading beside COMMITs begins again. Every
	// round has only the records appended during the one before. After
	// walTailStalled rounds in a row that did not get shorter by half, the records
	// come nearly as fast as they are read, and further rounds only put the end off.
	walTailRounds  = 16
	walTailStalled = 3
)

// errWALOutrun says that the journal grows faster than a retirement reads it.
var errWALOutrun = errors.New("wal: the journal grows as fast as it can be read, it is shortened at a later check")

// walTailScan is what opening the journal, and retiring it up to a snapshot's
// cut, learn from its records: the vector proofs behind the cut, and that every
// file which stays can be read from its first record to its last. add is the one
// place that decides what a record means for that.
type walTailScan struct {
	cut     uint64
	entries int64 // records behind the cut
	proofs  walManagedAnchorCache
	dirty   *walManagedVectorDirtyFilter // nodes that embedding audits behind the cut name
	opaque  bool                         // an embedding audit behind the cut names none
	read    map[string]os.FileInfo       // the finished files read completely, as they were then
	epochs  map[string]bool              // those whose property epochs are closed
}

func (s *walTailScan) visit(entry WALEntry) error {
	s.add(&entry)
	return nil
}

// add takes one record in journal order.
func (s *walTailScan) add(entry *WALEntry) {
	if entry.Sequence <= s.cut {
		return
	}
	s.entries++
	s.proofs.retainProof(entry)
	if entry.Operation != OpUpdateEmbedding {
		return
	}
	identities, count, named := managedVectorAuditIdentities(entry)
	s.opaque = s.opaque || !named
	for i := 0; named && i < count; i++ {
		if s.dirty == nil {
			s.dirty = new(walManagedVectorDirtyFilter)
		}
		s.dirty.mark(identities[i])
	}
}

// ManageSnapshot retires the journal records a completed snapshot covers, for a
// program that embeds the storage and takes its snapshots itself: it vouches that
// a snapshot of snapshotSeq is complete and on the disk.
//
// WALSnapshotTruncate is the step after every recovery snapshot. It reads every
// file that stays from its first record to its last, publishes the manifest
// without the covered files and then deletes them. A file that stays is never
// rewritten. If one of them cannot be read completely, nothing is retired: the
// error names the file, and a later snapshot, whose cut lies behind the damage,
// covers it and frees the journal from it. The finished files are read while
// COMMITs go on. Only what has come in since is read under w.mu, normally at most
// walLockedTailBytes and never more than walLockedTailMost.
//
// WALSnapshotRetention deletes covered files by age and number only.
func (w *WAL) ManageSnapshot(ctx context.Context, snapshotSeq uint64, mode WALSnapshotMode) error {
	return w.retireFor(ctx, vouchedSnapshot(RecoverySnapshotFile{Sequence: snapshotSeq}), mode)
}

func (w *WAL) retireFor(ctx context.Context, snapshot confirmedSnapshot, mode WALSnapshotMode) error {
	if w.work.Closing() {
		return ErrWALClosed
	}
	if mode != WALSnapshotTruncate && mode != WALSnapshotRetention {
		return fmt.Errorf("wal: invalid WAL snapshot mode %d", mode)
	}
	w.finishedMu.Lock()
	defer w.finishedMu.Unlock()
	manifest, err := w.retire(ctx, newWALTailScan(snapshot.Sequence), mode)
	if manifest == nil {
		return err
	}
	// The files are listed nowhere any more: COMMITs need not wait for this.
	return errors.Join(err, w.deleteRetired(snapshot, manifest))
}

// retiredFilesLeft says whether retired files are still on the disk: a deletion or
// the sync of the manifest has failed, or a crash came before them. No recovery
// reads them. It looks each time, because what a process remembers of it can be
// wrong. They go like all others, for a confirmed snapshot (deleteRetired).
func (w *WAL) retiredFilesLeft() (bool, error) {
	w.finishedMu.Lock()
	defer w.finishedMu.Unlock()
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err != nil {
		return false, err
	}
	files, err := w.retiredFiles(manifest)
	return len(files) > 0, err
}

func newWALTailScan(cut uint64) *walTailScan {
	return &walTailScan{cut: cut, read: map[string]os.FileInfo{}, epochs: map[string]bool{}}
}

// retire reads what stays and publishes the manifest without the covered files.
// It returns the manifest once its retired files may be deleted.
func (w *WAL) retire(ctx context.Context, tail *walTailScan, mode WALSnapshotMode) (*WALManifest, error) {
	last, stalled := int64(math.MaxInt64), 0
	for round := 0; ; round++ {
		w.mu.Lock()
		if w.work.Closing() {
			w.mu.Unlock()
			return nil, ErrWALClosed
		}
		manifest, unread, pending, err := w.unreadLocked(ctx, tail, mode, round)
		if err != nil {
			w.mu.Unlock()
			return nil, fmt.Errorf("wal: cannot truncate before validating WAL: %w", err)
		}
		if stalled++; pending <= last/2 {
			stalled = 0
		}
		if round > 0 && (pending <= walLockedTailBytes || stalled == walTailStalled || round == walTailRounds) {
			defer w.mu.Unlock()
			if w.propertyEpochUnsealed {
				// Closing the epochs reads the same files again, to find them and to
				// copy the file, and the active one once more when it is opened.
				pending *= 4
			}
			if pending > walLockedTailMost {
				return nil, errWALOutrun
			}
			if err := w.readRemaining(ctx, tail, unread, false); err != nil {
				return nil, err
			}
			if mode == WALSnapshotTruncate {
				if err := w.readActiveLocked(ctx, tail); err != nil {
					return nil, err
				}
			}
			return w.retireLocked(manifest, tail, mode)
		}
		last = pending
		epochs := w.propertyEpochUnsealed
		w.mu.Unlock()
		if err := errors.Join(w.readBesideCommits(ctx, tail, unread, epochs), w.reached(walStepRead)); err != nil {
			return nil, err
		}
		if round == 0 && w.beforeSnapshotLock != nil {
			w.beforeSnapshotLock()
		}
	}
}

// unreadLocked returns the manifest, the files that stay and that tail has not
// read as they are now, and how much there is to read with the active file. An
// active file that lies across the cut or has grown is sealed first.
func (w *WAL) unreadLocked(ctx context.Context, tail *walTailScan, mode WALSnapshotMode, round int) (*WALManifest, []walFile, int64, error) {
	if mode == WALSnapshotTruncate {
		if err := w.readyActiveLocked(); err != nil {
			return nil, nil, 0, err
		}
		if w.active.counted > 0 && (w.active.first <= tail.cut || w.active.bytes > walLockedTailBytes && round < walTailRounds) {
			if err := w.rotateSegmentLocked(); err != nil {
				return nil, nil, 0, err
			}
		}
	}
	manifest, err := accessWALManifest(w.config.Dir, walReadManifest, nil)
	if err == nil {
		err = w.followManifestLocked(ctx, manifest)
	}
	if err != nil {
		return nil, nil, 0, err
	}
	// Nobody can retire a number that has not been given out yet.
	highest := w.sequence.Load()
	for _, file := range w.finished {
		highest = max(highest, file.last)
	}
	tail.cut = min(tail.cut, highest)
	if mode != WALSnapshotTruncate {
		return manifest, nil, 0, nil
	}
	pending, kept := w.active.bytes, w.keptAfterLocked(tail.cut)
	var unread []walFile
	for _, file := range w.finished {
		if file.last <= tail.cut {
			// Kept by retention only: nothing but its property epochs to close.
			if kept[file.name] && w.propertyEpochUnsealed && !tail.epochs[file.name] {
				unread, pending = append(unread, file), pending+file.bytes
			}
			continue
		}
		if seen, ok := tail.read[file.name]; ok {
			info, err := os.Stat(filepath.Join(walSegmentsDir(w.config.Dir), file.name))
			if err != nil {
				return nil, nil, 0, err
			}
			if os.SameFile(seen, info) && seen.Size() == info.Size() && seen.ModTime().Equal(info.ModTime()) {
				if w.propertyEpochUnsealed && !tail.epochs[file.name] { // opened since it was read
					unread, pending = append(unread, file), pending+file.bytes
				}
				continue
			}
			// Somebody else has replaced a finished file: read all of them again.
			*tail = *newWALTailScan(tail.cut)
			return w.unreadLocked(ctx, tail, mode, round)
		}
		unread, pending = append(unread, file), pending+file.bytes
	}
	return manifest, unread, pending, nil
}

// readBesideCommits reads finished files without w.mu. A canceled context does
// not end it: without this step a finished snapshot of the whole store would be
// written again.
func (w *WAL) readBesideCommits(ctx context.Context, tail *walTailScan, files []walFile, epochs bool) error {
	if !w.work.Enter() {
		return ErrWALClosed
	}
	defer w.work.Leave()
	return w.readRemaining(ctx, tail, files, epochs)
}

// readRemaining reads the files behind the cut, each to the last record the
// journal knows of. With epochs it also closes the property epochs of all files
// it is given, which replaces a file by one of the same records.
func (w *WAL) readRemaining(ctx context.Context, tail *walTailScan, files []walFile, epochs bool) error {
	scan := w.frameReader().borrowing()
	for _, file := range files {
		path, err := resolveWALSegmentPath(w.config.Dir, file.name)
		if err != nil {
			return err
		}
		behind := file.last > tail.cut
		if _, read := tail.read[file.name]; behind && !read {
			segment := WALSegment{Path: file.name, FirstSeq: file.first, LastSeq: file.last, SizeBytes: file.bytes, CreatedAt: file.createdAt, Records: file.counted}
			found, gaps, err := readFinishedWALFile(ctx, w.config.Dir, segment, walPayloadBorrowed, scan, tail.visit)
			if err != nil {
				return w.cannotRetire(path, found, err)
			}
			tail.opaque = tail.opaque || gaps.stopped || gaps.skipped > 0
		}
		if epochs {
			if err := sealWALPropertyEpochFile(path, w.frameReader()); err != nil && behind {
				return err
			} else if err != nil {
				w.walLog.Warn("wal history file is damaged, it stays as it is", "file", file.name, slog.Any("error", err))
			}
			tail.epochs[file.name] = true
		}
		if behind {
			if tail.read[file.name], err = os.Stat(path); err != nil {
				return err
			}
		}
	}
	return nil
}

// readActiveLocked reads the active file, which is short now. It stays as it is,
// so this needs what has been appended in the file but not yet on the disk. The
// running journal knows how many records that are.
func (w *WAL) readActiveLocked(ctx context.Context, tail *walTailScan) error {
	if err := w.flushWriterLocked(); err != nil {
		return fmt.Errorf("wal: failed to flush before truncate: %w", err)
	}
	path := walActivePath(w.config.Dir)
	file, gaps, err := readWALFile(ctx, path, walPayloadBorrowed, w.frameReader().borrowing(), tail.visit)
	if err == nil {
		err = missingRecords(path, w.frameReader(), w.active, file, gaps, nil)
	}
	if err != nil {
		return w.cannotRetire(path, file, err)
	}
	// A damaged embedding audit is skipped, so its node is not known.
	tail.opaque = tail.opaque || gaps.stopped || gaps.skipped > 0
	return nil
}

// cannotRetire is the error for a file that stays in the journal and cannot be
// read to its last record. found is what could be read of it.
func (w *WAL) cannotRetire(path string, found walFile, err error) error {
	if errors.Is(err, ErrWALChecksumFailed) {
		err = errors.Join(ErrWALCorrupted, err)
	}
	if errors.Is(err, ErrWALCorrupted) {
		w.reportDamageOnce(path, found, err)
	}
	return fmt.Errorf("wal: cannot truncate, journal file %s is unreadable after record %d and stays as it is; the next snapshot covers it and frees the journal: %w", filepath.Base(path), found.end, err)
}

// reportDamageOnce writes the diagnostics of a damaged file when it is found. The
// checks after that repeat only the error.
func (w *WAL) reportDamageOnce(path string, file walFile, cause error) {
	if last := w.LastCorruptionDiagnostics(); last != nil && last.WALPath == path && last.LastGoodSeq == file.end {
		return
	}
	diag := &CorruptionDiagnostics{Timestamp: time.Now(), WALPath: path, LastGoodSeq: file.end, RecoveryAction: "truncate_refused"}
	if info, err := os.Stat(path); err == nil {
		diag.FileSize = info.Size()
	}
	diag.diagnoseCause()
	w.reportCorruption(diag, cause)
}

// retireLocked publishes the manifest without the covered files. They are
// covered as a whole, so what they hold is not read: a damaged one goes as well.
func (w *WAL) retireLocked(manifest *WALManifest, tail *walTailScan, mode WALSnapshotMode) (*WALManifest, error) {
	if err := w.reached(walStepRetire); err != nil {
		return nil, fmt.Errorf("wal: failed to publish truncated segments: %w", err)
	}
	kept := w.keptAfterLocked(tail.cut)
	segments := manifest.Segments
	manifest.Segments = make([]WALSegment, 0, len(segments))
	for i, segment := range segments {
		if kept[w.finished[i].name] {
			manifest.Segments = append(manifest.Segments, segment)
		} else {
			manifest.RetiredThrough = max(manifest.RetiredThrough, w.finished[i].last)
		}
	}
	switch {
	case mode == WALSnapshotRetention && len(manifest.Segments) == len(segments):
		return nil, nil
	case mode == WALSnapshotRetention:
	case w.retainsSegments():
		manifest.SnapshotCoveredThrough = max(manifest.SnapshotCoveredThrough, tail.cut)
	default:
		manifest.RetiredThrough = max(manifest.RetiredThrough, tail.cut)
	}
	if mode == WALSnapshotTruncate {
		manifest.ManagedVectorSnapshotSequence, manifest.ManagedVectorSnapshotName = 0, ""
	}
	published, err := accessWALManifest(w.config.Dir, walPublishManifest, manifest)
	if published == nil {
		return nil, fmt.Errorf("wal: failed to publish truncated segments: %w", err)
	}

	// From here on the manifest holds, whatever happens to the files.
	w.finished = slices.DeleteFunc(w.finished, func(file walFile) bool { return !kept[file.name] })
	w.snapshotCut = max(manifest.RetiredThrough, manifest.SnapshotCoveredThrough)
	for i, segment := range manifest.Segments {
		if segment.LastSeq <= w.snapshotCut {
			w.finished[i] = segment.file() // history from now on, as after a start
		}
	}
	// A retired file can hold the only copy of an anchor: drop every cached proof.
	w.advanceManagedVectorGeneration()
	if mode == WALSnapshotTruncate {
		w.adoptTailLocked(tail)
		if !w.retainsSegments() {
			_, bytes := w.sinceLocked(tail.cut)
			w.entries.Store(tail.entries)
			w.bytes.Store(bytes)
		}
	}
	if err != nil {
		// It is not known to survive a power loss, so the files must stay.
		return nil, fmt.Errorf("wal: failed to publish truncated segments: %w", err)
	}
	if mode == WALSnapshotTruncate {
		err = w.sealPropertyEpochsLocked(tail.epochs)
	}
	return manifest, err
}

// keptAfterLocked names the finished files that stay when the journal is retired
// through cut: those behind it and those that retention keeps by age or number.
func (w *WAL) keptAfterLocked(cut uint64) map[string]bool {
	kept := make(map[string]bool, len(w.finished))
	oldest := time.Now().Add(-w.config.RetentionMaxAge)
	byNumber := w.config.RetentionMaxSegments
	for i := len(w.finished) - 1; i >= 0; i-- {
		file := w.finished[i]
		switch {
		case file.last > cut, w.config.RetentionMaxAge > 0 && file.createdAt.After(oldest):
			kept[file.name] = true
		case byNumber > 0:
			kept[file.name] = true
			byNumber--
		}
	}
	return kept
}

// retiredFiles are the files on the disk that the manifest has retired.
func (w *WAL) retiredFiles(manifest *WALManifest) ([]WALSegment, error) {
	files, err := scanSegmentsFromDir(w.config.Dir)
	if err != nil {
		return nil, fmt.Errorf("wal: list retired segments: %w", err)
	}
	listed := make(map[string]bool, len(manifest.Segments))
	for _, segment := range manifest.Segments {
		listed[segment.Path] = true
	}
	return slices.DeleteFunc(files, func(file WALSegment) bool {
		return listed[file.Path] || file.LastSeq > manifest.RetiredThrough
	}), nil
}

// deleteRetired deletes the finished files that the published manifest has
// retired, and those that a crash or a failure has left behind. The manifest has
// to be on the disk first: the sync behind its publication may be what failed.
// The caller owns finishedMu.
func (w *WAL) deleteRetired(snapshot confirmedSnapshot, manifest *WALManifest) error {
	files, err := w.retiredFiles(manifest)
	if err != nil || len(files) == 0 {
		return err
	}
	if err := syncWALManifest(w.config.Dir); err != nil {
		return fmt.Errorf("wal: sync the manifest before retired segments are deleted: %w", err)
	}
	paths := make([]string, 0, len(files))
	for _, file := range files {
		paths = append(paths, filepath.Join(walSegmentsDir(w.config.Dir), file.Path))
	}
	if err := removeRecoveryFiles(snapshot, paths, func() error { return w.reached(walStepDelete) }); err != nil {
		return fmt.Errorf("wal: delete retired segments: %w", err)
	}
	return nil
}

// adoptTailLocked makes the scanned tail the journal behind the newest
// snapshot, after the records that snapshot covers have been retired. Of the
// vector proofs only those carried by a record behind the cut remain, and
// recordManagedVectorSnapshot can add the snapshot itself: until then an
// embedding audit marks its node here.
func (w *WAL) adoptTailLocked(tail *walTailScan) {
	tail.proofs.rebase(w.managedVectorAnchorCacheEpoch)
	w.managedVectorAnchors = tail.proofs
	w.managedVectorSnapshotSequence, w.managedVectorSnapshotName = tail.cut, ""
	w.managedVectorSnapshotCandidate, w.managedVectorSnapshotReady = !tail.opaque, false
	w.managedVectorSnapshotDirty = tail.dirty
}
