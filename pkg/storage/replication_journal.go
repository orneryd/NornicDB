package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
)

// ErrReplicationCheckpointRequired indicates that a replica's cursor falls
// outside the source's retained native journal. The peer must install a new
// verified baseline before requesting later entries.
var ErrReplicationCheckpointRequired = errors.New("replication requires a new checkpoint")

// ReplicationJournalBatch carries an ordered prefix of the native records
// after one checkpoint or previously applied batch. A source can reserve
// sequence numbers without publishing records, so valid entries need not
// have consecutive numbers. Authenticate the complete batch and its source
// generation on the transport. The per-record checksums detect storage damage.
type ReplicationJournalBatch struct {
	After   uint64
	Through uint64
	Entries []WALEntry
}

// ReplicationJournalSequence is a cheap hint for scheduling journal reads.
// It may include a reserved number. Only ReadReplicationJournal certifies a
// prefix after accepted writes have settled.
func (w *WALEngine) ReplicationJournalSequence() uint64 {
	if w.wal == nil {
		return 0
	}
	return w.wal.Sequence()
}

// ReplicationJournalIdentity names the local store incarnation underlying
// the journal. A native restore rotates this identity even when journal
// numbers remain monotonic.
func (w *WALEngine) ReplicationJournalIdentity() string {
	native, ok := UnwrapEngine(w.engine).(*BadgerEngine)
	if !ok || native.propKeyDict == nil {
		return ""
	}
	identity := native.propKeyDict.walIdentity.Load()
	if identity == nil {
		return ""
	}
	return *identity
}

// ReplicationJournalTarget returns the last admitted native record after a
// successful local mutation. Unlike the sequence allocator it excludes
// numbers reserved by a failed append. A subsequent durable remote prefix
// through this cut includes the successful mutation.
func (w *WALEngine) ReplicationJournalTarget() uint64 {
	if w.wal == nil {
		return 0
	}
	w.wal.mu.RLock()
	defer w.wal.mu.RUnlock()
	return max(w.wal.active.end, w.wal.lastRecordLocked())
}

// SchemaReplication supplies the admission and receipt policy for transactional
// schema writes. After runs only after releasing native write admission.
type SchemaReplication struct {
	Before func() error
	After  func(context.Context, uint64) error
}

// SetSchemaReplication attaches the embedding runtime's schema replication
// policy. A nil policy restores the local transactional commit path.
func (w *WALEngine) SetSchemaReplication(policy *SchemaReplication) {
	w.schemaReplication.Store(policy)
}

// ReadReplicationJournal returns the next retained native records after a
// checkpoint or batch. maxEntries and maxPayloadBytes bound the returned
// record count and sum of Data sizes. A record that exceeds the configured
// payload limit on its own returns an error instead of advancing the cursor.
// The batch is fully checked before the caller receives any records.
func (w *WALEngine) ReadReplicationJournal(ctx context.Context, after uint64, maxEntries, maxPayloadBytes int) (ReplicationJournalBatch, error) {
	if maxEntries <= 0 || maxPayloadBytes <= 0 {
		return ReplicationJournalBatch{}, ErrInvalidData
	}
	if w.wal == nil || !w.work.Enter() {
		return ReplicationJournalBatch{}, ErrWALClosed
	}
	defer w.work.Leave()
	// Prevent compaction from removing captured sealed segments. Capture
	// the active file separately because an append may rotate it.
	if err := w.compactionMu.RLockContext(ctx); err != nil {
		return ReplicationJournalBatch{}, err
	}
	defer w.compactionMu.RUnlock()

	cut, manifest, active, err := w.pinReplicationJournal(ctx, after)
	if err != nil {
		return ReplicationJournalBatch{}, err
	}
	batch := ReplicationJournalBatch{After: after, Through: after}
	if active == nil {
		return batch, nil
	}
	defer active.Close()

	reader := w.wal.frameReader()
	reader.strict = true
	remaining := maxPayloadBytes
	scanned := after
	full := false
	visit := func(entry WALEntry) error {
		if entry.Sequence <= after {
			return nil
		}
		if entry.Sequence <= scanned || entry.Sequence > cut {
			return fmt.Errorf("%w: replication sequence %d is out of order", ErrWALCorrupted, entry.Sequence)
		}
		scanned = entry.Sequence
		if full || len(batch.Entries) == maxEntries || len(entry.Data) > remaining {
			if len(batch.Entries) == 0 {
				return fmt.Errorf("replication record %d needs %d payload bytes, limit is %d", entry.Sequence, len(entry.Data), maxPayloadBytes)
			}
			full = true
			return nil
		}
		batch.Through = entry.Sequence
		batch.Entries = append(batch.Entries, entry)
		remaining -= len(entry.Data)
		return nil
	}

	for _, segment := range manifest.Segments {
		if segment.LastSeq <= after {
			continue
		}
		// Check the full file before using a prefix from it. In particular,
		// the manifest's record count distinguishes lost records from
		// sequence numbers reserved by unsuccessful writes.
		if _, _, err := readFinishedWALFile(ctx, w.wal.config.Dir, segment, walPayloadRetained, reader, visit); err != nil {
			return ReplicationJournalBatch{}, err
		}
		if full {
			return batch, nil
		}
	}
	var count int64
	if err := visitAtomicWALEntries(ctx, active, nil, walPayloadRetained, reader, func(entry WALEntry) error {
		count++
		return visit(entry)
	}); err != nil {
		return ReplicationJournalBatch{}, err
	}
	if count != active.count || scanned != cut {
		return ReplicationJournalBatch{}, fmt.Errorf("%w: replication journal expected %d active records through %d, read %d through %d",
			ErrWALCorrupted, active.count, cut, count, scanned)
	}
	return batch, nil
}

type pinnedReplicationJournal struct {
	*io.SectionReader
	file  *os.File
	count int64
}

func (r pinnedReplicationJournal) Close() error { return r.file.Close() }

func (w *WALEngine) pinReplicationJournal(ctx context.Context, after uint64) (uint64, *WALManifest, *pinnedReplicationJournal, error) {
	if err := w.admitSnapshotCut(ctx); err != nil {
		return 0, nil, nil, err
	}
	defer w.mutationMu.Unlock()
	if err := checkNativeSnapshotPublication(w.engine); err != nil {
		return 0, nil, nil, err
	}
	if err := w.wal.lockAdmission(ctx); err != nil {
		return 0, nil, nil, err
	}
	defer w.wal.mu.Unlock()
	if err := w.wal.flushWriterForReplicationReadLocked(); err != nil {
		return 0, nil, nil, err
	}
	cut := w.wal.lastRecordLocked()
	manifest, err := accessWALManifest(w.wal.config.Dir, walReadManifest, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	if after < manifest.RetiredThrough || after > cut {
		return 0, nil, nil, fmt.Errorf("%w: cursor %d outside retained range [%d,%d]",
			ErrReplicationCheckpointRequired, after, manifest.RetiredThrough, cut)
	}
	if after == cut {
		return cut, manifest, nil, nil
	}
	active, err := os.Open(walActivePath(w.wal.config.Dir))
	if err != nil {
		return 0, nil, nil, err
	}
	info, err := active.Stat()
	if err != nil {
		active.Close()
		return 0, nil, nil, err
	}
	return cut, manifest, &pinnedReplicationJournal{SectionReader: io.NewSectionReader(active, 0, info.Size()), file: active, count: w.wal.active.counted}, nil
}

// ApplyReplicationJournal advances an authenticated source cursor while replaying
// into an exclusively owned, unpublished store restored from a verified
// checkpoint. It returns a new cursor only after write-behind and storage sync
// complete. On an application error, discard the private store or rebuild it
// from the checkpoint. The caller owns durable cursor publication and restart
// recovery, and must never retry a partially applied batch on the same store.
func ApplyReplicationJournal(ctx context.Context, destination *BadgerEngine, cursor uint64, batch ReplicationJournalBatch) (uint64, error) {
	if destination == nil || destination.IsInMemory() {
		return cursor, ErrInvalidData
	}
	if err := applyReplicationJournalEntries(ctx, destination, cursor, batch); err != nil {
		return cursor, err
	}
	if len(batch.Entries) != 0 {
		if err := completeReplicationJournal(ctx, destination); err != nil {
			return cursor, err
		}
	}
	return batch.Through, nil
}

func applyReplicationJournalEntries(ctx context.Context, destination *BadgerEngine, cursor uint64, batch ReplicationJournalBatch) error {
	if err := validateReplicationJournalBatch(cursor, batch); err != nil {
		return err
	}
	for _, entry := range batch.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := replayWALEntry(ctx, destination, entry); err != nil {
			return fmt.Errorf("apply replication record %d: %w", entry.Sequence, err)
		}
	}
	return ctx.Err()
}

func completeReplicationJournal(ctx context.Context, destination *BadgerEngine) error {
	if err := destination.completeRecoveredCounts(ctx, nil); err != nil {
		return err
	}
	if err := destination.recordRebuiltEntityHistoryFloors(ctx); err != nil {
		return err
	}
	return destination.Sync()
}

func validateReplicationJournalBatch(cursor uint64, batch ReplicationJournalBatch) error {
	if batch.After != cursor {
		return ErrInvalidData
	}
	last := cursor
	for _, entry := range batch.Entries {
		if entry.Sequence <= last || entry.Sequence > batch.Through || entry.Checksum != crc32Checksum(entry.Data) {
			return fmt.Errorf("%w: invalid replication record %d", ErrWALCorrupted, entry.Sequence)
		}
		last = entry.Sequence
	}
	if last != batch.Through {
		return fmt.Errorf("%w: replication batch ends at %d instead of %d", ErrWALCorrupted, last, batch.Through)
	}
	return nil
}
