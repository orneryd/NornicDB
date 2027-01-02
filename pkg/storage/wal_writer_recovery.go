package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	valueconvert "github.com/orneryd/nornicdb/pkg/convert"
)

// installFileLocked adopts the new append handle and rebinds its encoder.
func (w *WAL) installFileLocked(file *os.File) {
	w.physical.Install(file)
	w.encoder = valueconvert.PropertyJSON.NewEncoder(w.physical.Writer())
}

// setWriterLocked installs a fresh bufio writer over target. A failed writer
// is replaced only through this owner, so its sticky error state is cleared
// together with the buffer that still held bytes the file never accepted.
func (w *WAL) setWriterLocked(target io.Writer) {
	w.physical.ResetWriter(target)
	w.encoder = valueconvert.PropertyJSON.NewEncoder(w.physical.Writer())
}

// writerRecoveryNeeded reports whether the journal's writer has a sticky error
// that must be repaired before recovery can trust a journal read.
func (w *WALEngine) writerRecoveryNeeded(ctx context.Context) (bool, error) {
	if w.wal == nil {
		return false, nil
	}
	if err := w.wal.lockAdmission(ctx); err != nil {
		return false, err
	}
	defer func() { w.wal.mu.Unlock() }()
	return w.wal.physical.Poisoned(), nil
}

// settleWriterForRecoveryReadLocked recovers a poisoned bufio writer and
// flushes all remaining owned bytes before recovery reads the journal. The
// caller holds w.mu. Recovery truncates only bytes beyond the last complete
// record boundary the WAL can verify on disk, then verifies that the same
// writer target accepts a probe and that the probe truncation reached the
// boundary. Bytes that never reached the file are unacknowledged and are
// discarded with the failed writer rather than guessed into the journal.
func (w *WAL) settleWriterForRecoveryReadLocked() error {
	if err := w.flushWriterForReplicationReadLocked(); err != nil {
		return err
	}
	// The journal oracle cannot settle a parked durable acknowledgement
	// from bytes that still fail the configured sync barrier. Reuse the
	// ordinary WAL durability owner while admission remains excluded.
	if err := w.syncLocked(); err != nil {
		w.physical.MarkPoisoned()
		return fmt.Errorf("wal: sync journal before accepted command recovery: %w", err)
	}
	return nil
}

// flushWriterForReplicationReadLocked makes complete records readable without
// paying for a second local sync before the receiver performs its sync.
func (w *WAL) flushWriterForReplicationReadLocked() error {
	if err := w.readyActiveLocked(); err != nil {
		return fmt.Errorf("wal: settle the journal before recovering accepted commands: %w", err)
	}
	if w.physical.Poisoned() {
		if err := w.recoverPoisonedWriterLocked(); err != nil {
			return fmt.Errorf("wal: settle the journal before recovering accepted commands: %w", err)
		}
	}
	if err := w.flushWriterLocked(); err != nil {
		if recoverErr := w.recoverPoisonedWriterLocked(); recoverErr != nil {
			return fmt.Errorf("wal: settle the journal before recovering accepted commands: %w", errors.Join(err, recoverErr))
		}
		if retryErr := w.flushWriterLocked(); retryErr != nil {
			return fmt.Errorf("wal: settle the journal before recovering accepted commands: %w", retryErr)
		}
	}
	return nil
}

// recoverPoisonedWriterLocked repairs the active journal after a failed
// buffered write so appends can resume without restarting the process. The
// caller holds w.mu.
func (w *WAL) recoverPoisonedWriterLocked() error {
	if w.config == nil || w.config.Dir == "" || w.physical.Handle() == nil {
		return errors.New("wal: writer recovery requires an active journal")
	}
	target := w.physical.Target()
	if target == nil {
		target = w.physical.Handle()
	}
	activePath := walActivePath(w.config.Dir)
	rw, err := os.OpenFile(activePath, os.O_RDWR, 0)
	if err != nil {
		return fmt.Errorf("wal: writer recovery open: %w", err)
	}
	defer rw.Close()

	info, err := rw.Stat()
	if err != nil {
		return fmt.Errorf("wal: writer recovery stat: %w", err)
	}
	size := info.Size()
	boundary, lastGoodSeq, _, clean, err := scanAtomicWALForRepairWithReader(rw, size, w.frameReader())
	if err != nil {
		return fmt.Errorf("wal: writer recovery scan: %w", err)
	}
	if clean {
		boundary = size
	}
	if boundary < 0 || boundary > size {
		return fmt.Errorf("wal: writer recovery record boundary %d outside journal size %d", boundary, size)
	}
	truncated := boundary < size
	if truncated {
		if err := rw.Truncate(boundary); err != nil {
			return fmt.Errorf("wal: writer recovery truncate to record boundary %d: %w", boundary, err)
		}
		syncErr := w.physical.Sync(rw)
		if syncErr != nil {
			return fmt.Errorf("wal: writer recovery sync truncated journal: %w", syncErr)
		}
		after, err := rw.Stat()
		if err != nil {
			return fmt.Errorf("wal: writer recovery stat after truncate: %w", err)
		}
		if after.Size() != boundary {
			return fmt.Errorf("wal: writer recovery truncate verification failed: size %d, boundary %d", after.Size(), boundary)
		}
		_, cleanSeq, _, cleanAfter, err := scanAtomicWALForRepairWithReader(rw, boundary, w.frameReader())
		if err != nil {
			return fmt.Errorf("wal: writer recovery verify truncated journal: %w", err)
		}
		if !cleanAfter {
			return fmt.Errorf("wal: writer recovery truncate verification failed: journal prefix to boundary %d is not clean", boundary)
		}
		lastGoodSeq = cleanSeq
	}
	if lastGoodSeq > w.sequence.Load() {
		// A write that reached the file as a complete record owns its
		// sequence even when its call observed the transport error before
		// publishing it in memory.
		w.sequence.Store(lastGoodSeq)
	}

	if err := w.probeRecoveredWriterLocked(rw, target, boundary); err != nil {
		w.physical.MarkPoisoned()
		return err
	}
	if err := w.loadActiveFile(); err != nil {
		w.physical.MarkPoisoned()
		return fmt.Errorf("wal: writer recovery read: %w", err)
	}
	// The writer's buffered bytes are the failed flush's bytes. The verified
	// file boundary owns everything this WAL can prove reached the journal;
	// bytes still buffered were never accepted by the file and must not be
	// presented to recovery as journal records.
	w.setWriterLocked(target)
	// A discarded buffer may have held a pending property epoch control. The
	// next buffered append writes its current epoch frame again.
	w.propertyEpochKnown = false
	w.propertyEpochError = nil
	return nil
}

// probeRecoveredWriterLocked verifies that the reset writer's target accepts
// writes after the owned record boundary was verified, then removes the probe
// and verifies the file is back at that boundary. The probe is the frame magic
// prefix so a crash before the truncation leaves a tail startup repair removes.
func (w *WAL) probeRecoveredWriterLocked(rw *os.File, target io.Writer, boundary int64) error {
	probe := []byte("WALE")
	n, writeErr := target.Write(probe)
	truncateProbe := func() error {
		truncErr := rw.Truncate(boundary)
		if truncErr != nil {
			return fmt.Errorf("truncate probe to boundary %d: %w", boundary, truncErr)
		}
		syncErr := w.physical.Sync(rw)
		if syncErr != nil {
			return fmt.Errorf("sync probe truncation: %w", syncErr)
		}
		after, statErr := rw.Stat()
		if statErr != nil {
			return fmt.Errorf("stat after probe truncate: %w", statErr)
		}
		if after.Size() != boundary {
			return fmt.Errorf("probe truncate verification failed: size %d, boundary %d", after.Size(), boundary)
		}
		return nil
	}
	if writeErr != nil || n != len(probe) {
		cause := writeErr
		if cause == nil {
			cause = io.ErrShortWrite
		}
		return fmt.Errorf("wal: writer recovery probe failed: %w", errors.Join(cause, truncateProbe()))
	}
	after, err := rw.Stat()
	if err != nil {
		return errors.Join(fmt.Errorf("wal: writer recovery probe stat: %w", err), truncateProbe())
	}
	if after.Size() != boundary+int64(len(probe)) {
		return errors.Join(fmt.Errorf("wal: writer recovery probe wrote to size %d, expected %d", after.Size(), boundary+int64(len(probe))), truncateProbe())
	}
	if err := truncateProbe(); err != nil {
		return fmt.Errorf("wal: writer recovery probe: %w", err)
	}
	return nil
}
