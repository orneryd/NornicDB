package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/dgraph-io/badger/v4"
)

// Recovery retains one batch plus the record currently being decoded, rather
// than every unflushed commit in the WAL. A single larger commit remains atomic
// and is applied alone; this is a batching target, not an allocator limit.
const bufferedRecoveryBatchBytes int64 = 8 << 20

// RecoverBufferedCommits replays accepted semantic transactions and write-behind
// commits that were acknowledged
// into the WAL but never reached Badger before a crash lost the in-memory
// buffer. It runs at engine open, after both the engine and the WAL are
// constructed and before the engine serves traffic.
//
// Idempotency: every flushed generation writes a per-commit flush marker key
// (prefixBufferedFlush) inside the same Badger transaction as its data, so a
// commit whose marker exists has already been applied and is skipped. A
// replayed commit writes its own marker in the same transaction that applies
// it, so a subsequent restart skips it too.
//
// Derived counts are rebuilt after replay rather than re-applying the stored
// deltas: crash recovery is rare, and the authoritative rebuild is the same
// recovery boundary the sync path uses.
func RecoverBufferedCommits(engine Engine, wal *WAL) (int, error) {
	return recoverAcceptedCommits(engine, wal, walForeignImport, nil)
}

// RecoverBufferedCommitsAtOpen replays both accepted record kinds and is exclusively the constructor's recovery of a
// store's own configured WAL directory, before traffic. That structural authority
// preserves unstamped historical upgrades; a foreign-populated store cannot use it.
func RecoverBufferedCommitsAtOpen(engine Engine, wal *WAL) (int, error) {
	return RecoverBufferedCommitsAtOpenAfter(engine, wal, nil)
}

// RecoverBufferedCommitsAtOpenAfter replays accepted records newer than a
// durable storage replacement boundary. A native restore replaces the physical
// receipts that older WAL records refer to; those records belong to the prior
// store and must not be submitted against the restored image. Later accepted
// records still receive normal crash recovery. A nil restore means that none has
// replaced the store.
func RecoverBufferedCommitsAtOpenAfter(engine Engine, wal *WAL, restore *NativeRestore) (int, error) {
	return recoverAcceptedCommits(engine, wal, walOwnDirectoryAtOpen, restore)
}

// recoverAcceptedCommits runs every phase step on the engine's own work
// context: that is the lifetime which owns recovery, it is alive for as long as
// the engine admits helpers (the lease below proves it), and only BeginStop
// cancels it. A stopping engine therefore ends recovery visibly instead of
// letting it outlive its owner on an unowned root, while ordinary open-time
// recovery keeps the same unbounded completion it always had.
func recoverAcceptedCommits(engine Engine, wal *WAL, authority walPropertyAuthority, restore *NativeRestore) (int, error) {
	b, ok := engine.(*BadgerEngine)
	if !ok || b == nil || wal == nil {
		return 0, nil
	}
	var afterSeq uint64
	if restore != nil {
		afterSeq = restore.Through
	}
	if authority == walOwnDirectoryAtOpen {
		// The store was flushed and synced at the cut of the snapshot before its
		// journal was retired. Without retention those records are gone; what
		// retention keeps is history, and the store does not need it.
		wal.mu.Lock()
		afterSeq = max(afterSeq, wal.snapshotCut)
		wal.mu.Unlock()
	}
	// NewWAL has already selected the frame cipher. Keep validation, torn-tail
	// handling, and replay on that same authenticated read path.
	frameReader := walFrameReader{cipher: wal.cipher}
	if err := validateWALFormat(wal.config.Dir, WALValidateCurrent, nil, frameReader); err != nil {
		return 0, err
	}
	// The batch reader retains engine state through import, physical apply
	// and count repair. Close rejects later admissions and waits for this lease.
	_, err := b.beginHelperTxn()
	if err != nil {
		return 0, err
	}
	defer b.work.Leave()
	if restore != nil {
		wal.RecordNativeRestore(*restore)
	}
	// The acknowledged writes this recovery must complete keep the engine
	// owner's context without its cancellation: an accepted write is drained
	// by this uncancellable waiter, not by a flusher that may already have
	// returned.
	if err := b.FlushWriteBehind(context.WithoutCancel(b.work.Context())); err != nil {
		return 0, fmt.Errorf("wal: complete preceding writes before recovery: %w", err)
	}

	// A kill -9 can leave a torn tail record at EOF. Truncate it back to
	// the last good boundary before reading (the same conservative repair
	// the snapshot+WAL recovery path runs).
	activePath := walActivePath(wal.config.Dir)
	_, _, _ = repairWALTailWithReader(activePath, defaultWALLogger{}, frameReader)

	var pending []bufferedCommit
	var historicalNumericAliases map[walNumericToken]string
	var pendingBytes int64
	replayed := 0
	var visited atomic.Int64
	if authority == walOwnDirectoryAtOpen {
		step := BeginStartStep(wal.walLog, "looking for commits of the journal that the store lacks",
			func() []any { return []any{"records", visited.Load()} }, walFolderSize(wal.config.Dir)...)
		defer step.End()
	}
	var schemaImages map[string]SnapshotSchema
	rememberSchema := func(schema SnapshotSchema) {
		if schemaImages == nil {
			schemaImages = make(map[string]SnapshotSchema)
		}
		schemaImages[schema.Namespace] = schema
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		if err := b.applyBufferedCommits(pending); err != nil {
			return fmt.Errorf("wal: replaying %d buffered commits: %w", len(pending), err)
		}
		replayed += len(pending)
		clear(pending)
		pending = pending[:0]
		pendingBytes = 0
		return nil
	}
	err = visitWALEntriesAfterFromDir(b.work.Context(), wal.config.Dir, afterSeq, frameReader, func(entry WALEntry) error {
		visited.Add(1)
		if authority == walOwnDirectoryAtOpen {
			switch entry.Operation {
			case OpSchemaDefinition:
				var schema SnapshotSchema
				if err := decodeRecoveryPayload(entry.Data, &schema); err != nil {
					return err
				}
				if schema.Namespace == "" || schema.Namespace != entry.Database {
					return fmt.Errorf("wal: invalid schema namespace %q: %w", schema.Namespace, ErrInvalidData)
				}
				rememberSchema(schema)
				return nil
			case OpDeletePrefix:
				// The retirement supersedes an earlier definition in this
				// namespace even when this store already applied the retirement.
				delete(schemaImages, entry.Database)
			}
		}
		if entry.Operation == OpEntityCommit {
			// Keep the existing streaming replay owner: an earlier physical
			// batch must finish before this semantic record can inspect its
			// same-commit logical receipt.
			if err := flush(); err != nil {
				return err
			}
			var schema *SnapshotSchema
			envelope, ops, err := b.unappliedEntityRecord(entry.Data, authority, &schema)
			if err == nil && authority == walOwnDirectoryAtOpen && schema != nil {
				if schema.Namespace == "" || schema.Namespace != entry.Database {
					return fmt.Errorf("wal: invalid entity schema namespace %q: %w", schema.Namespace, ErrInvalidData)
				}
				rememberSchema(*schema)
			}
			if err != nil || len(ops) == 0 {
				return err
			}
			if authority == walOwnDirectoryAtOpen {
				repaired, err := b.recoverCreateReceipt(envelope, ops)
				if err != nil || repaired {
					return err
				}
			}
			// Recovery applies an already accepted record physically, as the
			// existing buffered replay does; it must not emit a fresh ACK or
			// append another buffered record while visiting this WAL.
			envelope.Mode = CommitModeDirect
			accepted, err := SubmitAcceptedEntityTransaction(b.work.Context(), b, envelope, ops, nil)
			if err != nil {
				return err
			}
			if outcome := accepted.WaitOutcome(b.work.Context()); outcome.Err != nil {
				return outcome.Err
			}
			replayed++
			return nil
		}
		if entry.Operation != OpBufferedCommit {
			return nil
		}
		data, err := decodeBufferedWALRecord(entry)
		if err != nil {
			return err
		}
		if data.TxID == "" {
			return nil
		}
		marker, err := b.observeBufferedCommitReceipt(b.work.Context(), bufferedReceiptRead{namespace: data.Namespace, txID: data.TxID, logicalID: data.LogicalTxID})
		if err != nil {
			return fmt.Errorf("wal: failed to check flush marker for %q: %w", data.TxID, err)
		}
		if marker.present {
			return nil // each remaining record supplies its own authority
		}
		if authority == walOwnDirectoryAtOpen && len(data.NumericBindings) == 0 {
			if historicalNumericAliases == nil {
				historicalNumericAliases = make(map[walNumericToken]string)
			}
			data.numericAliases = historicalNumericAliases
		}
		c, err := b.importBufferedWALRecord(b.work.Context(), &data, authority)
		if err != nil {
			return err
		}
		bytes := estimateBufferedCommitBytes(&c)
		if len(pending) > 0 && bytes > bufferedRecoveryBatchBytes-pendingBytes {
			if err := flush(); err != nil {
				return err
			}
		}
		pending = append(pending, c)
		pendingBytes += bytes
		if pendingBytes >= bufferedRecoveryBatchBytes {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err == nil {
		for _, schema := range schemaImages {
			if err = b.restoreAcceptedSchemaAtOpen(b.work.Context(), schema); err != nil {
				break
			}
		}
	}
	if replayed == 0 {
		return 0, err
	}
	// Count repair is the recovery boundary's own completion: it must finish
	// for the batches already applied, so it keeps the owner context without
	// its cancellation.
	return replayed, b.completeRecoveredCounts(context.WithoutCancel(b.work.Context()), err)
}

type schemaRecoveryKey struct{}

// Compare only the last accepted image for each namespace. Installing
// superseded constraints against today's data can reject a healthy store.
func (b *BadgerEngine) restoreAcceptedSchemaAtOpen(ctx context.Context, schema SnapshotSchema) error {
	var identical bool
	err := b.withView(func(txn *badger.Txn) error {
		item, err := txn.Get(schemaKey(schema.Namespace))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			identical = bytes.Equal(value, schema.Definition)
			return nil
		})
	})
	if err != nil || identical {
		return err
	}
	return restoreSnapshotSchema(context.WithValue(ctx, schemaRecoveryKey{}, b), b, schema)
}

// completeRecoveredCounts is the completion owner for physical WAL recovery.
// Transported records carry entity bodies, not destination-local count deltas.
// Reconcile once per recovery batch, including a partially applied batch whose
// later record failed, rather than scanning the store for every WAL record.
func (b *BadgerEngine) completeRecoveredCounts(ctx context.Context, recoveryErr error) error {
	// A final semantic bulk record may itself be acknowledged into the buffer.
	// Count verification reads physical bodies, so finish those accepted writes
	// before reconciling their derived metadata.
	if err := b.FlushWriteBehind(ctx); err != nil {
		return errors.Join(recoveryErr, fmt.Errorf("wal: complete recovered writes: %w", err))
	}
	// The transported records carry no count deltas, while a semantic record
	// replayed beside them appends its own. Folding cannot reconcile the two:
	// the semantic delta describes a body the transport already changed without
	// a matching delta, so the sum underflows. The authoritative recount below
	// is this boundary's accounting, so it supersedes the replayed delta set
	// instead of folding it.
	for _, kind := range []byte{countDeltaKindLabel, countDeltaKindEdgeType} {
		if discardErr := b.discardCountDeltas(ctx, kind); discardErr != nil {
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("wal: discard replayed derived-count deltas: %w", discardErr))
		}
	}
	// Rebuild the derived counts from committed entities so readers never
	// observe committed entities without their counts.
	// Completed batches remain durable if a later record fails. Repair their
	// counts as well, while preserving the original recovery failure.
	read, readErr := b.checkStore(ctx, storeChecks{labels: true, types: true})
	if readErr != nil {
		return errors.Join(recoveryErr, fmt.Errorf("wal: recount after recovery: %w", readErr))
	}
	if countErr := b.ensureStartupLabelCounts(ctx, false, false, read); countErr != nil {
		recoveryErr = errors.Join(recoveryErr, fmt.Errorf("wal: rebuild label counts after recovery: %w", countErr))
	}
	if countErr := b.ensureEdgeTypeCountsOnOpen(ctx, false, read); countErr != nil {
		recoveryErr = errors.Join(recoveryErr, fmt.Errorf("wal: rebuild edge-type counts after recovery: %w", countErr))
	}
	return recoveryErr
}
