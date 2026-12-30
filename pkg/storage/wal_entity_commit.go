package storage

import (
	"bytes"
	"context"
	"errors"
	"sync"
)

// OpEntityCommit journals one atomic accepted semantic entity transaction.
const OpEntityCommit OperationType = "entity_commit"

// OpSchemaDefinition journals one accepted schema-only Badger commit.
const OpSchemaDefinition OperationType = "schema_definition"

// OpDeletePrefix journals a completed namespace retirement at its native
// publication boundary. Recovery repeats the idempotent deletion.
const OpDeletePrefix OperationType = "delete_prefix"

type walDeletePrefixData struct {
	Prefix string `json:"prefix"`
}

type walEntityCommitData struct {
	expandedLarge bool // writer-only admission for a compacted logical record

	Payload []byte          `json:"payload"`
	Schema  *SnapshotSchema `json:"schema,omitempty" msgpack:",omitempty"`
	// Capture stores the admitted capture mode plus one; zero identifies an
	// older record whose decision was not recorded. It is WAL metadata only.
	Capture uint8 `json:"capture,omitempty" msgpack:",omitempty"`
}

// decode keeps replay admission and the accepted capture decision together.
func (record walEntityCommitData) decode() (EntityTransactionEnvelope, []Operation, error) {
	envelope, operations, err := decodeWALEntityPayload(record.Payload)
	if err != nil {
		return envelope, nil, err
	}
	if record.Capture > uint8(ChangeCaptureFull)+1 {
		return envelope, nil, ErrInvalidData
	}
	if record.Capture != 0 {
		envelope.capture = changeCaptureDecision{mode: ChangeCaptureMode(record.Capture - 1), decided: true}
	}
	return envelope, operations, nil
}

type walAcceptedEntityCommit struct {
	handle          *AcceptedEntityCommitHandle
	receipt         *CommitReceipt
	resolve         CommitReceiptOwner
	releaseMutation func()
}

// SubmitEntityCommit journals the same strict semantic record peers apply.
// Definite rejection happens before journaling; once journal I/O begins, an
// uncertain error retains accepted ownership for recovery rather than rollback.
// An ordinary prepared commit reuses the journal mutation admission its
// preparation took before the store's write barrier.
func (w *WALEngine) SubmitEntityCommit(ctx context.Context, prepared *PreparedEntityCommit, settle func(CommitOutcome)) (*CommitReceipt, error) {
	if prepared != nil {
		if admission := prepared.walMutationAdmission; admission != nil {
			if admission.owner != w {
				return nil, ErrInvalidData
			}
			return admission.transfer(ctx, prepared, settle)
		}
	}
	return w.submitEntityCommit(ctx, prepared, settle, nil)
}

// submitEntityCommit takes ownership of an optional existing mutation lease.
// This joins observed preparation to journal acceptance without recursively
// acquiring an RWMutex read lock while a restore writer may be queued.
func (w *WALEngine) submitEntityCommit(ctx context.Context, prepared *PreparedEntityCommit, settle func(CommitOutcome), releaseMutation func()) (*CommitReceipt, error) {
	defer func() {
		if releaseMutation != nil {
			releaseMutation()
		}
	}()
	if prepared == nil {
		return nil, ErrInvalidData
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// Preparation owns an immutable private operation snapshot. Encoding only
	// reads it; the exported Operations method still gives callers detached
	// images, but making that public copy here would duplicate every image.
	ops := prepared.operations
	// A durable duplicate receipt has no new mutation to journal.
	if len(ops) == 0 {
		return prepared.engine.SubmitEntityCommit(ctx, prepared, settle)
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	// The accepted owner encodes the prepared snapshot once and retains its
	// authority; every outcome below settles through that owner.
	if releaseMutation == nil {
		if err := w.mutationMu.RLockContext(ctx); err != nil {
			return nil, err
		}
		var mutationOnce sync.Once
		releaseMutation = func() { mutationOnce.Do(w.mutationMu.RUnlock) }
	}
	encoder := getValueEncoder()
	ownedByAppender := true
	defer func() {
		if ownedByAppender {
			putValueEncoder(encoder)
		}
	}()
	var early []byte
	borrow := func(room int) []byte {
		if !mayNeedLargeSemanticBuffer(ops) {
			return nil
		}
		var s semanticPropertySize
		for i := range ops {
			op := &ops[i]
			if op.Node != nil {
				s.add(op.Node.Properties)
			} else if op.Edge != nil {
				s.add(op.Edge.Properties)
			}
		}
		if estimate := s.estimate(); estimate < defaultSnapshotRecordSize || estimate <= encoder.buffer.Cap() {
			return nil
		}
		capacity := s.reservation()
		if room > capacity {
			return nil
		}
		backing := make([]byte, 0, capacity)
		encoder.buffer = *bytes.NewBuffer(backing)
		// Lend a second disjoint region to the anchor encoder only when
		// it fits the reservation already required for the transaction.
		// Both regions are cleared before any semantic codec can see them.
		n := min(capacity, 2*room)
		early = backing[:n:n]
		return early[:0]
	}
	references, err := w.wal.managedReferencesWithFrame(ctx, ops, func() error { return prepared.storeValueLimitError(ctx) }, borrow)
	clear(early)
	if err != nil {
		return nil, err
	}
	handle, payload, err := acceptEntityCommit(ctx, w.engine, EntityTransactionRequest{Prepared: prepared, VectorReferences: references}, encoder)
	if err != nil {
		return nil, err
	}
	releaseAcceptedMutation := releaseMutation
	identity := acceptedApplicationKey{namespace: prepared.Namespace(), logicalID: prepared.LogicalID()}
	// The existing WAL mutex joins registration to its closed admission cut.
	if err := w.wal.lockAdmission(ctx); err != nil {
		releaseMutation()
		handle.Discard(nil, err)
		return nil, err
	}

	receipt, resolve := NewCommitReceipt(func(outcome CommitOutcome) {
		handle.Settled()
		w.pendingEntityCommits.Delete(identity)
		releaseAcceptedMutation()
		if settle != nil {
			settle(outcome)
		}
	})
	accepted := &walAcceptedEntityCommit{handle: handle, receipt: receipt, resolve: resolve, releaseMutation: releaseAcceptedMutation}
	existing, loaded := w.pendingEntityCommits.LoadOrStore(identity, accepted)
	w.wal.mu.Unlock()
	if loaded {
		releaseMutation()
		handle.Discard(nil, nil)
		return existing.(*walAcceptedEntityCommit).receipt, nil
	}
	// The release owner decides publication; the accepted handle settles what
	// it decided. Journal entry transfers the mutation lease to the receipt.
	journalStarted, record := false, &walEntityCommitData{Payload: payload, Capture: uint8(prepared.capture.mode) + 1}
	w.wal.compactRecordProperties(record, ops, prepared.Namespace(), true)
	scratch, replay, compactReplay := compactReplayBuffers(payload, record.Payload)
	payload = replay
	err = DecidePublication(ctx, func() error {
		releaseMutation = nil
		journalStarted = true
		// For a record of more than one frame, which the standard policy
		// refuses here, the journal first asks whether the values commit
		// admission measures are within the store's value limit (NOR-412,
		// commit_admission.go). A refusal is returned as the frame refusal
		// is (walRecordRejection): nothing of the commit is journaled.
		sequence, err := w.wal.appendWithDatabase(OpEntityCommit, record, prepared.Namespace(), func() error {
			return prepared.storeValueLimitError(ctx)
		}, scratch)
		if err == nil && sequence != 0 {
			prepared.journaledWAL.Store(w.wal)
		}
		return err
	})
	if err != nil {
		var rejection *walRecordRejection
		if !journalStarted || errors.Is(err, ErrWALClosed) || errors.As(err, &rejection) {
			w.pendingEntityCommits.Delete(identity)
			handle.Discard(nil, err)
			releaseAcceptedMutation()
			return nil, err
		}
		handle.Settle(resolve, err)
		releaseAcceptedMutation()
		return receipt, nil
	}
	// The native application and its join are accepted work of the engine's
	// lifecycle owner, entered before launch and left when the goroutine
	// returns; a closing engine leaves the record to recovery. The join ends
	// that enrolment before it notifies this receipt's settlement owner, so a
	// settlement observer may re-enter Close, which joins this work.
	work := &prepared.engine.work
	if !work.Enter() {
		handle.Settle(resolve, ErrStorageClosed)
		releaseAcceptedMutation()
		return receipt, nil
	}
	ownedByAppender = false
	lease := walEntityPayloadLease{encoder: encoder, data: payload, compact: compactReplay}
	go func() {
		// Delivery and deferred cleanup call this only on this goroutine.
		// Late native observers retain the receipt, never this release guard.
		released := false
		release := func() {
			if !released {
				released = true
				work.Leave()
			}
		}
		defer release()
		ctx := work.Context()
		applyErr := lease.apply(ctx, handle)
		handle.JoinContextWithRelease(ctx, resolve, applyErr, release)
		// Settlement normally released the lease. If the attempt parked,
		// the pending registry pins the journal until recovery instead.
		releaseAcceptedMutation()
	}()
	return receipt, nil
}

// compactReplayBuffers recognizes an owned compact record written into the tail
// of its original allocation. The envelope writer, private replay copy, and
// codec input occupy disjoint regions. A registered encoder can grow its
// writer or change its input without changing the parked transaction.
func compactReplayBuffers(full, compact []byte) (*bytes.Buffer, []byte, bool) {
	n := len(compact)
	backing := full[:cap(full)]
	if n == 0 || len(backing)/3 < n || &compact[0] != &backing[len(backing)-n] {
		return nil, full, false
	}
	end := len(backing) - n
	start := end - n
	private := backing[start:end:end]
	copy(private, compact)
	return bytes.NewBuffer(backing[:0:start]), private, true
}

// walEntityPayloadLease is the worker's only reference to the serialized
// transaction. Clear both fields when its last potential reader is done.
type walEntityPayloadLease struct {
	compact bool
	encoder *valueEncoder
	data    []byte
}

func (l *walEntityPayloadLease) release() {
	putValueEncoder(l.encoder)
	*l = walEntityPayloadLease{}
}

func (l *walEntityPayloadLease) apply(ctx context.Context, h *AcceptedEntityCommitHandle) error {
	// Arbitrate on the worker, as for every other application. Close can
	// park the frame between the journal append and worker scheduling.
	if h.begin() {
		prepared := h.prepared.Load()
		l.release()
		return h.applyPrepared(ctx, prepared)
	}
	defer l.release()
	data := l.data
	if l.compact {
		var err error
		data, err = expandWALPropertyPayload(data)
		if err != nil {
			return err
		}
	}
	return h.replayContext(ctx, data)
}
