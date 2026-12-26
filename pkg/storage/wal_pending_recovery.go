// Author: N152-894 lane.
package storage

import (
	"context"
	"errors"
	"fmt"
)

// journaledAcceptedCommand is one accepted entity command whose journal record
// this recovery read: the command's own identity and the record's bytes.
type journaledAcceptedCommand struct {
	identity acceptedApplicationKey
	accepted *walAcceptedEntityCommit
	data     []byte
}

// recoverPendingEntityCommits settles the accepted entity commands whose
// journal acknowledgement failed, the way an engine restart settles them: the
// journal is the acceptance oracle. A record the journal holds is applied
// through the accepted owner the command already has, which settles its
// receipt exactly once and never journals the command again; a command the
// journal holds no record of was never accepted durably and is discarded,
// releasing its retained authority without applying anything.
//
// A parked accepted command refuses every snapshot cut and store replacement
// until it settles, and only recovery settles it, so the snapshot owner runs
// this before asking for its cut.
func (w *WALEngine) recoverPendingEntityCommits(ctx context.Context) (int, error) {
	// Recovery reads the journal and resumes native application as one cut.
	// Holding the mutation admission read lock keeps a concurrent Restore or
	// snapshot cut out for the whole replay, including the application that
	// retires the pending entry. The snapshot owner releases this hold before
	// asking for its exclusive mutation barrier, so no read-to-write upgrade
	// can deadlock.
	if err := w.mutationMu.RLockContext(ctx); err != nil {
		return 0, err
	}
	defer w.mutationMu.RUnlock()

	pending := make(map[acceptedApplicationKey]*walAcceptedEntityCommit)
	w.pendingEntityCommits.Range(func(key, value any) bool {
		accepted, ok := value.(*walAcceptedEntityCommit)
		if !ok || accepted == nil || accepted.handle == nil || !accepted.handle.parkedReceipt() {
			// A freshly registered command or one whose append is still in
			// flight has no parked receipt yet. Recovery must not inspect,
			// discard or apply it; its own append path owns the next state.
			return true
		}
		pending[key.(acceptedApplicationKey)] = accepted
		return true
	})
	if len(pending) == 0 {
		poisoned, err := w.writerRecoveryNeeded(ctx)
		if err != nil {
			return 0, err
		}
		if !poisoned {
			return 0, nil
		}
	}
	recorded, err := w.journaledAcceptedCommands(ctx, pending)
	if err != nil {
		// The journal is not yet evidence this recovery can decide from, and a
		// journal it could not read to its end may hold a later command's
		// record: this attempt applies and discards nothing.
		return 0, err
	}
	settled := 0
	var failure error
	for _, command := range recorded {
		if err := w.applyJournaledEntityCommit(ctx, command); err != nil {
			failure = errors.Join(failure, err)
			continue
		}
		settled++
	}
	for identity, accepted := range pending {
		if _, found := findJournaledCommand(recorded, identity); found {
			continue
		}
		if err := w.discardUnrecordedEntityCommit(ctx, identity, accepted); err != nil {
			failure = errors.Join(failure, err)
			continue
		}
		settled++
	}
	return settled, failure
}

// journaledAcceptedCommands reads the records the journal holds for the given
// accepted commands, in journal order. The appender's accepted bytes are
// flushed first, under the journal's own append lock: a record still in the
// appender's buffer has not reached the journal this oracle reads, so its
// absence would not yet be decisive. Holding that lock for the read keeps the
// journal it reads stable — no record can be half-appended, rotated or
// truncated while it is read — and a journal that cannot be flushed is no
// evidence at all.
func (w *WALEngine) journaledAcceptedCommands(ctx context.Context, pending map[acceptedApplicationKey]*walAcceptedEntityCommit) ([]journaledAcceptedCommand, error) {
	if err := w.wal.lockAdmission(ctx); err != nil {
		return nil, err
	}
	defer w.wal.mu.Unlock()
	if err := w.wal.settleWriterForRecoveryReadLocked(); err != nil {
		return nil, err
	}
	if len(pending) == 0 {
		return nil, nil
	}
	recorded := make([]journaledAcceptedCommand, 0, len(pending))
	seen := make(map[acceptedApplicationKey]bool, len(pending))
	// While a command is pending no snapshot can cut the journal: its record is
	// behind the last cut.
	err := w.wal.VisitEntriesAfter(ctx, w.wal.snapshotCut, func(entry WALEntry) error {
		if entry.Operation != OpEntityCommit {
			return nil
		}
		identity, ok := entityCommitIdentity(entry.Data)
		if !ok {
			return nil
		}
		accepted, wanted := pending[identity]
		if !wanted || seen[identity] {
			return nil
		}
		// The pending registry admits no second journal record for an
		// identity it holds, so this record is the command's one record.
		seen[identity] = true
		recorded = append(recorded, journaledAcceptedCommand{
			identity: identity,
			accepted: accepted,
			data:     append([]byte(nil), entry.Data...),
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("wal: read the journal for accepted command recovery: %w", err)
	}
	return recorded, nil
}

// findJournaledCommand reports the record this recovery read for identity.
func findJournaledCommand(recorded []journaledAcceptedCommand, identity acceptedApplicationKey) (journaledAcceptedCommand, bool) {
	for _, command := range recorded {
		if command.identity == identity {
			return command, true
		}
	}
	return journaledAcceptedCommand{}, false
}

// applyJournaledEntityCommit applies one command the journal holds through the
// accepted owner that already owns it, then waits for the settlement that
// releases the command's pending receipt. The accepted owner reports a command
// that was already applied without applying it again.
func (w *WALEngine) applyJournaledEntityCommit(ctx context.Context, command journaledAcceptedCommand) error {
	identity := command.identity
	var record walEntityCommitData
	if err := decodeRecoveryPayload(command.data, &record); err != nil {
		return fmt.Errorf("wal: decode accepted command %s/%s: %w", identity.namespace, identity.logicalID, err)
	}
	envelope, ops, err := record.decode()
	if err != nil {
		return fmt.Errorf("wal: decode accepted command %s/%s: %w", identity.namespace, identity.logicalID, err)
	}
	recovery, err := SubmitAcceptedEntityTransaction(ctx, w.engine, envelope, ops, nil)
	if err != nil {
		return fmt.Errorf("wal: recover accepted command %s/%s: %w", identity.namespace, identity.logicalID, err)
	}
	// The accepted owner reports the command's physical outcome. A command it
	// cannot apply stays pending with that cause; nothing is waiting for it.
	if outcome := recovery.WaitOutcome(ctx); outcome.State != CommitApplied {
		return fmt.Errorf("wal: accepted command %s/%s is not applied after recovery: %w", identity.namespace, identity.logicalID, recoveryCause(outcome.Err, ctx))
	}
	// The applied command settles through its own receipt, whose settlement
	// releases the pending registry entry the snapshot cut waits for.
	_ = command.accepted.receipt.Wait(ctx)
	if outcome := command.accepted.receipt.Outcome(); outcome.State != CommitApplied {
		return fmt.Errorf("wal: accepted command %s/%s is not applied after recovery: %w", identity.namespace, identity.logicalID, recoveryCause(outcome.Err, ctx))
	}
	return nil
}

// discardUnrecordedEntityCommit settles a parked accepted command the journal
// holds no record of. The command was never accepted durably, so recovery
// applies nothing and releases the command's retained authority with the
// discard, exactly as the restart that finds no record leaves it.
func (w *WALEngine) discardUnrecordedEntityCommit(ctx context.Context, identity acceptedApplicationKey, accepted *walAcceptedEntityCommit) error {
	engine, ok := UnwrapEngine(w.engine).(*BadgerEngine)
	if !ok {
		return fmt.Errorf("wal: accepted command %s/%s has no native owner to discard", identity.namespace, identity.logicalID)
	}
	cause := accepted.receipt.Outcome().Err
	var acceptedErr *AcceptedCommitError
	if errors.As(cause, &acceptedErr) {
		cause = acceptedErr.Err
	}
	if cause == nil {
		cause = errors.New("wal: journal holds no record of the accepted command")
	}
	if !engine.discardParkedAcceptedEntityApplication(identity, cause) {
		return fmt.Errorf("wal: accepted command %s/%s has no parked owner to discard", identity.namespace, identity.logicalID)
	}
	_ = accepted.receipt.Wait(ctx)
	if outcome := accepted.receipt.Outcome(); outcome.State != CommitDiscarded {
		return fmt.Errorf("wal: accepted command %s/%s is not discarded after recovery: %w", identity.namespace, identity.logicalID, recoveryCause(outcome.Err, ctx))
	}
	return nil
}

// recoveryCause keeps the command's own recovery cause when it has one, and
// the caller's context otherwise: a recovery that did not settle reports why.
func recoveryCause(cause error, ctx context.Context) error {
	if cause != nil {
		return cause
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("wal: recovery did not settle the accepted command")
}

// entityCommitIdentity reads the accepted identity of one journaled semantic
// record through the same projection recovery reads, falling back to the full
// record decode for any encoding that projection does not recognize.
func entityCommitIdentity(data []byte) (acceptedApplicationKey, bool) {
	if projection, ok := recoveryReceiptKey(data); ok {
		return acceptedApplicationKey{namespace: projection.namespace, logicalID: projection.logicalID}, true
	}
	var record walEntityCommitData
	if err := decodeRecoveryPayload(data, &record); err != nil {
		return acceptedApplicationKey{}, false
	}
	envelope, _, err := record.decode()
	if err != nil {
		return acceptedApplicationKey{}, false
	}
	return acceptedApplicationKey{namespace: envelope.Namespace, logicalID: envelope.LogicalTxID}, true
}
