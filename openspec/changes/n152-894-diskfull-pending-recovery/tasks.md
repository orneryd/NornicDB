# N152-894: accepted write recovery after a full journal

- [x] Trace the WAL accepted entity commit lifecycle on the release base
      `2f02a360c`: journal append failure, `AcceptedEntityCommitHandle.park`,
      `acceptedEntityApplication`, `pendingEntityCommits`, and
      `lockExclusiveMutation`.
- [x] Reproduce the defect deterministically and fail first: an accepted entity
      command whose journal acknowledgement fails with ENOSPC stays
      `CommitRecoveryPending` (`committed-pending or unknown`), its body stays
      invisible, and every automatic snapshot tick refuses the cut forever even
      after the journal accepts writes again (`TestAcceptedEntityCommitDiskFullRecoveryWithoutRestart`,
      both scenarios failed at the "next automatic snapshot recovers the accepted
      command" condition on the unmodified base).
- [x] Settle the pending accepted command from the journal, as an engine
      restart does, through the existing accepted owner: a journaled record is
      applied by `SubmitAcceptedEntityTransaction` (never re-journaled, a
      command already applied reports its durable receipt and applies nothing);
      a command the journal holds no record of is discarded by the parked
      owner, releasing its retained authority without applying anything.
- [x] Read the journal only as evidence it can be: flush the appender's
      accepted bytes and hold the journal's append lock for the read, so no
      record is buffered, half-appended, rotated or truncated while the oracle
      is read. A journal that cannot be flushed decides nothing and leaves every
      command pending.
- [x] Keep the pending receipt's refusal for every command recovery cannot
      settle, promptly and with `ErrConflict`, and report the recovery failure
      beside that refusal instead of hiding it (`admitSnapshotCut`,
      `TestObservedWALPreservesAcceptedFailure`, whose accepted command is now
      unsettleable in-process through its native owner).
- [x] Verify the focused regression and race, the accepted commit, pending
      identity, snapshot, backup and restore focused set, the whole
      `pkg/storage` package (900.536 s, 25-minute budget) and the
      `testing/storagecensus` package (273.579 s). Generated census positions are updated for the changed owners.
- [x] Confirm the touched scopes add no new write owner: the recovery calls the
      existing accepted receipt owners and the existing journal reader.
- [ ] Parent: independent review, PR against `release/v1.5.6`, and Plane update.

## Follow-up qualification

- [x] Repair sticky buffered-writer errors without a test-side Reset, preserve
      complete acknowledged records and truncate only verified torn tails.
- [x] Exclude freshly registered/in-flight commands and serialize replay with Restore.
- [x] Worker full storage package: 965.186 s; focused race: 4.204 s;
      full storage census: 194.975 s before the parent's sync correction.
- [x] Parent correction: propagate truncation/probe sync errors and reuse
      `syncLocked` before the journal becomes the settlement oracle.
- [x] New sync-failure regression fails without the final durability barrier
      and passes with it (both journaled and unwritten command cases).
- [ ] Complete final parent race, census and package qualification.

## Scope notes

Recovery retains the existing accepted-command identity and publication owner.
Unacknowledged bytes that never reached the file are discarded when resetting
the poisoned writer; complete verified records remain available for replay.
A recovery that still cannot flush or sync decides no parked receipt. No wire
format, encryption suite or storage migration is introduced.
