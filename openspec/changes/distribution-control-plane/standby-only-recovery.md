# Standby-only recovery contract

The operator has confirmed power-off through an independent infrastructure
console. The primary and its disk can both be unavailable. The standby must
use its own persistent graph and schema. The acknowledgement choice stays
`async` or `quorum`, and an async primary can have an acknowledged tail that
never arrived. Quorum requires standby durability for every supported graph
and schema acknowledgement.

## Failure reproduced on Linux

Both write-behind-enabled server pairs accepted eight writes and exposed them
from the standby after killing both processes and moving the primary volume
away from its configured path. The primary had accepted a uniqueness constraint.
Neither standby reported the constraint. Both refused promotion. A matching
graph projection position therefore cannot attest to the schema.

## Storage-side checkpoint and journal staging

The source pins a checkpoint after accepted mutations settle. The standby
stages that snapshot alongside native WAL batches. Each batch starts at the
previous received cursor. Journal sequence numbers may have gaps when an
append reserves a number and fails, so the reader verifies record checksums
and counts instead of treating every numeric gap as data loss. A cursor
older than retained history requires a new checkpoint.

Staging binds the source node, standby node, and source epoch to the
checkpoint. A receipt can survive process loss once the checkpoint, batch
and cursor have been synced. Recovery verifies the chain and rebuilds an
unpublished store from local input. Only the rebuilt, synced store can
report a verified materialization cursor. The live peer transport and
promotion path still need to consume those cursors.

## Required boundaries

1. Install a complete native graph-and-schema baseline with an identified
   logical cut. Reuse the native backup or pinned recovery snapshot writer
   and verify the complete stream before making the baseline eligible.
   Bind the proof to the pair, source incarnation, and starting position.
2. Ship ordered native schema changes together with graph changes after the
   cut. Cover schema-only commits, bundled schema and entity mutations,
   namespace deletion and any other mutation that affects the promoted
   graph. The graph projection consumer presently has no schema records.
   Use the storage WAL's existing accepted mutation and schema records as
   the source of truth.
3. On the standby, publish an applied boundary only with materialized data
   and schema. For quorum, wait for that boundary to be durable before
   replying. Persist the source identity and the cursor so a resend after
   process loss is idempotent. An apply error, gap, missing snapshot or
   lineage mismatch keeps the standby ineligible.
4. Consume the operator's independent fence evidence against that same
   source incarnation. Flush pending application and persist the new role
   and epoch before admitting writes. A local peer fence survives restart.
   Independent authority confirmation remains required for promotion.
5. Rejoin a former or replacement primary by seeding it from the new
   authority. Keep it out of the write path until the complete seed and
   contiguous new-epoch replay have passed validation. A divergent async
   tail must not be merged into the promoted source by position alone.

The real-server qualification must include schema created before bootstrap
and schema changed after bootstrap, each with actual constraint enforcement.
After removing access to the primary's disk, verify successful promotion,
restart of the new primary, and old-primary or replacement rejoin. Under
quorum, writes remain unacknowledged while the replacement is absent. Verify
catch-up after return in both modes with write-behind enabled.
