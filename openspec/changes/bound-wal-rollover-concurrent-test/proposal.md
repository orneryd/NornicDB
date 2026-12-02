# Bound concurrent WAL rollover test background work

## Required outcome

The concurrent WAL rollover regression must finish within the storage package
test budget while still proving that ordinary, batch, and buffered appenders
survive rollover alongside a completed checkpoint and retention snapshot.
The journal must retain its sequence and record assertions.

## Scope

The test previously continued issuing checkpoints every 2 ms and snapshots
every 15 ms until all appenders completed, even after each required overlap
had already been observed. On the v1.5.4 release base, the isolated test timed
out after five minutes in `small_records_entry_limit/immediate`; the same
subtest timed out on PR #2069. This change stops each background loop only
after its own call completed while an appender was still running. No WAL
production behavior or assertions change.

## Evidence

- Base `78732cf2257e7a793a55ec60cdda0f12a2d5b262`: isolated test timed out
  after five minutes in `small_records_entry_limit/immediate`.
- PR #2069 head `1f501eaad7df8949540db89903d4b1d54cd4b94e`: identical test and WAL
  source, same isolated timeout.
- With bounded loops, the isolated four-case test passed in 10.353 seconds.
- Full storage package passed in 740.580 seconds with a 15-minute timeout.
