# Reconstruct an answer before and after a correction

Run from the repository root.

```sh
go test -v -count=1 ./experiments/evidence/history
```

Two reports initially name different sensors. Later we learn they came from one sensor for a specific time interval. The test asks about the same day at different points in the recording history, then adds a dispute and a withdrawal. It repeats the reads after closing and reopening a temporary database.

`Append` uses a single parameterized MERGE per version. `At` uses existing embedded Cypher to select versions applicable on a day, then resolves the latest known version per report. A later assertion applies from its start up to but excluding its stop. Outside that range, earlier evidence can remain applicable. Conflicting latest versions at the same tick fail the read. A withdrawal supersedes the prior report inside its interval.

Use a dedicated database, one trusted writer and a monotonically advancing recording sequence. Exact retries reuse a version. The writer owns sequencing and origin verification. Backdating the recording tick can change an earlier answer. This example assumes retained, authorized application records. It provides no general transaction-time, multi-writer, deletion or crash-recovery guarantee.

See [the canonical ledger guide](../../../docs/user-guides/canonical-graph-ledger.md) for graph modeling choices and [the MVCC guide](../../../docs/user-guides/historical-reads-mvcc-retention.md) for physical version retention.
