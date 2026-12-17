# N15-143 — Deferred SET after batched MERGE

- [x] Reproduce the growth with the Plane fixture on the release head.
- [x] Eliminate repeated scans without changing commit ordering or pending state.
- [x] Exercise create, update, deletion and transaction boundaries and repeat the profile.

## Evidence for B3

The N15-143 Plane fixture creates nodes on disk under a unique constraint and
applies SET after the batch. It checks the returned count after each commit.
The immediate SET control uses the same keys. The workload ran with four Go
workers, a 3 GiB Go memory limit and the default parser on macOS arm64.

On ac3f39832 the cost per row rose from 87.5 to 130.2 µs as the deferred
batch grew from 4,000 to 32,000 rows. The control fell from 198.6 to 195.0 µs.
The existing lookup copied and scanned the operation list backwards for each
row. After indexing create positions on demand, the same run took 80.8 and
80.3 µs per row. The control took 192.2 and 189.7 µs.

Two additional serial trials per implementation measured allocation around
BEGIN, execution and COMMIT. Times below are for the statement alone.

| 32,000 keys | Before | With index |
| --- | --- | --- |
| Deferred SET | 3.870, 3.887 s | 2.400, 2.406 s |
| Immediate SET | 5.839, 5.894 s | 5.881, 5.848 s |
| Deferred SET cumulative allocation | 1,191.12, 1,191.25 MiB | 1,194.08, 1,194.38 MiB |

The additional allocation is about 0.26%. The transaction holds positions
for live creates when a deferred lookup requires them. Adjacent updates can
still fold into the last create without building the map. The change preserves
the order and number of operations sent to the journal.

To repeat the timing test, use the three Go test files from the 8 December
N15-143 comment in pkg/cypher and run the following command.

```sh
GOMAXPROCS=4 GOMEMLIMIT=3GiB BATCHED_MERGE_SIZES=4000,32000 \
  BATCHED_MERGE_FORMS=call_merge_set,merge_set \
  go test -tags noui,nolocalllm ./pkg/cypher -run '^TestBatchedNodeMergeGrowth$' -count=1 -v -timeout=55m
```

The same timing fixture passed again with the change applied to a9ac4314e
after #2220 merged. Deferred SET took 75.9 and 75.0 µs per row. Immediate
SET took 185.0 and 182.0 µs per row. All 23 focused storage tests passed
under the race detector, including direct key visibility, deferred updates
and delete/recreate cases. The full storage suite and release verification
remain separate from these focused results.
