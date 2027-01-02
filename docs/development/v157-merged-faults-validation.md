# v1.5.7 merged-fault validation

The reproduction baseline is `release/v1.5.7` at
`50d0e0cecf5f762bb29454ae9f73f1eaabe2808c`. The PR verification comment records
the final checked head and base, commands, results and unexecuted checks.

## Scope

The user selected the memory-aware list ceiling from report item 6c. Embedded-only
faults 7c and 10 remain outside this fix pack. Shared Badger read-cache sizing is
unchanged: operators with several busy stores can set
`NORNICDB_BADGER_READ_CACHE_BYTES` (an integer number of bytes, shared by the
process). The first store selects that process pool's capacities.

## Explicit reproductions

| Fault | Failing behavior | Regression contract |
| --- | --- | --- |
| Temporal uniqueness, N152-1302 | Equal separately decoded datetime/time/duration values can pass constraint creation or a later write and make reopen fail. | `TestConstraintTemporalIdentity` covers UNIQUE, composite UNIQUE, NODE KEY and relationship UNIQUE; backfill, one transaction and separate transactions; equivalent/different values and reopen. |
| Async schema publication, N152-1303 | A visible new UNIQUE rule can precede pending-holder tracking. | `TestConstraintTracksPendingBeforePublication` checks native publication and three direct schema APIs, then attempts a duplicate. |
| Retired index, N152-1304 | A selected index dropped before read admission answers a complete empty result. | `TestConstraintIndexRetirementPreservesMatch` covers ordinary/shared declarations and labeled/unlabeled MATCH; the unlabeled case includes another indexed label and unindexed nodes. |
| Stale mutation populations, N152-1039 | Nine of the report's condition shapes store an old count; five reject harmless changes. Counts read before a newer lock can also be stored without conflict. | Full logical predicate, bounded-consumption, own-write, nested and conflict-commit controls; integration qualification pending. |
| Cascade retention, N152-1309 | An open cascade delete retains full relationship payloads; incomplete projection can leave old postings after late index construction/recovery. | Retained-heap, late/in-flight index, history, replay, cancellation and adjacency-conflict controls. Focused contract/race checks pass; indexed commit latency remains 3.9–9.8% slower, an unresolved draft gate. |
| List lifetime and range contracts, N152-1305/1306/1307/1313 | Ordinary borrowed-vector imports are refused; some discarded/handed-on lists are counted twice while other live outputs escape configured accounting. Quoted range and bound parameter classes differ. | Lifetime, alias/typed-input, simultaneous allocation, initial/final reduce, weak-cache release, quoted-name and parameter-class controls; integration qualification pending. |
| Reopened numeric IDs, N152-1215 | A lagging counter plus a retired highest ID allocates one number twice after reopen. | `TestFreelistReopenFloorsCountersAtRetiredNumbers` uses public node/relationship creates, deletion, prune and reopen. |
| Free-list progress, N152-1215 | Repeated creates rescan earlier free keys; rollback can make a cursor miss returned lower IDs. | Concurrent return/failure, old snapshot, Backup/Restore, WAL/prepared-commit and node/relationship uniqueness controls. |
| Cache fill after close, N152-1299 | A late fill republishes one relationship after close; the next public read returns it without an error. | `TestCacheFillCannotRepublishAfterClose` forces public read/close publication order and requires `ErrStorageClosed` plus empty cache state. |
| Verification and isolation | Lexical/URL inventories omit current source; rollback/context records drift; two fixtures lack owners; canceled rollback cleanup leaks transactions; lifecycle status expects obsolete behavior. | Refresh reviewed source records, use existing fixture/rollback owners, and test enabled head-only reclamation plus explicit disabling. |

The failing logs are preserved in the task evidence directory. Each committed
regression can be run independently; no timing-only sleeps establish its data
integrity result. Invalid/superseded probes are excluded from passing evidence.

The unresolved count fault has a [standalone 22-case reproduction](reproductions/v157-mutation-population_test.go.txt).
In a disposable checkout of the baseline or this draft, copy it to
`pkg/cypher/v157_mutation_population_reproduction_test.go`, then run:

```sh
GOMAXPROCS=3 go test -p 1 -tags noui,nolocalllm ./pkg/cypher -run '^TestPopulationWhere$' -count=1 -v
```

This command is expected to fail: nine cases store stale counts and five refuse
harmless changes on the release baseline. The file is deliberately supplied as
text while the complete correction remains outside this draft. An experimental
correction passes these 22 cases but still fails four `WITH` predicate cases and
three harmless cross-effect changes. It has not been integrated.

## Measured workloads

Machine: Apple M2 Max, 32 GiB RAM, Go 1.27.4 darwin/arm64, `GOMAXPROCS=3`.
Measurements use named baseline/current binaries and CPU profiles. Task-owned
builds are paused during accepted timing comparisons; contended samples are
identified separately and are not accepted timing evidence.

For 5,000 public transactional creates with a populated reusable-ID list, the
median node batch changes from 1,231 ms to 58.3 ms, and relationships from 1,272 ms
to 73.9 ms. Empty-list node batches change by +1.5% at 5,000 and +2.5% at 1,000,
within the observed variation. Node allocations fall from 13.24 million to
0.748 million; relationship allocations from 13.51 million to 1.019 million.
The comparison isolates free-list progress at `284129ca1` to `e08fe38e1`, after
the reopen-counter correction.

For an open cascade delete of 50,000 relationships with 1,000-byte payloads,
post-GC live-heap growth changes from about 116 MB to 37 MB without indexes, and
107 MB to 28 MB with two equality indexes. Staged estimates change from 92.2 MB
to 24.6 MB and no longer increase with the unneeded payload. These are
process-local retained-heap observations under labeled host contention, not
latency claims. This comparison starts at `e08fe38e1` (both ID fixes) and adds the
cascade correction. Commit-inclusive timing is a separate gate.

## Verification status

Focused implementation-worktree evidence is not a combined release pass. Final
integration must run affected public paths and races, the actual-base verifier,
allocation ratchet and applicable source/corpus checks. The PR result comment is
the authority for the final head's pass/fail/skip state. Local duplicate discovery
currently fails before returning candidates with a graph-service `AnalysisError`;
this supplies no clean-duplicate verdict and leaves CI duplicate analysis intact.
