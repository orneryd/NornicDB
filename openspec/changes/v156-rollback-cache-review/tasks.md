# Rollback cache review for v1.5.6

- [x] Reproduce the stale compensation record on release commit `8c6f0b547`.
- [x] Compare every statically reachable function against v1.5.5 and inspect the new cache paths.
- [x] Confirm the digest with the node sizing changes and the separate large-document fix.
- [x] Refresh only the reviewed closure and its rationale.
- [x] Exercise the installed record, rejection controls, storage census and compensation routes.

## Source review

`TestInstalledRollbackPhaseRecord` failed on both `8c6f0b547` and
`2995e05bd`. To identify the drift, I compared the sorted symbol and source
hash pairs from the existing capture census using its Linux amd64 headless
configuration. Each run matched all 13 directly pinned sources.

| Source | Reachable functions | Closure prefix |
| --- | ---: | --- |
| v1.5.5 | 286 | `2bdfc64c777c` |
| `8c6f0b547` | 287 | `d4c3285f0674` |
| `2995e05bd` | 287 | `678e5200e8d3` |
| `2995e05bd` with `badger_helpers.go` from `d19dc672c` | 287 | `678e5200e8d3` |

The last two complete listings matched byte for byte.

- `issueDurableCacheScope` replaced the two-direction invalidator
  `adjCacheInvalidate` with `adjCacheInvalidateForEdge`. The physical
  projection identifies the outgoing start and incoming end on their
  respective index keys. Both directions are retired for a self-loop.
  The invalidator holds the adjacency cache lock and calls
  `deleteTypedAdjLocked` to retire postings and their byte charges.
  `invalidateEntityCaches` clears both the map and the charge when the
  scope is unknown.
- `deleteNodeReadCacheLocked` now calls the exported
  `EstimateNodeReadCacheBytes`. The estimator returns zero for nil.
  Eviction still checks for a non-nil node before charging it.
- `largeCommit.abort` and `recoverInterruptedLargeCommit` remain the only
  callers. `rollbackSince` selects the compensation lifetime.
  `restoreBatches.commitBatch` still supplies a nil journal, so the
  physical write bypasses WAL acceptance. `durableAction` revokes caches
  only after that write succeeds, before the oracle publishes the result.
  Neither new invalidation work nor sizing introduces a request context,
  additional write or additional publication decision.

## Verification

- Both failing tests passed on the corrected record. The installed-record
  test checked the two existing callers and rejected five mutations to
  the rollback site, abort route, recovery route, caller set and write helper.
  The nil-context census retained its original boundary classifications.
- All 65 tests in `testing/storagecensus` passed, including the generated
  artifact comparison and ordered-write checks.
- All 34 focused `pkg/storage` tests passed for typed adjacency, large
  commits, interrupted-commit recovery and physical cache projection.
