# N152-418 and N152-423

- [x] Reproduce against release/v1.5.6 at 107565b9c. Repeated indexed reads aged the entire cache when the scan exceeded its entry limit. Even complete bodies from the same pinned snapshot paid for another point lookup.
- [x] Give a referenced entry one second chance on a pinned miss. Require the same physical read timestamp, a complete committed body and the existing proof that this snapshot has no separate embedding records before skipping the lookup. Exercise both parsers, cache churn, peer updates, C65, sidecars and field permissions.
- [ ] Confirm the affected package and review results on the PR before integration.

## Scope and safety

Only a transaction pinned to its begin-time physical and logical snapshot is eligible. Its pending writes, deletion checks, write-behind path, late pins and visibility checks retain their existing owners. Within that path, a matching nonzero engine read timestamp establishes the physical snapshot. Reuse requires a complete nonexpiring body, a committed version at or before that timestamp and the existing snapshot-wide proof that no sidecar records exist. A different snapshot goes through the Badger item lookup. Partial projections cannot satisfy a full read. The caller gets a detached node, including read provenance.

This uses the engine body cache. There is no transaction-owned retained map. The existing eviction, invalidation, close and byte limits still apply and the size estimate includes the eight-byte read timestamp. At the entry cap a pinned miss gives a recently used entry a second chance instead of aging the entire cache on one miss.

## Public path comparison

Apple M2 Max, four Go workers, result cache disabled, default 10,000 entry limit. Two runs each in base / change / change / base order for each parser. Other package checks were active. Each run warmed the query then alternated seven auto and seven explicit reads, excluding transaction control. The fixture extends the E36-R2 indexed read reproduction with a check for distinct IDs and expected document properties on all 12,000 results. The pair control counts 4,000 generated PAIRED_WITH relationships filtered by both endpoints. The production pair dataset was unavailable.

| Parser and result | Auto ms before / after | Explicit ms before / after | Explicit MiB allocated before / after | Explicit queries per second before / after |
| --- | --- | --- | --- | --- |
| Nornic count | 17.10 / 19.86 | 50.99 / 33.67 | 21.36 / 15.23 | 19.61 / 29.70 |
| Nornic rows | 28.59 / 31.81 | 58.08 / 44.44 | 32.48 / 26.36 | 17.22 / 22.50 |
| Nornic pairs | 62.08 / 65.92 | 115.07 / 103.33 | 45.95 / 40.17 | 8.69 / 9.68 |
| ANTLR count | 17.93 / 15.56 | 54.08 / 29.23 | 21.39 / 15.23 | 18.49 / 34.21 |
| ANTLR rows | 30.20 / 25.14 | 61.56 / 37.86 | 32.41 / 26.36 | 16.24 / 26.42 |
| ANTLR pairs | 59.61 / 58.17 | 108.33 / 90.61 | 45.90 / 40.17 | 9.23 / 11.04 |

Count and row timings are pooled medians. Pair timings are medians of the two run medians. Throughput is the reciprocal of median latency. Auto allocations stayed near 9.06, 20.19 and 31.58 MiB. Auto timing varied in both directions, so these runs do not establish a change in auto latency. No-node ratios remained 1.00–1.09. The maximum 2 ms sample of Go heap objects during setup and indexed reads moved 253.59 to 255.03 MiB on Nornic and 263.95 to 257.19 MiB on ANTLR. CPU samples attributed to readPinnedSnapshotNodeLocked fell from 0.78–1.05 to 0.51–0.64 seconds per fixture.

Run TestPinnedSnapshotQueryScanResistsCacheChurn and TestPinnedBodyAtCutRejectsPeerVersionAndPartialImage with the NOR160, overlay, pinned snapshot and C65 tests. Retain the generated pair control as a limit on the claim.
