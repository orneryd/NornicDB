# N152-652 index candidate coverage

- [x] Reproduce the uniqueness-backed label-less lookup on the current release branch.
- [x] Reproduce label disjunction with one indexed and one unindexed label.
- [x] Reproduce the transaction label-less lookup while preserving snapshot and pending-write visibility.
- [x] Correct the common candidate planning owner and verify public results, overlap deduplication, residual IN filtering, and snapshot count boundaries.
- [x] Run focused and package checks plus representative before/after benchmarks. Focused and race checks passed; 100-lookup comparisons fell 25.3→12.8 ms (unique), 54.2→7.4 ms (mixed), 28.6→16.2 ms (transaction), and 27.8→18.8 ms (covering write). The full storage package passed under the normal processor setting. The broad Cypher package remains for combined release verification because its earlier local run reached about 16 GiB RSS.
- [x] Review duplicate candidates and open one PR against `release/v1.5.6`. CI found no duplicates on the code commit in #2458.
