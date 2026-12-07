# Phase 4: fixed-population UNIQUE/MERGE

- [x] Read canonical existing transaction and concurrency fixtures; reuse memory/namespaced storage and separate session executors.
- [x] Complete existing 16-cell BEGIN/MERGE/ROLLBACK baseline twice (103.274 s); results do not isolate statement-only or commit latency and lack the new harness assertions.
- [x] Add 16-cell autocommit fixed-population matrix: 16/256-byte string keys, 1/100 input keys, rotating/hot/shared-hot matches and four-session contended updates.
- [x] Warm each executor and verify 1,000 exact unique keys before timing; assert each returned key/order and every node's exact update counter after joined workers.
- [x] All 16 fixed-population controls pass at 40 operations/cell (2.864 s); four contended-update cells pass under race at 40 operations/cell (9.070 s).
- [x] All16 cells pass three serial repetitions (73.382 s); CPU/allocation profile passes (8.546 s). Inspect canonical property-copy and commit owners before proposing any runtime change.
- [ ] Create/miss, composite key arity, persistent-engine and server-route cases remain separate; no full phase completion claimed.

No production change. Local duplicate checker omitted as instructed; canonical public operation owners reused, no alternate MERGE path added. DeepSeek job 58c016aacf764891a86bced0935b596b reviewed the two existing benchmarks read-only; graph retrieval failed DNS/init and owner suggestions require parent source verification.
