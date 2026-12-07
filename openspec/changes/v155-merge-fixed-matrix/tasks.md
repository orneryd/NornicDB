# Phase 4: fixed-population UNIQUE/MERGE

- [x] Read canonical existing transaction and concurrency fixtures; reuse memory/namespaced storage and separate session executors.
- [x] Complete existing 16-cell BEGIN/MERGE/ROLLBACK baseline twice (103.274 s); results do not isolate statement-only or commit latency and lack the new harness assertions.
- [x] Add 16-cell autocommit fixed-population matrix: 16/256-byte string keys, 1/100 input keys, rotating/hot/shared-hot matches and four-session contended updates.
- [x] Warm each executor and verify 1,000 exact unique keys before timing; assert each returned key/order and every node's exact update counter after joined workers.
- [ ] Run all correctness controls and a focused race control before timing acceptance.
- [ ] Collect repeated serial timings, CPU/allocation profiles; inspect canonical hot owners before any runtime proposal.
- [ ] Create/miss, composite key arity, persistent-engine and server-route cases remain separate; no full phase completion claimed.

No production change. Local duplicate checker omitted as instructed; canonical public operation owners reused, no alternate MERGE path added. DeepSeek job 58c016aacf764891a86bced0935b596b reviewed the two existing benchmarks read-only; graph retrieval failed DNS/init and owner suggestions require parent source verification.
