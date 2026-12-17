# Bound node residency while building search indexes

- [x] Replay the original HTTP and Bolt numeric-list controls. Separate the automatic search population from cache growth by repeating HTTP reads after the index is ready.
- [x] Prove the pre-fix wide-row batch and snapshot cache copies with failing tests.
- [x] Share the storage cache estimate across iterator and fallback batches. Reuse warm snapshot bodies without admitting one-pass scan misses.
- [x] Verify dimensions, vectors, concurrent point reads and memory on wide and ordinary imports.
- [x] Run focused controls and the search package suite. The original concurrent HTTP total-heap proxy still includes the intentional vector index.
- [ ] Complete the storage package suite.
