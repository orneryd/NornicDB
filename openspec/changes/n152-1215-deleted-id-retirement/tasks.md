# Retire deleted entity IDs

- [x] Reproduce retained dictionary entries on the release base with positive version retention, including an expired TTL.
- [x] Run periodic cleanup for head-only stores through the existing MVCC lifecycle manager.
- [x] Preserve live heads and reader protections, and count a reader-held deletion marker in retention debt.
- [x] Prove directional adjacency cleanup before retiring an ID. Carry the proof across bounded steps and discard it when the store is replaced.
- [x] Commit retired dictionary keys and the freelist record together. Publish in-memory removal only after the commit succeeds.
- [x] Recheck numeric bindings used by stable-ID creates under final entity authority.
- [ ] Pass the focused storage tests, affected package tests, and targeted race and census checks on the final code.
- [ ] Reopen a store created by the release base and compare repeat-prune allocations and decisions.
