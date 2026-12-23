# N152-1039 and N152-1062: stale SET-derived values

- [x] Reproduce node/relationship MERGE-wait stale values and aliased counter lost updates.
- [x] Preserve scalar/map/collect/UNWIND lineage for SET values.
- [x] Use the existing native conflict/publication owner and shared source authority.
- [x] Reject stale aliases even after an earlier own write.
- [x] Preserve provably refreshed images, direct counters, predicate-only write skew and unrelated literal writes.
- [x] Check deletion, rollback/retry and internal metadata visibility with race detection.
- [x] Correct the authority test to inspect shared admission without requiring commit completion past an earlier publication watermark.
- [x] Profile fresh-create dependencies and replace repeated origin scans with one in-place classification pass.
- [x] Verify the portable stale-alias wait across memory, durable and async storage modes, with race detection (2.506 s).
- [x] Bound aggregation metadata to the query memory account and remove quadratic provenance unions.
- [x] Release source identities when transactions close and freeze prepared authority independently of mutable transaction state.
- [x] Reproduce and fix entity-valued conditional alias lineage loss and duplicate parallel memory charging.
- [x] Confirm drained buffered deletions retain a conflict tombstone until the active reader closes.
- [x] Reuse the shared node identity authority and one allocation-free operation-source projection.
- [x] Complete final focused races (5.543 s), storage (923.554 s), Cypher (961.322 s), database (617.838 s), storage census (323.643 s), capture census (724.078 s) and vet.
- [x] Run three serial, CPU-profiled pairs of ordinary write controls against release: median latency -0.7% to +2.4%, allocation +0.10% to +0.31%.
- [x] Review CI duplicate candidate and reuse the existing explicit namespaced transaction fixture.
- [x] Reproduce the virtual schema-value regression on this PR and verify the same queries pass on the release baseline.
- [x] Distinguish factory-produced virtual values from stored negative IDs; preserve real CASE selection dependencies and ignore unrelated ID collisions.
- [x] Reproduce and fix deferred property-free relationship creation retaining virtual origin in caller/pending images.
- [ ] Complete package, census and serial performance qualification after the complete virtual-origin correction.
- [ ] Update the open release PR, review exact-head CI findings, and clean its completed workspace.

The contract covers SET value dependencies; CREATE/MERGE property-map expression
semantics are not extended here. Whole-entity BEGIN guards are conservative and
may request retries for a later fresh read. No storage/WAL migration is needed.

Virtual origin is runtime-only. Copy and physical-write tests cover propagation and
promotion; serialized node/edge bytes and in-memory header sizes remain unchanged.
The previous package timings above predate this correction and are historical evidence.

The first post-origin package/capture runs were canceled when deferred empty-edge
promotion reproduced; they do not qualify the final correction.
