# Guided retrieval checks

- [x] Reproduce a silently ignored request with a real Cypher call.
- [x] Require the server opt-in and an explicit request.
- [x] Select a pair from eligible search hits and retain original score columns.
- [x] Apply graph visibility and half-open time bounds at every hop.
- [x] Exercise both documented queries and compare callers.
- [ ] Complete release verification before promotion.

## Product integration
- [x] Share one guided ranking implementation across Cypher, embedded and network retrieval.
- [ ] Implement layer-preserving BFS, scoring, limits, direction and authorization checks, including continuation candidates and bridges.
- [x] Test complete results and continuation behavior, including mixed and relationship results.
- [x] Measure expansion counts and time against ordinary BFS, document examples and limits.
- [x] Keep chunked selection and bridge scoring on read-only service interfaces and verify serving ownership.

## Current release draft qualification
- [x] Rebase the existing draft onto release/v1.5.6 without changing its default-off contract.
- [x] Reproduce truncated-query field scoring, continuation shutdown lifetime, and late authorization failures on the rebased head.
- [ ] Recheck candidate, start and bridge authorization before guided path scoring and expansion.
- [ ] Use the admitted single chunk's embedding for guided field scoring.
- [ ] Keep post-fusion path selection under a service read ticket through shutdown.
- [ ] Run focused, race and affected package checks on the corrected head.
- [ ] Review exact-head duplicate-check findings and update the existing PR before readiness.
