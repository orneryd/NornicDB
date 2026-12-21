# Guided retrieval checks

- [x] Reproduce a silently ignored request with a real Cypher call.
- [x] Require the server opt-in and an explicit request.
- [x] Select a pair from eligible search hits and retain original score columns.
- [x] Apply graph visibility and half-open time bounds at every hop.
- [x] Exercise both documented queries and compare callers.
- [ ] Complete release verification before promotion.

## Product integration
- [x] Share one guided ranking implementation across Cypher, embedded and network retrieval.
- [x] Implement layer-preserving BFS, scoring, limits, direction and authorization checks.
- [x] Test complete results and continuation behavior, including mixed and relationship results.
- [x] Measure expansion counts and time against ordinary BFS, document examples and limits.
- [x] Keep chunked selection and bridge scoring on read-only service interfaces and verify serving ownership.
