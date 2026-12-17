# N152-377

- [x] Reproduce on release/v1.5.6 at 6085a82b8. The WAL, Bolt and Cypher populations changed and the analyzer treated creation of a lazy sync.OnceValue wrapper as an eager call. Updating counts alone left four Cypher callers unproved.
- [x] Run TestNilFlowCapabilityFrontier and TestNilFlowCapabilityActual with WORKCENSUS_CAPABILITY_ACTUAL=1, including the WAL and mutation tests.
- [ ] Verify the combined release after integration.
