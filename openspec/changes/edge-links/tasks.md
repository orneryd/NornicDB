- [x] Check the current relationship and scoped adjacency contracts.
- [x] Implement explicit relationship targets with one existing storage relation per link.
- [x] Exercise parallel, disjoint, hidden and deleted endpoints and link properties.
- [x] Confirm ordinary node matches exclude typed endpoints.
- [ ] Run release checks and record any outstanding results.

## Product integration
- [x] Distinguish node and relationship endpoints in storage and the Cypher graph model.
- [x] Exercise both directions, mixed endpoints and parallel facts through mutation and traversal.
- [x] Validate persistence, deletion, temporal eligibility and caller visibility.
- [x] Document the endpoint syntax and general temporal chains and verify the temporal example.

## Bracketed relationship endpoints
- [x] Reproduce rejection of relationships in existing endpoint positions on both parsers.
- [x] Replace the wrapper with `[r]` in both parsers and keep `(n)` node-only.
- [x] Check reads, writes, paths, scope, and ordinary node behavior.
- [x] Verify all four endpoint combinations with one shared connector type.
- [x] Update the guide and verify the draft examples through focused tests.
