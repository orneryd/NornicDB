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

## Endpoint parity across queries
- [x] Compare both parsers on connected filters, correlated subqueries, selectors and writes.
- [x] Share pattern recognition across expression, query and update scopes.
- [x] Verify row identity, optional bindings, guarded mutations and selector results on both parsers.
- [x] Compare both parsers on writes and reverse matches across all four endpoint combinations.
- [x] Check focused race tests, direct ANTLR productions and query classification.
- [x] Check for duplicate code locally. Graphify ingestion failed, so review the CI results separately.

Record the package and generated grammar results on the draft PR for each tested commit.
The endpoint syntax does not add an INSERT clause or change native Bolt path encoding.

## Integration with transaction membership validation
- [x] Retain numeric ID reuse validation and referenced-relationship deletion checks under entity authority.
- [x] Reproduce the missed peer insertion after an uncontended MERGE and verify both waited and uncontended writes.
- [x] Resolve node and relationship endpoints on the comparison snapshot, including hidden ancestors.
- [x] Reconcile the release branch's scanner inventory and inspect graph callbacks flagged by the URL check.
