# Relationship endpoint release qualification

- [x] Rebase the existing draft onto release/v1.5.6.
- [x] Reproduce native-write and constraint-creation ALLOWED-policy bypasses for typed relationship endpoints.
- [ ] Enforce endpoint policies in direct, transactional and schema-validation paths.
- [ ] Verify policy behavior across public Cypher, storage, persistence and restricted views.
- [ ] Run focused, race and affected package checks on the corrected head.
- [ ] Review exact-head duplicate-check findings and update the existing PR before readiness.

## Follow-up to review 8132360127

- [x] Rebase onto release/v1.5.7 and adapt the incident header read.
- [x] Reproduce concurrent MERGE, MATCH uniqueness, count, permission, CSV and expression failures.
- [x] Check nested detach, self-reference and concurrent deletion.
- [x] Verify typed path rendering, downgrade and reserved identities.
- [x] Measure open and bound shortest paths, bounded reads, counts and ordinary deletion.
- [x] Verify the combined changes with focused race tests and review the four candidates on b00756fe5.
- [ ] Confirm the release package checks after the shared index-retirement fixture fix in #2551. Local duplicate ingestion failed, so current-head CI duplicate analysis remains separate.

## Evidence use follow-up

- [x] Resolve typed endpoints before ranked filtering and during result projection.
- [x] Preserve relationship identities in Bolt standalone, list, map and path values.
- [x] Use the connector key index and expand from either bound endpoint.
- [x] Verify public paths, visibility, query plans and ordinary relationship controls.
- [x] Document use and limits. Leave dependent traversal and revision predicates separate.
