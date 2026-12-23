# Reported transaction blockers on 436ce7c84

- [x] Read the three-issue report; preserve its exact base and requested contracts.
- [x] N152-425: bound indexed repair against unrelated churn, including inflight publication and pinned negative proofs; profile and compare scaling.
- [x] N152-1062 case 1: validate no-op implicit mutations for nodes and relationships; preserve true empty/read-only fast paths.
- [x] N152-1062 case 2 / N152-1039: track mutation-controlling predicates and CREATE/MERGE property sources through all seven reported forms.
- [x] Independently verify integrated public paths, snapshot isolation, retry/rollback and focused races; complete the five affected packages, both censuses and serial benchmark controls.
- [x] Review actual duplicate evidence; open one PR against release/v1.5.6 with an explicit AC matrix.
- [x] Clean task-owned completed workspaces after readiness; retain required evidence, no archives.

- [ ] Complete the newly requested independent Radeon review and disposition any findings; release-wide file review follows separately.

Full combined release verification remains a separate integration gate. No release-readiness claim is supported while any item above is incomplete.
