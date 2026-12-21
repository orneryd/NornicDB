# N152-425 and N152-244: transaction index scope

- [x] Reproduce repeated node equality repair after 300 peer commits on the release base: 12,605 allocations per benchmark operation and a failing focused allocation assertion.
- [x] Reuse bounded projected node images at a pinned cut; bypass the cache after a node write lock promotes its visibility.
- [x] Reproduce node-only durable-scope coarsening that sends relationship equality lookup to a full type scan; use the relationship write floor while preserving fallback on incomplete relationship scope.
- [x] Prove an overlapping publication is inside both the pinned physical and logical BEGIN cuts before certifying current node postings; retain fallback for a logically excluded head.
- [x] Pass focused storage correctness and race checks for the changed transaction-index paths.
- [x] Measure 300-peer repeated equality seeks on release base and candidate, two serial 200-operation runs each.
- [x] Pass the full storage package on storage-source head `b69008629` (789.133 seconds); the next commit changes only Cypher tests and this checklist.
- [x] Pass fail-first and corrected public Cypher transaction controls for both reported query paths.
- [ ] Review CI duplicate findings and any PR feedback, then mark the PR ready.
