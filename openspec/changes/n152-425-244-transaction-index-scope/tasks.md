# N152-425 and N152-244: transaction index scope

- [x] Reproduce repeated node equality repair after 300 peer commits on the release base: 12,605 allocations per benchmark operation and a failing focused allocation assertion.
- [x] Reuse bounded projected node images at a pinned cut; bypass the cache after a node write lock promotes its visibility.
- [x] Reproduce node-only durable-scope coarsening that sends relationship equality lookup to a full type scan; use the relationship write floor while preserving fallback on incomplete relationship scope.
- [x] Prove an overlapping publication is inside both the pinned physical and logical BEGIN cuts before certifying current node postings; retain fallback for a logically excluded head.
- [x] Pass focused storage correctness and race checks for the changed transaction-index paths.
- [x] Measure 300-peer repeated equality seeks on release base and candidate, two serial 200-operation runs each.
- [x] Pass the full storage package on storage-source head `b69008629` (789.133 seconds) before the byte-budget revision.
- [x] Pass fail-first and corrected public Cypher transaction controls for the 300-peer and relationship-scope paths before the byte-budget revision.
- [x] Prove the byte-budget revision with 1,024 distinct changed nodes and an 8,192-node repeated-seek benchmark; measured post-GC retained heap is 5.16 MiB at 8,192 nodes against a conservative 6.15 MiB charge.
- [x] Pass focused storage and public Cypher correctness/race checks after removing the 512-node cap.
- [x] Re-run focused public Cypher/race checks after the final 512-byte overhead adjustment.
- [x] Regenerate the two stored-entity census artifacts and pass its package check (268.203 seconds).
- [x] Pass the full tagged storage package after the final byte-budget revision (775.747 seconds); default-tag local build is blocked by unavailable llama library.
- [ ] Review CI duplicate findings and any PR feedback, then mark the PR ready.
