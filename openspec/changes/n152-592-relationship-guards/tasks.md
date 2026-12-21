# N152-592: relationship guards after a peer commit

- [x] Reproduce the report's optional-null, optional-count, and comprehension-size guards against the current release head; confirm the existing bare-pattern control still blocks the duplicate.
- [x] Preserve the existing snapshot contract for read-only statements and optional matches unrelated to the write guard.
- [x] Scope committed relationship visibility to the relationship expression or OPTIONAL MATCH binding that decides a later CREATE.
- [x] Verify all three guard forms through the embedded executor and Bolt explicit transactions.
- [x] Complete Cypher and Bolt affected-package checks plus focused race checks. A serial optional-traversal control repeated at 40 iterations per arm stayed within 0.6% latency and had identical allocation counts.
- [ ] Review exact-head duplicate candidates and open one release PR.
