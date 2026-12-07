# Ordered WITH window scope correction

- [x] Reproduce public reliability failure on release06ff26bc7: UNWIND [3,1,2] AS x WITH x ORDER BY x LIMIT2 WHERE x>1 returns1 instead of2.
- [x] Fail-first regression confirms six failing scenarios on both Nornic and ANTLR routes: ascending,alias,descending,SKIP,DISTINCT,aggregation. Already-ordered and WITH-star controls pass.
- [x] Fix the canonical orderPipelineRowsWithScopes owner: retain the corresponding scope in each keyed entry and copy row/scope pairs back together; account for the additional scope reference before allocation. No new sorter or planner route.
- [ ] Fresh focused normal/race controls, including materialized ordering cancellation and existing WITH/indexed-order contracts.
- [ ] Full affected Cypher package run under noui,nolocalllm, uncached test results; report every failure and explicit skip. Full release verification remains later per maintainer gate.
- [ ] Review integrated source and aliasing/cancellation/memory ownership. Local duplicate check omitted by instruction; CI result remains separate.
- [ ] Open PR against release/v1.5.5 with milestone and exact verification record; no raw logs/reports included.
