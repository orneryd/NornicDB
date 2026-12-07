# Ordered WITH window scope correction

- [x] Reproduce public reliability failure on release06ff26bc7: UNWIND [3,1,2] AS x WITH x ORDER BY x LIMIT2 WHERE x>1 returns1 instead of2.
- [x] Fail-first regression confirms six failing scenarios on both Nornic and ANTLR routes: ascending,alias,descending,SKIP,DISTINCT,aggregation. Already-ordered and WITH-star controls pass.
- [x] Fix the canonical orderPipelineRowsWithScopes owner: retain the corresponding scope in each keyed entry and copy row/scope pairs back together; account for the additional scope reference before allocation. No new sorter or planner route.
- [x] Fresh final normal/race controls:10 top-level passes each,no failures/skips;1.511s normal and3.310s race. Includes non-key/incoming-scope binding filters,tied/multiple order terms,result columns,materialized ordering cancellation/exact memory boundary and existing WITH/indexed-order contracts.
- [x] Fresh affected Cypher package at99ade141d:7,030 top-level passes,44 skips,zero failures;186,936 named passes/55 skips including subtests;920.686s. Full release verification remains later per maintainer gate.
- [x] Parent and read-only DeepSeek review8c7a4b49a2b84944943bf6b019f617e3 checked shared-owner reuse,aliased rows/scopes,cancellation and the additional8-byte reference charge. Full caller inventory found the owner benchmark reused sorted scopes; reset scope headers per input and validate the final timed result. All eight owner workloads pass two iterations and final-output validation at7a5be90b5; the10 focused tests pass again (combined run7.087s). The only Go delta after the full package is the independently verified benchmark-body correction; product source and unit test cases are unchanged. Local duplicate execution omitted by instruction; graph retrieval incomplete and CI result remains separate.
- [x] Open PR#2100 against release/v1.5.5 with its milestone and exact verification record; no raw logs/reports included.

## Release-head rebase

- [x] Rebase onto069a767e09f5808b3f570fd05bac751f34f14eae after merged#2098. The redundant generated-inventory commit is superseded by the release inventory; all Cypher runtime/test sources remain byte-identical to the previous PR head.
- [x] Rebased focused race:10 passes,no skips/failures (3.255s). Shared integration with#2099 at0de592477cfc25169fb1e7ca0f32dcde2ed48c00 passes16 focused tests and18 repeated benchmark correctness cells (8.134s),then full Cypher package7,031 top-level passes/44 skips,zero failures (906.676s). Each rebased branch passes40 docs tests. This is shared affected-package qualification; individual full-package and full release verification were not rerun separately.
