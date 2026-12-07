# Stop chained traversal at its existing admitted-path limit

- [x] Profile the public dense LIMIT10 baseline:4.381ms/6,644,947B per request; shared chain materialization dominates allocations.
- [x] Public failing work control on unchanged release06ff26bc7e6417839baa604df4c0682ae7f953e5:17 adjacency reads despite first22-leaf branch satisfying10paths; test fails1.358s.
- [x] Prototype bounded collection through existing traverseChainedGraphYield; no new traversal algorithm or copy/visibility bypass.
- [x] Focused public controls pass1.794s: complete payloads,limited/unlimited/zero,later WHERE/WITH filters,ordered full paths,inline endpoint,bound interior,wrapped namespaces and explicit transactions.
- [x] Independent reviewer completes220.545s; parent resolves its unverified row-dropping/caller leads against canonical source.
- [x] Six focused race tests pass6.483s,no failures/skips.
- [x] Full affected Cypher package passes896.431s at e279912a0:7,029top-level passes,44skips,zero failures. Source/skip inventory recorded.
- [x] Matched fixed-ID CPU/allocation profiles pass; per-request allocations remain reduced,required ownership copies retained.
- [x] Fixed-ID CBBC ten-cell paired matrix passes; dense LIMIT time-92.47%,bytes-95.16%. Longer top-k BCCB control-0.27%; no material control regression reproduced. Initial generated-ID timings retained as exploratory.
- [x] Draft PR #2099 opened against release/v1.5.5 on milestone v1.5.5 with exact source/base and focused/package evidence; no full release verification claimed.

Reuse:traverseChainedGraphYield/extendChainedGraph already own prefix,identity and relationship-reuse checks. The collector observes only final admitted paths. Reuse labelled traversal benchmark fixture by accepting testing.TB; no duplicate graph seeder. Read-count probe forwards all request fields without sorting; existing boundedPathWorkEngine changes adjacency ordering/forwarding, so it is not a transparent substitute. Local duplicate checker omitted per operator instruction; CI remains intact.

## Release-head rebase

- [x] Rebase onto069a767e09f5808b3f570fd05bac751f34f14eae after merged#2098. Runtime and Cypher test sources remain byte-identical to the prior PR head.
- [x] Resolve the generated documentation inventory by regenerating from the rebased source; preserve the merged SIMD report. Add the release-note entry.
- [x] Rebased focused race:6 passes,no skips/failures (6.556s). Shared integration with#2100 at0de592477cfc25169fb1e7ca0f32dcde2ed48c00 passes16 focused tests and18 repeated benchmark correctness cells (8.134s),then full Cypher package7,031 top-level passes/44 skips,zero failures (906.676s). Each rebased branch passes40 docs tests. Shared package qualification is not a separate individual-PR package run or full release verification.
