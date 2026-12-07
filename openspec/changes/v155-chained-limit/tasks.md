# Stop chained traversal at its existing admitted-path limit

- [x] Profile the public dense LIMIT10 baseline:4.381ms/6,644,947B per request; shared chain materialization dominates allocations.
- [x] Public failing work control on unchanged release06ff26bc7e6417839baa604df4c0682ae7f953e5:17 adjacency reads despite first22-leaf branch satisfying10paths; test fails1.358s.
- [x] Prototype bounded collection through existing traverseChainedGraphYield; no new traversal algorithm or copy/visibility bypass.
- [x] Focused public controls pass1.794s: complete payloads,limited/unlimited/zero,later WHERE/WITH filters,ordered full paths,inline endpoint,bound interior,wrapped namespaces and explicit transactions.
- [ ] Independent bounded reviewer findings resolved; focused race and full affected package gate pass.
- [ ] Serial paired baseline/candidate10-cell matrix; reject material unlimited/count/top-k/endpoint regressions and retain raw measurements.
- [ ] Draft PR against release/v1.5.5 with exact source/base and focused/package evidence; no full release verification claimed.

Reuse:traverseChainedGraphYield/extendChainedGraph already own prefix,identity and relationship-reuse checks. The collector observes only final admitted paths. Reuse labelled traversal benchmark fixture by accepting testing.TB; no duplicate graph seeder. Read-count probe forwards all request fields without sorting; existing boundedPathWorkEngine changes adjacency ordering/forwarding, so it is not a transparent substitute. Local duplicate checker omitted per operator instruction; CI remains intact.
