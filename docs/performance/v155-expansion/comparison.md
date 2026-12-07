# Sparse/dense expanding-query baseline

All10 public-query cells passed correctness smoke (1.470s) and three serial1-second repetitions (47.746s). Sourcee3c428854 on release06ff26bc7e6417839baa604df4c0682ae7f953e5 plus additive experiment harnesses; no runtime optimization is proposed. AppleM2Max,Go1.27.4darwin/arm64, Nornic parser explicitly pinned and restored afterward, canonical in-memory Badger/namespaced engine, result cache disabled. macOS FSEvents background activity remained; timings are exploratory, not quiet-host/P99 acceptance.

## Workload and independent oracle

Each graph has273 nodes:one start,16 middle nodes,256 leaves. Leaves carry a512-byte payload. A start-to-middle layer has16R edges. Sparse middles each connect to16disjoint leaves (256S edges,256two-hop paths); dense middles connect to every leaf (4,096S edges,4,096paths). The fixture verifies physical node/edge cardinality through public queries before measurement. UNIQUE indexes cover the start/leaf IDs.

Five queries per graph:count(p),all full paths,LIMIT10full paths,ordered top10(middleID/leafID) with a deterministic tie-breaker,and a terminal leafID255 lookup returning complete paths. The indexed query has1sparse path or16dense paths; it is not a semantically equivalent replacement for enumerating all paths.

The integer-connectivity oracle requires exactly all256/4,096 unique valid middle/leaf pairs for full results. Every full path must carry3nodes,2correctly typed/directed connecting edges, valid ID properties and the complete leaf payload. The limited result may be any10valid unique paths: no unordered-result guarantee is invented. Ordered top10 must match the exact independent sequence. Indexed results must all end at255. Deep validation uses the existing canonical pathValueParts owner and runs before/after timing; measured iterations check query errors and exact row count only, so validation maps/slices are excluded from execution allocations. Seed/mutable storage is owned by canonical test fixtures and closed after each shape.

| Graph / query | Rows/request | Median ms/request | Range ms/request | Median B/request | Median allocations/request |
| --- | ---: | ---: | ---: | ---: | ---: |
| sparse/count | 1 | 0.694 | 0.666–0.694 | 792,367 | 7,034 |
| sparse/full_paths | 256 | 0.778 | 0.716–0.784 | 861,770 | 8,534 |
| sparse/limited_paths | 10 | 0.411 | 0.404–0.413 | 433,309 | 4,072 |
| sparse/ordered_top10 | 10 | 0.973 | 0.963–1.062 | 987,820 | 8,407 |
| sparse/indexed_leaf | 1 | 0.088 | 0.084–0.092 | 28,352 | 328 |
| dense/count | 1 | 9.037 | 8.931–9.394 | 12,777,111 | 99,473 |
| dense/full_paths | 4096 | 10.247 | 9.758–10.460 | 13,920,967 | 124,012 |
| dense/limited_paths | 10 | 4.381 | 4.378–4.461 | 6,644,947 | 50,416 |
| dense/ordered_top10 | 10 | 14.738 | 14.713–14.783 | 15,858,142 | 120,046 |
| dense/indexed_leaf | 16 | 0.159 | 0.158–0.159 | 112,889 | 1,182 |

## Interpretation / next experiment

LIMIT10still allocates about6.6MB on the dense graph, versus about13.9MB for all4,096full paths. count(p) also retains substantial allocation despite returning one scalar. These are measured costs, not yet a proven causal diagnosis. Profile the dense limited-path public route before a bounded runtime candidate. Top-k must retain its deterministic ordering and ties; LIMIT must preserve complete full-path values, cancellation and visibility. No byte-sharing or partial-path workaround is accepted.

No full package/race/release qualification is claimed by this baseline. No network,persistentIO,FGAC,arbitrary-depth traversal or production commit-memory guarantee is established. Local duplicate check omitted as requested; fixture/public parser,executor,storage and path-value owners reused. No second traversal algorithm was added.

Commands:
```
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155ExpansionMatrix$' -benchmem -benchtime=1x -count=1 -timeout=15m
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155ExpansionMatrix$' -benchmem -benchtime=1s -count=3 -timeout=20m
```
The dense limited-path profile passed8.306s (sample4.516ms/request,6,645,047B/request). Its process-wide sampled allocated space totals9.21GiB, including preparation/calibration/background work; this is not live heap. extendChainedGraph's join closure accounts for24.13% flat and findPaths73.33% cumulative; these shares overlap. Parent source trace found traverseChainedGraph unconditionally supplies a nil consumer to the existing yielding owner, even when match.TraversalLimit is set. A bounded follow-up will test routing that existing cap through the consumer. It must preserve prefix pruning, repeated-variable/relationship rules, bound endpoints and full returned paths. No runtime change has passed its gate yet.

Profile command: same go test command restricted to `^BenchmarkV155ExpansionMatrix$/dense$/limited_paths$`, `-benchtime=5s -count=1 -cpuprofile=/tmp/v155-expansion.cpu.pprof -memprofile=/tmp/v155-expansion.mem.pprof -o /tmp/v155-expansion-profile.test`. The raw profiles/executable remain active task-owned comparison evidence; no generated corpus or store is archived.


## Controlled LIMIT follow-up

[Draft PR #2099](https://github.com/orneryd/NornicDB/pull/2099) now qualifies a narrow seeded-chain LIMIT optimization. The [matched comparison](https://github.com/orneryd/NornicDB/blob/perf/v155-chained-limit/docs/performance/v155-chained-limit/comparison.md) uses explicit deterministic physical IDs in both arms to pin adjacency/pre-sort order. Dense LIMIT10:4.710→0.355ms and7,171,420→346,764B/request; sparse LIMIT10:0.429→0.123ms and468,255→80,649B/request. Longer ordered top-k control is unchanged within variability. Public fail-first read bound,focused race,full affected Cypher package and docs package checks pass; full release verification remains later.

The tables above retain the original generated-ID cohort at sourcee3c428854. Current benchmark source on this baseline branch now uses the same deterministic-ID fixture as the PR; runtime traversal on this branch remains the unmodified release owner. Reproduce the historical cohort at its pinned commit rather than treating the two fixture revisions as the same sample. No generated corpus/store or executable is archived.

Next: investigate chained COUNT through existing pipeline row sources and aggregate states. A read-only worker study identified the current source's explicit chain/seeded-access admission exclusions; parent must verify the downstream source-to-aggregate consumer and shared chain callback before any prototype. No COUNT shortcut or ownership bypass is accepted.

## Chained COUNT consumer follow-up

The [shared traversal-to-aggregate seam experiment](../v155-chain-aggregate-seam/comparison.md) now compares collecting and yielding consumers on the exact deterministic-ID fixture. Dense allocation falls13.57%, but paired latency increases15.17%; the adapter is not integrated into production. Full retained path/count controls, public fixture smoke and focused race pass. This is an internal adapter measurement, not an end-to-end public-query comparison or peak-memory bound. The current shared aggregate/binding owners remain unchanged.
