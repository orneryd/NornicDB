# Native scalar ordering dispatch

The current-release candidate reduces native integer/string ordered-window latency by33.99%/40.47% and dense ordered graph top-ten latency by16.58% on this Mac. Focused/race and affected-package qualification are pending. No full release-verifier pass is claimed.

## Change and comparison ownership

The existing `compareValuesForSort` admits only pairs of concrete `int64` or concrete `string` after null handling, reusing existing `compareInt64` and `compareStrings`. General signed-integer comparison also reuses `compareInt64`; `compareStrings` uses standard bytewise `strings.Compare`. The redundant later native-string branch is removed. Sorting remains the same stable, cancellable, materialized operation. No new sorter, heap, API, storage format, configuration or result-ownership change is introduced.

Mixed and named types retain general classification. Native strings are not temporal/point carriers, and numeric conversion does not parse text. Nulls, mixed signed/unsigned and integer/float comparisons, NaN and signed-zero rules retain their existing owners. Shared string comparison also serves entity/map-key ordering; existing consumer tests are part of qualification.

A direct-call prototype on the same release measured integer0.877ms, string0.901ms and dense ordered graph12.855ms. Shared-owner results below retain comparable gains without overlapping typed comparison logic. These are separate serial cohorts, not evidence of a small difference between variants. Read-only review completed in149.7s without a semantic blocker. Parent inspection verified conversion/named-type contracts and applied helper reuse. Graph retrieval was incomplete; no clean graph verdict is claimed. Local duplicate execution is omitted by maintainer instruction; CI analysis remains intact and pending.

## Current-release comparison

Base `069a767e09f5808b3f570fd05bac751f34f14eae` includes merged#2098. Candidate runtime head `cde55584be419758d9eed3f693ce55998ab1645e`. Apple M2 Max, Darwin arm64, Go1.27.4, `noui,nolocalllm`, default Nornic parser, query cache disabled, canonical namespaced in-memory Badger. Baseline overlays all three changed runtime files with exact release originals; identical fixtures/oracles are present in both binaries. Four serial CBBC arms,1s per cell, cover21 workloads and84 measured cells. Every cell checks output before/after timing; scalar windows verify every returned value inside timing.

| Workload | Baseline median | Candidate median | Change |
| --- | ---: | ---: | ---: |
| sparse/ordered_top10 | 0.969 ms | 0.884 ms | -8.74% |
| dense/ordered_top10 | 15.196 ms | 12.676 ms | -16.58% |
| int64 | 1.360 ms | 0.898 ms | -33.99% |
| float | 1.519 ms | 1.540 ms | +1.38% |
| string | 1.542 ms | 0.918 ms | -40.47% |

Allocation counts are unchanged; byte differences are sampling noise. Existing ordering-owner cells at1k/100k rows, sorted/reverse/random/tied, improve65.85–84.99%. Bytes/op measures allocation traffic, not peak live heap or RSS.

## Longer control investigation

The short matrix measured dense count+13.35% and sparse full paths+5.45%. Matched5s dense-count CPU/allocation profiles subsequently measured9.625ms baseline versus9.424ms candidate,103,586 allocations/op for both. This query does not sort; profiles show traversal/context/map/allocation work. A separate8-arm BCCB/BCCB follow-up ran the four count/full-path controls serially,3s per cell, four observations per arm:

| Control | Baseline median | Candidate median | Change |
| --- | ---: | ---: | ---: |
| sparse/count | 0.710 ms | 0.749 ms | +5.48% |
| sparse/full_paths | 0.758 ms | 0.794 ms | +4.70% |
| dense/count | 9.740 ms | 9.563 ms | -1.81% |
| dense/full_paths | 10.787 ms | 10.476 ms | -2.89% |

Observed control ranges overlap:

- sparse/count: baseline 0.687–0.769 ms; candidate 0.703–0.799 ms.
- sparse/full_paths: baseline 0.742–0.761 ms; candidate 0.742–0.815 ms.
- dense/count: baseline 9.347–10.501 ms; candidate 9.196–10.260 ms.
- dense/full_paths: baseline 10.175–11.774 ms; candidate 10.169–11.090 ms.

The earlier dense-count slowdown did not reproduce at that magnitude. Overlapping controls do not prove universal equivalence. macOS indexing/media/FSEvents activity was present; these are mean timings, not quiet-host tail-latency, peak-memory, persistentIO, restricted-search or other-platform guarantees.

## Historical prototype

The earlier direct native-pair prototype on release06ff26bc7 used12 serial BCCB arms,2s per cell,six observations per arm. Integer/string windows improved32.35%/40.68%; sparse/dense ordered graph top ten improved12.72%/16.61%. Float/full-path control ranges overlapped. These historical results support the direction but do not qualify the current shared-owner candidate or updated dependencies.

## Correctness and reproduction

`TestV155OrderDispatchPublicControls` checks complete integer/float/string windows,signed limits,adjacent integers above2^53,nulls,duplicates and stable ties. `TestV155NativeScalarDispatchBoundaries` checks Unicode,empty/prefix/NUL strings,numeric/date/duration-looking strings remaining text,mixed scalar ranks and columns. Both baseline and candidate pass these public controls.

Use committed `BenchmarkV155OrderDispatchPublic` and existing `BenchmarkNor20OrderPipelineRowsWorkloads`. The graph matrix temporarily borrows deterministic-ID `BenchmarkV155ExpansionMatrix` from PR#2099,without duplicating it in this PR. Build both binaries before serial timing,then use `-run '^$' -benchmem -benchtime=1s -count=1`; longer controls use3s and the8-arm sequence above. Raw timings,profiles,source receipts and overlays remain local lab evidence; only this pertinent report is added to the PR. Temporary fixtures/executables are removed without archives after qualification.

Separate [#2099](https://github.com/orneryd/NornicDB/pull/2099) owns chained LIMIT and [#2100](https://github.com/orneryd/NornicDB/pull/2100) owns ordered-WITH row/scope reliability. Both are rebased and passed their combined package gate; neither is included in this candidate's runtime source.

## Verification

Focused/race,full affected Cypher package and docs results pending on the frozen candidate. Full release verification remains a later integrated gate.
