# Native scalar ordering dispatch

The current-release candidate reduces native integer/string ordered-window latency by 33.99%/40.47% and dense ordered graph top-ten latency by16.58% on this Mac. Focused/race and affected-package checks pass. This remains a draft for sparse-count performance and the equality-owner reuse comparison. No full release-verifier pass is claimed.

## Change and comparison ownership

The existing `compareValuesForSort` admits only pairs of concrete `int64` or concrete `string` after null handling, reusing existing `compareInt64` and `compareStrings`. General signed-integer comparison also reuses `compareInt64`; `compareStrings` uses standard bytewise `strings.Compare`. The redundant later native-string branch is removed. Sorting remains the same stable, cancellable, materialized operation. No new sorter, heap, API, storage format, configuration or result-ownership change is introduced.

Mixed and named types retain general classification. Native strings are not temporal/point carriers, and numeric conversion does not parse text. Nulls, mixed signed/unsigned and integer/float comparisons, NaN and signed-zero rules retain their existing owners. Shared string comparison also serves entity/map-key ordering; existing consumer tests are part of qualification.

A direct-call prototype on the same release measured integer 0.877ms, string 0.901ms and dense ordered graph 12.855ms. Shared-owner results below retain comparable gains without overlapping typed comparison logic. These are separate serial cohorts, not evidence of a small difference between variants. Read-only review completed in 149.7s without a semantic blocker. Parent inspection verified conversion/named-type contracts and applied helper reuse. Graph retrieval was incomplete; no clean graph verdict is claimed. Local duplicate execution is omitted by maintainer instruction; CI analysis remains intact and pending.

## Current-release comparison

Base `069a767e09f5808b3f570fd05bac751f34f14eae` includes merged #2098. Candidate runtime head `cde55584be419758d9eed3f693ce55998ab1645e`. Apple M2 Max, Darwin arm64, Go1.27.4, `noui,nolocalllm`, default Nornic parser, query cache disabled, canonical namespaced in-memory Badger. Baseline overlays all three changed runtime files with exact release originals; identical fixtures/oracles are present in both binaries. Four serial CBBC arms, 1s per cell, cover 21 workloads and 84 measured cells. Every cell checks output before/after timing; scalar windows verify every returned value inside timing.

| Workload | Baseline median | Candidate median | Change |
| --- | ---: | ---: | ---: |
| sparse/ordered_top10 | 0.969 ms | 0.884 ms | -8.74% |
| dense/ordered_top10 | 15.196 ms | 12.676 ms | -16.58% |
| int64 | 1.360 ms | 0.898 ms | -33.99% |
| float | 1.519 ms | 1.540 ms | +1.38% |
| string | 1.542 ms | 0.918 ms | -40.47% |

Allocation counts are unchanged; byte differences are sampling noise. Existing ordering-owner cells at 1k/100k rows, sorted/reverse/random/tied, improve 65.85–84.99%. Bytes/op measures allocation traffic, not peak live heap or RSS.

## Longer control investigation

The short matrix measured dense count +13.35% and sparse full paths +5.45%. Matched 5s dense-count CPU/allocation profiles subsequently measured 9.625ms baseline versus9.424ms candidate,103,586 allocations/op for both. This query does not sort; profiles show traversal/context/map/allocation work. A separate 8-arm BCCB/BCCB follow-up ran the four count/full-path controls serially, 3s per cell, four observations per arm:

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

The earlier direct native-pair prototype on release 06ff26bc7 used 12 serial BCCB arms, 2s per cell,six observations per arm. Integer/string windows improved 32.35%/40.68%; sparse/dense ordered graph top ten improved 12.72%/16.61%. Float/full-path control ranges overlapped. These historical results support the direction but do not qualify the current shared-owner candidate or updated dependencies.

## Correctness and reproduction

`TestV155OrderDispatchPublicControls` checks complete integer/float/string windows,signed limits,adjacent integers above 2^53,nulls,duplicates and stable ties. `TestV155NativeScalarDispatchBoundaries` checks Unicode,empty/prefix/NUL strings,numeric/date/duration-looking strings remaining text,mixed scalar ranks and columns. Both baseline and candidate pass these public controls.

Use committed `BenchmarkV155OrderDispatchPublic` and existing `BenchmarkNor20OrderPipelineRowsWorkloads`. The graph matrix temporarily borrows deterministic-ID `BenchmarkV155ExpansionMatrix` from PR #2099,without duplicating it in this PR. Build both binaries before serial timing,then use `-run '^$' -benchmem -benchtime=1s -count=1`; longer controls use 3s and the 8-arm sequence above. Raw timings,profiles,source receipts and overlays remain local lab evidence; only this pertinent report is added to the PR. Temporary fixtures/executables are removed without archives after qualification.

Separate [#2099](https://github.com/orneryd/NornicDB/pull/2099) owns chained LIMIT and [#2100](https://github.com/orneryd/NornicDB/pull/2100) owns ordered-WITH row/scope reliability. Both are rebased and passed their combined package gate; neither is included in this candidate's runtime source.

## Verification

Checked head `410d1932983e1a735c8138048e4f59259891e8dd`, base `069a767e09f5808b3f570fd05bac751f34f14eae`:

- Focused: 30 top-level tests pass, no skips/failures, 3.655s.
- Focused race: 30 pass, no skips/failures, 19.621s.
- Fresh complete Cypher package: 7,030 top-level passes, 44 top-level and 11 nested subtest skips (55 skip events), no failures, 923.025s.
- Fresh complete converter package: 66 pass, no skips/failures, 1.607s.
- Node 24 docs graph/prepare and 40 docs tests pass. The initial npm test invocation omitted VERIFY_BASE and failed maintenance-scope routing; the corrected release-base invocation passed.

The first complete Cypher run on cb87cf258 finished with 7,029 passes, 44 skips and one NumericInputOwnership guard failure. After source/consumer review, the concrete native-pair specialization was added to the existing exact-hash inventory, with its behavior and tests recorded. The guard remains unchanged and rejects future unreviewed function changes. The fresh complete run includes the passing guard across all 71 frozen contracts. This inventory correction changes no runtime Go source; measured cde55584b and checked 410d19329 have byte-identical Cypher runtime and tests.

Commands use `go test -json -p 1 -parallel 4 -tags noui,nolocalllm`, `-count=1`, and `-timeout=60m` for `./pkg/cypher ./pkg/convert`; focused/race runs add the recorded 30-test filter and `-timeout=30m`. Exact commands and all 55 skip names/reasons are recorded in the PR verification comment. These are affected-package checks, not full release verification.

## CI reuse review and next experiment

CI's advisory scanned cb87cf258 against 069a767e0. Production Go source is unchanged at the checked head, so its two findings remain applicable.

- `compareValuesForSort` versus `compareForSort` in match.go: complete contracts and callers were inspected. The public Cypher owner returns a three-way total order with nulls last, structured/type ranks and signed-zero/NaN rules. The old boolean helper puts nulls first and uses unordered float comparison/stringification; repository search found only test callers. Substitution changes those contracts. Both already use the exact numeric owner for overlapping non-native comparisons; this patch reuses existing typed comparison leaves. No alternate sorter is added. Retiring the test-only helper is separate cleanup.
- `compareCypherIntegers` versus `cypherNumericEquality`: both use canonical numeric readers, but common integer dispatch remains repeated. Equality returns bool+handled and ordering returns sign+handled. A correct reuse candidate can route equality through compareCypherNumbersExactly and compare the sign with zero, retaining existing float/NaN/non-numeric outcomes. Its representative public-query and typed-equality performance comparison is pending; this finding is unresolved.

A supplemental final DeepSeek shared-owner review stopped at the provider length limit without a usable result. It is incomplete, not a pass; parent inspected all changed helpers and consumers. The earlier completed review remains separately scoped. No clean duplicate verdict is claimed. Sparse count's +5.48% median shift and the equality-owner reuse comparison keep this PR in draft. Full integrated release verification remains later.
