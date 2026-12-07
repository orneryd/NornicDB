# Integer ordering dispatch experiment

Status: first guarded-integer prototype measured; no runtime optimization committed. Longer non-integer controls are complete; a native-string dispatch refinement is the next bounded experiment. All reported arms below ran serially on Apple M2 Max, Darwin/arm64, Go1.27.4 with `noui,nolocalllm`.

## Profile and proposal

The public sparse/dense expansion workload orders by leaf ID descending, then middle ID descending, and returns10 rows. A fresh dense baseline CPU profile attributes19.17% cumulative samples to materialized ordering and12.11% to `compareValuesForSort`. The proposed guarded int64/int64 branch calls the existing exact integer comparator before general temporal/spatial/value-kind classification. It preserves the existing sorter, cancellation checkpoints, null and mixed-type routes, integer precision and pagination. Complexity and allocations are unchanged.

Runtime baseline is release `06ff26bc7e6417839baa604df4c0682ae7f953e5`; the research fixture is at `7bff77f011778cb77f41395167c42104b5a6e3d6` plus the committed dispatch-control harness. The prototype was built using an explicit source overlay, rather than editing release runtime source. Both binaries share the exact deterministic physical IDs/topology/payloads and the same harness.

## Initial serial CBBC comparison

One second per cell; medians of two samples per arm. These short measurements are provisional because macOS media analysis, FSEvents and indexing were active.

| Public query | Baseline | Prototype | Time change |
| --- | ---: | ---: | ---: |
| Sparse ordered top10,256 paths |1.037ms |0.928ms |-10.49% |
| Dense ordered top10,4,096 paths |15.326ms |13.480ms |-12.04% |
|1,024 integer values with ORDER BY/SKIP/LIMIT |1.344ms |1.015ms |-24.49% |
|1,024 float values, same window |1.484ms |1.512ms |+1.92% |
|1,024 string values, same window |1.506ms |1.614ms |+7.16% |

Existing ordering-owner workloads at1,000/100,000 rows include sorted,reverse,random and tied layouts with four integer terms. Their median improvements range50.8–67.5%, with unchanged allocated bytes within sampling noise. The ten-cell public expansion matrix passes every correctness check in both arms. Non-ordering controls range from -3.6% to +7.3%, reinforcing that the short timing window alone cannot establish no regression. A separate five-second profiled dense run measured16.271ms baseline and13.222ms prototype; profiled times are not additional unprofiled acceptance samples.

The scalar public harness checks every returned value against an independent input-domain oracle, including float/string controls. Additional public checks preserve integers above2^53, signed integer boundaries,null placement,duplicate values,stable ties and result windows. Existing materialized cancellation,exact-budget,indexed-order and WITH contracts also pass the initial normal controls in both binaries. No full package or race qualification of the integer prototype has been claimed.

## Longer balanced controls

Four additional serial BCCB arms use5s per cell. Exact outputs pass in all28 measured cells. Integer public ordering improves27.01%; sparse ordered graph queries7.55%; dense ordered graph queries9.96%. Float timing is2.86% lower and string timing1.20% higher, with overlapping baseline/candidate ranges for both non-integer families. The earlier short7.16% string slowdown did not reproduce at that magnitude.

| Workload | Baseline median | Prototype median | Change |
| --- | ---: | ---: | ---: |
|1,024 integer values |1.342ms |0.979ms |-27.01% |
|1,024 float values |1.527ms |1.483ms |-2.86% |
|1,024 string values |1.494ms |1.512ms |+1.20% |
|Sparse ordered top10 |1.006ms |0.930ms |-7.55% |
|Dense ordered top10 |15.284ms |13.762ms |-9.96% |
|Sparse count control |0.698ms |0.723ms |+3.61% |
|Dense count control |9.355ms |9.353ms |-0.03% |

String baseline1.458–1.531ms and prototype1.482–1.542ms overlap. Dense count baseline9.024–9.687ms and prototype9.227–9.478ms also overlap. Sparse count's small slowdown remains a measured control limitation; no universal no-regression claim is made. The active host daemons and two observations per arm limit inference about small differences. Allocated bytes remain unchanged within sampling variation.

Next: test an early same-native-type string dispatch in the existing comparator, using the standard string comparison owner and removing its later redundant string branch. This targets classification work on the measured string control; it does not introduce another sorter or comparator contract. Retain only a demonstrated non-degrading candidate after appropriate public/type controls and package/race qualification.

## Reliability finding discovered during review

Read-only DeepSeek review `64154fb3115e40a68319994813bf3793` pointed to mismatched ordering scopes. Parent reproduction on the release source confirms `UNWIND [3,1,2] AS x WITH x ORDER BY x LIMIT 2 WHERE x > 1 RETURN x` returns1, violating its predicate. A separate correction carries each scope through the canonical ordering owner with its row, charges the additional8-byte reference and covers non-key/incoming-scope filters. [PR #2100](https://github.com/orneryd/NornicDB/pull/2100) contains that correction:10 focused/race top-level tests pass each, and the full Cypher package passes7,030 top-level tests with44 explicit skips and zero failures (920.686s). The repeated-input owner benchmark also passes all8 cells for2 iterations plus final-output validation, and docs pass40 tests. This reliability correction is separate from the integer prototype, and the provisional performance figures above do not include it.

## Reproduction and limits

Use `BenchmarkV155ExpansionMatrix`, `BenchmarkV155OrderDispatchPublic`, and `BenchmarkNor20OrderPipelineRowsWorkloads` with `-run '^$' -benchmem -benchtime=1s -count=1`; run binaries in candidate/baseline/baseline/candidate order. Build both before timing; replace only `executor_subqueries.go` through the candidate overlay. Validate public results before/after timing. The new scalar window benchmark validates all10 output values during timing in both arms. CPU profiles use5s and separate paths per binary.

The existing owner benchmark must restore its input scopes per iteration once the reliability correction lands: ordering now permutes both caller slices. Its updated repeated-input/final-result controls are verified separately. The original dispatch comparison used the same unchanged old benchmark in both arms, where scopes were not mutated, so that cohort remains scoped to the original runtime.

Raw timings,profiles,overlay and source-hash receipts are local lab artifacts; only this pertinent comparison report is intended for a future PR. No persisted corpus,archives or release-verification result is included. These finite in-memory workloads do not establish persistent IO,other-platform,FGAC or whole-database tail-latency behavior.
