# Scalar/SIMD accumulator feasibility — 6 December 2026

The shared SIMD primitive is promising: about **3× faster at 128 dimensions and 7–10× faster at 1024** on this Mac, with zero timed heap allocations for both versions. This is primitive-only evidence. **No production file-scorer change has been made or accepted.**

## Measurement scope

Source baseline: `563a472ea90789598182f2670741ac2bd25bd509` (#2095 plus common inventory correction #2096). The production scalar file scorer is unchanged. Apple M2 Max, Go 1.27.4, darwin/arm64, 32 GiB. Eight configurations (dimension × pool × implementation), four serial 500 ms observations each. Shared deterministic vectors are normalized before timing; the scalar helper reproduces the current file scorer's multiply/add arithmetic over resident float32 arrays. Checksums prevent unused-work elimination. Median times below cover an entire resident vector pool.

The SIMD arm calls the existing `vector.DotProductSIMD`; no new arithmetic kernel or default was introduced. Nominal MB/s in raw output counts candidate-coordinate bytes, not physical disk traffic. These measurements exclude file reads, byte decoding, mapping setup/lease lifetime/alignment, offsets, sorting, node grouping, concurrency and public result/threshold handling. They do not establish scorer/pipeline throughput or a memory reduction.

| Dimensions | Vectors/call | Scalar µs/call | Shared SIMD µs/call | Primitive speedup | B/op / allocs/op, both |
| --- | --- | --- | --- | --- | --- |
| 128 | 32 | 2.89 | 0.98 | 2.97× | 0 / 0 |
| 128 | 4096 | 398.91 | 135.12 | 2.95× | 0 / 0 |
| 1024 | 32 | 34.65 | 3.40 | 10.20× | 0 / 0 |
| 1024 | 4096 | 4814.60 | 690.29 | 6.97× | 0 / 0 |

[Complete raw benchmark samples](benchmark.txt). A separate CPU-profile run at 4096 × 1024 also passed; [raw profile run](profile.txt) and [CPU attribution](cpu-top.txt) are retained. Profiles include calibration/setup. Timings are workload observations on a host with background activity, not production-tail or cross-architecture guarantees.

## Numerical observations

Each numeric population has 512 stored-coordinate vectors: random or one-ULP-perturbed near pairs, plus two self/duplicate vectors and one zero vector. Numeric-only dimensions 130/1023 exercise tails; the timing matrix remains 128/1024. The independent reference sums products of the same float32 coordinates in float64. Both arithmetic versions stay within the existing float32 error allowance for these inputs; closeness to the reference is an observation, not a replacement product contract.

Ranking uses the current file scorer's descending comparator with equality returning zero and the same sort owner; it introduces no tie-break guarantee. Fixed comparisons use `>=` at 0, .05, .1, .3, .7 and 1. They are arithmetic diagnostics, not calls through the whole search service. The near-pair cases show order changes, while tested top-ten sets and fixed-threshold outcomes remain equal. This finite population does not prove unchanged rankings or thresholds for every input.

| Dimensions | Population | Changed float32 bit patterns | Maximum absolute score delta | Top-ten order / new-member differences | Fixed-threshold differences |
| --- | --- | --- | --- | --- | --- |
| 128 | Random + controls | 448/512 | 7.45e-08 | 0 / 0 | 0 |
| 128 | Near pairs + controls | 451/512 | 7.45e-08 | 6 / 0 | 0 |
| 130 | Random + controls | 441/512 | 1.19e-07 | 0 / 0 | 0 |
| 130 | Near pairs + controls | 440/512 | 1.19e-07 | 0 / 0 | 0 |
| 1023 | Random + controls | 489/512 | 1.79e-07 | 0 / 0 | 0 |
| 1023 | Near pairs + controls | 495/512 | 1.79e-07 | 0 / 0 | 0 |
| 1024 | Random + controls | 482/512 | 6.33e-08 | 0 / 0 | 0 |
| 1024 | Near pairs + controls | 484/512 | 6.33e-08 | 2 / 0 | 0 |

[Raw numeric results](numeric.txt) include errors versus the float64-coordinate reference and separately labeled artificial midpoint comparisons. Those midpoints intentionally sit between two changed scores and can produce different comparisons; they are not production reproductions, security findings or pass/fail gates. No numeric difference is classified as a defect by this experiment.

## Required next qualification

The current file scorer deliberately preserves scalar accumulation order in both mapped and ReadAt paths. Replacing only the mapped loop would make scoring depend on mapping availability. A candidate must reuse the shared arithmetic consistently while preserving the existing byte-decoding, row bounds, ownership, error and cancellation contracts; it must not add one decoded allocation per candidate.

Measure the actual scorer and pipeline on mapped and forced-unmapped paths, including short-query clamps, tail dimensions, hidden members, near ties, real threshold consumers and result equality within the approved contract. Compare bytes/allocations and file-read behavior, not just kernel time. Preserve recorded SciFact retrieval metrics before accepting a search/ranking change. These gates remain pending; no implementation, flag or operator-policy change is inferred from the primitive gain.

DeepSeek job `9d7339e386074fb68df16f337539e415` supplied a bounded read-only contract review. Graph retrieval was incomplete; parent inspected actual current arithmetic and the pipeline comparator/threshold owner. The review does not establish whole-pipeline correctness, actual dispatch on every architecture or observed end-to-end performance.

## Reproduce

Copy [the measured harness](simd_accumulator_experiment_test.go.txt) into `pkg/search/simd_accumulator_experiment_test.go` at the pinned source. Run serially:

```sh
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^TestSIMDAccumulatorExperiment$' -count=1 -timeout=15m -v
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^$' -bench '^BenchmarkSIMDAccumulatorExperiment$' -benchmem -benchtime=500ms -count=4 -timeout=20m
```

Numeric tests passed in 0.894 s; the complete primitive matrix passed in 25.144 s. The selected profile comparison passed in 6.315 s. No new full package/race/release, mapped/unmapped scorer, SciFact or docs-portal verification was performed for this research-only evidence. Generated executables are removed after profiling; source, text and profiles are retained without archives.
