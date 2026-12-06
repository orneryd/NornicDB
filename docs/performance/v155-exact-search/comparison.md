# Exact-search comparison — 6 December 2026

The candidate removes a per-candidate vector copy during public exact searches. It reuses the index's immutable published values for immediate scoring. The owning accessor still returns detached values, raw-vector magnitudes remain available, and file-backed/restricted routes retain their existing owners. This is not a batch implementation.

Baseline production source: `960823e630920315fc777463a0d7966bd733f08c`. Candidate: the accompanying `search.go` diff. Same deterministic public-query fixture, cosine/top-10, 8 query seeds, 1024/4096 indexed vectors × 128/1024 dimensions. Every query's ordered IDs and scores are checked against an independent float64 oracle before timing. Existing canonical service and test-storage fixture owns lifecycle; timed scoring reads in-memory indexed vectors.

Machine: Apple M2 Max, 32 GiB, macOS 26.5.1, Go 1.27.4 darwin/arm64. Serial baseline/candidate/candidate/baseline order, 1 second per subbenchmark, two observations per configuration per source. Group=8 is eight sequential requests. Values below are medians, normalized per query; MB means decimal allocated bytes, not peak heap or RSS.

| Corpus × dimensions | Sequential group | ms/query baseline → candidate | Time change | MB/query baseline → candidate | Bytes change | allocations/query baseline → candidate | p95 ms baseline → candidate | p99 ms baseline → candidate |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1024 × 128 | 1 | 0.382 → 0.460 | +20.6% | 0.585 → 0.061 | -89.6% | 1046.0 → 22.0 | 0.415 → 0.488 | 0.737 → 0.524 |
| 1024 × 128 | 8 | 0.429 → 0.471 | +9.7% | 0.585 → 0.061 | -89.6% | 1046.1 → 22.0 | 0.492 → 0.508 | 0.822 → 0.525 |
| 1024 × 1024 | 1 | 2.253 → 1.907 | -15.4% | 4.259 → 0.064 | -98.5% | 1046.0 → 22.0 | 3.071 → 2.219 | 3.420 → 2.371 |
| 1024 × 1024 | 8 | 2.490 → 2.081 | -16.4% | 4.259 → 0.064 | -98.5% | 1046.6 → 22.4 | 3.254 → 2.124 | 3.940 → 2.163 |
| 4096 × 128 | 1 | 3.320 → 2.186 | -34.1% | 2.453 → 0.356 | -85.5% | 4122.0 → 26.0 | 4.579 → 2.369 | 5.633 → 3.020 |
| 4096 × 128 | 8 | 3.590 → 2.144 | -40.3% | 2.453 → 0.356 | -85.5% | 4122.8 → 26.4 | 4.838 → 2.371 | 5.708 → 2.946 |
| 4096 × 1024 | 1 | 12.213 → 7.707 | -36.9% | 17.137 → 0.359 | -97.9% | 4124.5 → 27.0 | 15.136 → 8.287 | 17.606 → 8.480 |
| 4096 × 1024 | 8 | 10.486 → 9.388 | -10.5% | 17.137 → 0.359 | -97.9% | 4124.4 → 28.2 | 12.591 → 9.480 | 13.480 → 12.126 |

These are workload observations, not statistical or production P99 guarantees. The host's fseventsd daemon remained active around one CPU with substantial memory; earlier four-sample runs exhibited timing drift. Balanced ordering reduces but does not eliminate that uncertainty. Each timed query includes identical clock instrumentation; first-4096 sampling bounds benchmark-side memory. The baseline omits the additive latency-samples output metric, but uses the same timed loop; sample count is min(iterations × group,4096). The candidate emits it explicitly. Raw samples are linked below.

## Causal evidence and correctness

The baseline 4096 × 1024 CPU profile attributes 0.97 s cumulative of 5.06 s sampled CPU to the copy accessor, including 0.52 s memmove. The allocation profile attributes 6502.33 MB / 7116.80 MB (91.37%) to that accessor. Profiles include fixture setup and calibration; the candidate copy accessor disappears from sampled allocation leaders. Exact B/query above comes from timed benchmarks, not sampled profile totals. Cosine arithmetic remains the largest query CPU owner; no scoring precision or top-k algorithm changed.

A fail-first regression measured one allocation for both raw and unit vector reads before the change. It passes with zero internal read allocations after the change and verifies that owning reads remain detached and retained vectors remain immutable across replacement. Public ordered-result oracle checks and existing exact-query/score-scale/owned-read controls passed. A read-only independent review traced all four borrowed consumers and all vector writers; it found no mutation/escape path. Package and race results are recorded in the PR verification comment.

## Reproduce and inspect

- [Harness and scope](README.md)
- [Baseline, round 1](paired-1-baseline.txt)
- [Candidate, round 2](paired-2-candidate.txt)
- [Candidate, round 3](paired-3-candidate.txt)
- [Baseline, round 4](paired-4-baseline.txt)

Full release verification, persistent encrypted/shared/isolated matrices, FGAC, ANN recall, actual batched serving, neural reranking and production S28/S63 commit-memory qualification are not covered by this experiment. Their queue remains in the Pages plan. Generated corpora and executables are removed after measurements; raw text/profile evidence is retained without archives.

## Longer 1k × 128 timing follow-up

The short ABBA matrix above showed +20.6%/+9.7% timing differences for group 1/8, so acceptance was held for a longer follow-up. Eight serial runs used 3 seconds per subbenchmark, in baseline/candidate/candidate/baseline/candidate/baseline/baseline/candidate order. Each source has four observations per group.

| Sequential group | Baseline median µs/query (range) | Candidate median µs/query (range) | Median change |
| --- | --- | --- | --- |
| 1 | 542.41 (316.26–580.40) | 448.60 (434.74–14901.38) | -17.3% |
| 8 | 532.23 (318.73–5739.54) | 449.78 (429.48–11348.86) | -15.5% |

The initial aggregate regression does not persist in these longer medians. Both sources vary materially; the exceptionally fast first baseline is retained, not discarded. These results establish no precise small-case speedup or universal non-regression guarantee. Stable measured allocation savings, unchanged correctness and larger-workload observations justify retaining this draft candidate for review. Extreme outliers (up to 14.9 ms/query versus sub-millisecond typical samples) prevent timing acceptance on this host. A quieter-host repeat remains pending before claiming broad latency non-regression or marking this performance experiment fully qualified.

Raw follow-up runs: [small-long-1-baseline.txt](small-long-1-baseline.txt), [small-long-2-candidate.txt](small-long-2-candidate.txt), [small-long-3-candidate.txt](small-long-3-candidate.txt), [small-long-4-baseline.txt](small-long-4-baseline.txt), [small-long-5-candidate.txt](small-long-5-candidate.txt), [small-long-6-baseline.txt](small-long-6-baseline.txt), [small-long-7-baseline.txt](small-long-7-baseline.txt), [small-long-8-candidate.txt](small-long-8-candidate.txt).
