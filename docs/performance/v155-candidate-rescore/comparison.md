# Candidate-rescoring baseline — 6 December 2026

This continues experiment 2 after exact-query PR #2095. It measures the existing CPU exact scorer and full vector pipeline against the same memory-index/file-store candidate population. No production implementation changed in this experiment.

## Scope and method

Production source: `960823e630920315fc777463a0d7966bd733f08c` (release/v1.5.5). The measured pipeline, score reader and vector store files are unchanged by #2095. Apple M2 Max, 32 GiB, Go 1.27.4 darwin/arm64. Four serial 300 ms observations per configuration; fixed-order baseline matrix, not an alternating implementation comparison. Host background CPU/memory activity continued, so timing ranges and allocation counts are shown without statistical or production-tail claims.

Both stores receive the same original vectors via the existing `benchmarkVectorStores` fixture. Corpus/pool sizes are 32/512/4096 at 128/1024 dimensions; query seed 123456 does not equal a corpus seed. Each arm warms and validates before timing. The scorer returns the whole pool in score order; the pipeline additionally groups/qualifies nodes and returns top ten. These arms do different work: their cost difference is not an optimization gain.

The pipeline uses the existing score-less `reportingGenerator`, which returns the entire fixed pool and reports no error bound; the resulting infinite bound forces exact scoring of every candidate. It does not measure ANN generation, quantization, adaptive widening, FGAC, chunk/member expansion, a neural cross-encoder, concurrent updates, cold disk I/O or multiple-query matrix batching. File results use warmed query mapping/page cache where available. Both backend fixtures coexist during measurement; allocated bytes are per call, not peak process RAM.

An independent float64 cosine oracle verifies each ID exactly once, every per-ID score within 1e-5, descending returned float32 scores and the exact expected top-ten set for this fixed population. The first experimental run incorrectly demanded full float64 ranking order for all 4096 float32 SIMD results and stopped on nearly tied lower-ranked entries. That rejected run is preserved locally and is not included below. Correcting the oracle did not change production code or loosen per-ID score, identity, count or top-ten checks. The successful matrix rechecked all 24 configurations.

## Results

| Pool | Dimensions | Storage | Path | Median µs/call (range) | B/call | allocations/call |
| --- | --- | --- | --- | --- | --- | --- |
| 32 | 128 | memory | scorer | 3.05 (3.02–3.12) | 1,600 | 6.0 |
| 32 | 128 | memory | pipeline | 7.08 (6.94–7.19) | 14,488 | 17.0 |
| 32 | 128 | file | scorer | 5.05 (4.91–5.11) | 1,414 | 2.0 |
| 32 | 128 | file | pipeline | 12.39 (12.18–12.91) | 18,559 | 21.0 |
| 32 | 1024 | memory | scorer | 6.76 (6.70–6.93) | 5,184 | 6.0 |
| 32 | 1024 | memory | pipeline | 11.16 (10.78–11.39) | 18,072 | 17.0 |
| 32 | 1024 | file | scorer | 40.03 (39.63–40.88) | 4,995 | 2.0 |
| 32 | 1024 | file | pipeline | 46.49 (46.28–48.13) | 21,898 | 21.0 |
| 512 | 128 | memory | scorer | 60.78 (59.51–63.55) | 14,272 | 6.0 |
| 512 | 128 | memory | pipeline | 131.80 (126.37–132.16) | 250,264 | 33.0 |
| 512 | 128 | file | scorer | 88.09 (83.55–89.26) | 14,090 | 2.0 |
| 512 | 128 | file | pipeline | 218.55 (215.86–224.15) | 314,586 | 37.0 |
| 512 | 1024 | memory | scorer | 101.36 (100.83–103.11) | 17,856 | 6.0 |
| 512 | 1024 | memory | pipeline | 146.68 (144.78–148.82) | 253,848 | 33.0 |
| 512 | 1024 | file | scorer | 586.44 (579.58–590.95) | 17,669 | 2.0 |
| 512 | 1024 | file | pipeline | 685.15 (678.98–698.02) | 310,550 | 37.0 |
| 4096 | 128 | memory | scorer | 654.69 (619.93–707.97) | 99,008 | 6.0 |
| 4096 | 128 | memory | pipeline | 1124.64 (1098.38–1136.62) | 2,745,288 | 75.0 |
| 4096 | 128 | file | scorer | 881.99 (874.42–893.22) | 98,846 | 2.0 |
| 4096 | 128 | file | pipeline | 1881.35 (1821.02–1949.26) | 3,212,789 | 95.0 |
| 4096 | 1024 | memory | scorer | 1352.18 (1317.19–1472.73) | 102,592 | 6.0 |
| 4096 | 1024 | memory | pipeline | 1632.55 (1553.88–1752.21) | 2,748,872 | 75.0 |
| 4096 | 1024 | file | scorer | 4948.52 (4848.96–5028.20) | 102,400 | 2.0 |
| 4096 | 1024 | file | pipeline | 6219.24 (6098.21–6443.29) | 3,176,932 | 93.0 |

## What the profile supports

The file-pipeline profile at 4096 × 1024 attributes 67.48% of sampled CPU directly to `VectorFileStore.scoreCandidatesDot`; line attribution identifies its existing scalar float32 accumulation. That routine deliberately retains scalar accumulation order. A SIMD substitution would require qualification of numerical thresholds, near ties, mapped/unmapped equivalence and public consumers; it is not an accepted change here.

69.37% of sampled allocation space is attributed to `groupCandidatesByNode`; it starts its stage-node capacity at min(eligible,k), then grows while grouping the entire surfaced population. This is a measured allocation target. Simply reserving the full candidate count could waste memory on duplicate-heavy/member-rich pools, so no unconditional preallocation change is proposed without those controls.

The earlier suspicion that the file pipeline reached per-row `GetVector` copies was disproved by tracing the actual dispatcher: `scoreStageBatch` explicitly sends file-backed scorers through the batched `scoreFinal` route. Reusing the in-memory direct stage without checking that dispatch would change the wrong owner and potentially sacrifice the existing batched I/O path. The profile does not show payload copying as this pipeline's allocation root.

Profiles include setup/calibration. Percentages above are sampled attribution, not per-query byte totals; the table's timed benchmark metrics provide the latter. [CPU attribution](cpu-top.txt), [allocation attribution](alloc-top.txt), [all raw samples](baseline.txt).

## Next controlled experiment

Before changing grouping capacity, compare unique versus duplicate/member-heavy pools at the same sizes and k, including cases pruned by a genuine score bound. Measure per-call bytes and latency against the current owner while asserting identical node identity, member collapse, scores, thresholding and ordering. Retain a candidate only if gains exceed noise without moving cost into the duplicate-heavy cases. Investigate scalar-to-SIMD separately; do not combine a numeric-policy change with the allocation experiment.

## Reproduce

Copy [the exact measured harness](candidate-rescore-experiment_test.go.txt) into `pkg/search/candidate_rescore_experiment_test.go` in the pinned checkout, then run serially:

```sh
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^TestCandidateRescoreExperimentReference$' -count=1 -timeout=15m
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^$' -bench '^BenchmarkCandidateRescoreExperiment$' -benchmem -benchtime=300ms -count=4 -timeout=20m
```

Focused reference test passed in 0.788 s; successful complete matrix passed in 42.776 s. For the profiled path use `-bench '^BenchmarkCandidateRescoreExperiment/pool=4096/dims=1024/file/pipeline$' -benchtime=2s -count=1 -cpuprofile=cpu.pprof -memprofile=alloc.pprof`. No fresh full release verifier, full package run, race run or docs portal check was performed for this documentation/harness evidence. #2095's production fix has its separately recorded package/race checks; this report does not extend their input coverage.

DeepSeek job `5996d51033e9429a92b35bf9b5e15de8` supplied a read-only setup review. Its graph retrieval was incomplete; parent independently inspected bound provenance, fixture normalization, file-store ownership and actual dispatch in current source. Its unsupported fixed-10k/self-match suggestions were not used. No worker result substitutes for the completed local assertions.
