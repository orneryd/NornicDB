# Exact search experiment follow-up

- [x] Reconcile release PR #2093 with merged #2092/#2094.
- [x] Update the existing Pages plan with all 17 historical report findings and a post-experiment blocker/high qualification queue.
- [x] Reuse canonical vector-service/storage fixture and deterministic vector corpus owner.
- [x] Add a public exact-query service benchmark with independent float64 ordered-result checks, dimensions/corpus matrix and sequential query groups.
- [x] Focused fixture correctness, public exact-query/score-scale/owned-read controls passed; raw/unit zero-allocation regression failed before the change and passed after.
- [x] Fresh affected search package passed in 379.395 s: 1183 top-level passes and 11 explicit skips; focused race checks passed in 2.473 s: 5 top-level passes, no skips/failures. The app-update-interrupted race build was rerun to completion.
- [x] Run serial baseline/candidate matrices and allocation/CPU profiles; preserve balanced ABBA raw samples.
- [x] Recheck 1k × 128 timing with eight 3-second interleaved runs; initial aggregate regression did not persist in longer medians, but extreme outliers prevent timing acceptance. Preserve full variance/ranges.
- [ ] Repeat latency qualification on a quieter host before declaring broad performance acceptance.
- [x] Profile the public path: per-vector copying accounts for 91.37% sampled baseline allocation; borrow immutable index vectors for immediate scoring while preserving owned accessor and file-store behavior.
- [ ] Complete reranking, concurrent/filter/churn and remaining query experiment matrices.
- [ ] Post-experiment: requalify S28/S63 memory workloads and N01/N03/N04/S51 recovery on the frozen release; fix any residual blockers.

This draft candidate changes only internal exact in-memory vector borrowing; no batch API, scoring precision, selection algorithm or storage format changes. Group=8 is eight sequential public requests, not a matrix implementation. No full release verification is claimed. Local duplicate checking is deferred to CI per user instruction; canonical fixture, corpus generator and public query owners are reused.

## Candidate rescoring follow-up

- [x] Run independent scorer/pipeline result checks against memory and file stores.
- [x] Correct the experimental oracle's unsupported full float64 ordering requirement for near-tied float32 results; preserve rejected evidence and rerun all configurations.
- [x] Complete 24 serial configurations, four observations each; publish raw data, exact harness and allocation/CPU attribution.
- [x] Trace the file dispatch and reject the unreachable per-row-copy hypothesis; no additional production change made.
- [ ] Compare grouping-capacity candidates across unique, duplicate/member-rich and bounded/pruned populations.
- [ ] Qualify any SIMD candidate separately against numeric thresholds, near ties and mapped/unmapped behavior.
