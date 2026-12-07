# v1.5.5 online HNSW experiments

Baseline measurements and rejection evidence are published on
`perf/v155-online-hnsw-experiments`. No production optimization is retained.

- [x] Reuse canonical service/storage/corpus helpers for a serial public `Service.Search` harness; close each fixture through its existing owner.
- [x] Pin CPU-built fast HNSW, cache off, BM25 off, no persistence/clustering/live strategy transitions. A zero CPU-brute threshold forces the initial ANN strategy; uncapped completion may still scan exactly.
- [x] Measure all 36 cells: 5,000/10,000 nodes ×128 dimensions, all/10%/1% type filters, requested ef50/100/200, uncapped completion versus200-candidate cap.
- [x] Report latency, allocation traffic, independent float64 recall, result count, candidates, raw candidates and retries together. Requested ef is not a fixed upper bound on the effective beam at later retries.
- [x] Check every page for HNSW path identity, finite descending scores, admitted/unique IDs and row limit; treat short capped pages as measured outcomes, not fabricated exhaustive results.
- [x] Pass the 1,000-node independent-oracle control across all three filters. Parent corrected distinct 1%/10% labels, namespace-prefixed storage IDs, unrestricted metrics-bearing fixture and explicit cache policy before measurement.
- [x] Capture selective CPU/heap profiles before attempting optimization; filter displayed owners by the exact public Search frame to exclude setup.
- [x] Publish matrices, raw samples, profile tables and source hashes. Baseline invocations passed in26.406s/27.986s; profile invocation passed in5.493s.
- [x] Test compact grouping with a small stack buffer. Original and extended wide-page correctness controls pass, but all4,096 results allocate22.2% more. Reject and revert runtime change; retain reproducible patch/control evidence and remove prototype worktree/branch.
- [x] Complete deletion/rebuilt controls and concurrent fixed-population updates: regular and race pass; current live1000 versus slots1100 recorded explicitly, not a flat-memory claim.
- [ ] Qualify cancellation-budget prototype on immutable graph snapshots before any adoption; preserve synchronous Err and32-entry bound.
- [ ] Before accepting any later latency improvement, repeat matched controls and report host variability. Existing FSEvents activity prevents quiet-host or P99 claims from this baseline.
- [ ] Run applicable package/race checks before presenting any later accepted implementation or harness PR as ready; no new full package/race/release pass is claimed for this additive baseline harness.

Inputs and HNSW level RNG are seeded; this alone does not prove identical graphs
or timings across fresh parallel builds. Tombstone and concurrency results must
remain separate from S28/S63 production commit-memory qualification. IVF,
quantization, persistent restart, and alternative candidate-budget policies are
not measured by this filter matrix.
