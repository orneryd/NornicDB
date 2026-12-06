# v1.5.5 transient-allocation experiments

User-approved serial experiments, draft PR #2094 against release/v1.5.5.

- [x] Preserve Metal top-k scratch and DISTINCT scope/slice comparisons and exact-source test evidence in the PR.
- [x] Integrate single-segment bound EXISTS yielding with a fail-first public adjacency-read regression.
- [x] Compare chained final-segment yielding against bfcc3b25a with exact public boolean/count/cardinality checks and CPU profiles.
- [x] Recheck ordinary COUNT and complete-result controls with six longer samples after short-run variance; -2.7%/+0.6% latency, about 1.6 KB extra allocated per operation.
- [x] Document absent-match tradeoff: 24.2% fewer allocated bytes, 6.0% higher median latency in the measured 4096-path fixture.
- [x] Prove the permanent chained adjacency-read regression fails on the original collecting path.
- [x] Integrate the shared chained traversal callback; public EXISTS/bound-chain/repeated/transaction-memory checks passed in 9.531s with noui,nolocalllm.
- [x] Prepare the focused checkpoint; exact pushed head/base and pending gates are recorded in the PR result comment.
- [x] Prove the expensive-first-segment regression fails at 22 reads against a four-read budget on both parsers.
- [x] Integrate incremental first-segment paths into the existing extension owner; focused checks and the permanent first-segment benchmark pass in 9.975s.
- [x] Record split comparisons: 3+1 positive latency -75.5%, bytes -88.6%; four-segment positive latency -79.7%, bytes -84.6%; ordinary control +2.2% latency with identical allocations. Longer absent controls -1.4%/+2.1%.
- [x] Prove intermediate-prefix overproduction: four-segment public query fails at seven reads against four on both parsers, then passes with shared incremental extension.
- [x] Integrate intermediate-segment yielding; focused semantics/memory checks and permanent intermediate-segment benchmark pass in 9.503s.
- [x] Compare four-segment fixture: latency -46.0%, allocated bytes -64.7%; ordinary 100-row control +0.6% latency with identical allocations. Longer 3+1 controls -1.3%/-0.6% latency.
- [x] Qualify graph-size scaling from 16 to 65536 complete paths; positive EXISTS gains increase with branching. Longer 256-path absent/count controls did not reproduce short-run regressions.
- [x] Reuse yielding for scalar COUNT instead of retaining all paths. Broad count/EXISTS/memory checks and permanent benchmark pass in 30.797s.
- [x] Measure 65536-path COUNT: allocated bytes -20.7%, median latency -5.5%, cold-process peak RSS -33.3%, footprint -38.2%. At 4096 paths, latency +1.6% for 17.3% fewer allocated bytes.
- [x] Avoid binding maps only when WHERE is absent and no outer entity besides the seed requires correlation; derive the decision per evaluation, not in shared syntax plans.
- [x] Preserve permanent cycle/repeated-seed, zero-hop, inline-property, endpoint and relationship binding controls on both parsers; broad checks and count benchmark pass in 31.031s.
- [x] Measure binding-map refinement: 65536-path COUNT median 117.197 to 99.765 ms (-14.9%), bytes -12.8%; predicate-bearing controls stable, peak RSS essentially unchanged.
- [x] Use one exact-size owned SegmentLengths allocation and skip the nil-pruner identity slice; no borrowed path data or changed pruning is introduced.
- [x] Preserve owned path metadata across fixed, zero and variable segment boundaries on both parsers; expanded checks and permanent benchmark pass in 54.583s.
- [x] Measure join refinement: 65536-path bytes -7.0%, median latency -2.2%; ordinary full-result controls retain exact cardinality/value distributions. Process peaks change only slightly.
- [x] Compare complete source trees at release base 48c1abee3 and candidate 2d3a0f200 with identical checked fixtures: 65536-path count bytes -35.4%, latency -22.3%, cold-process peak RSS -31.4%; unordered DISTINCT bytes -28–32%, latency -24–28%.
- [x] Repeat the small absent-match control with longer samples; the initial +8% timing difference did not persist (-0.7% in longer samples).
- [x] Fresh Cypher package passed at 2d3a0f200 in 891.802s: 7028 top-level pass events, 55 skip events.
- [x] Fresh search package passed at 2d3a0f200 in 270.062s: 1181 top-level pass events, 11 skip events.
- [x] Focused race selection passed at 2d3a0f200 in 4.119s: five top-level cases, 19 test pass events, no skips/failures. These cover shared-plan concurrency, count qualification/bindings, path ownership and DISTINCT.
- [x] Remove the task-created detached comparison checkout and generated benchmark binaries; retain source and raw evidence without archives.
- [ ] Complete full release verifier/build/allocation-ratchet/conformance/differential and CI duplicate qualification before release readiness.

Experiment reports and raw logs are retained under /tmp/nornic-*-experiment.
Generated executables and corpora are removed after use. No archives are created.
All admitted chain prefixes now extend incrementally for bound EXISTS. Ordinary full-result collection retains its collecting loop and order.
No independent parser, join, relationship-reuse or pruning implementation is introduced.
