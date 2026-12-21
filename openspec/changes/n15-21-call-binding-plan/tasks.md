# N15-21: reuse correlated OPTIONAL MATCH binding analysis

Contract: a correlated CALL may execute one immutable clause against many
outer rows. Binding names depend on the clause text, while the binding scope
belongs to each execution. A canceled scan must not populate a shared plan.

- [x] Reproduce repeated binding analysis through the public CALL path.
- [x] Capture a serial, uncached baseline and CPU profile.
- [x] Reuse the statement's bounded clause plan for OPTIONAL MATCH names.
- [x] Verify the same results and one analysis build across eight outer rows.
- [x] Check canceled and unplanned scans retain their original behavior.
- [x] Run the focused race and ANTLR controls on the final source.
- [x] Run the complete affected package on the final source (`775.606s`).
- [x] Confirm ordinary non-CALL OPTIONAL MATCH stays within noise with the
  same allocation count (three serial runs per side).
- [x] Review the exact-head duplicate candidate and record its reuse disposition
  on PR #2454.
- [x] Verify the combined #2449 + #2454 Cypher package (`842.395s`) and
  compare the 64-row CALL benchmark serially against #2449 alone. Median
  latency fell from 1.566 to 1.495 ms/op with 120 fewer allocations/op.
- [ ] Run combined release verification after both PRs merge.

This change addresses the OPTIONAL MATCH binding-scan portion of N15-21.
Other correlated CALL setup costs remain separate work.

## Measured result

Apple M2 Max, macOS arm64, uncached 64-row correlated CALL over one
`FactCheck` node, three serial benchmark repetitions per side. The release
base (`15bf871b7`) took 1.833, 1.849 and 1.863 ms/op, allocated
735,169–735,177 B/op and made 9,680 allocations/op. This change took
1.688, 1.691 and 1.723 ms/op, allocated 734,478–734,498 B/op and made
9,562 allocations/op. Median latency fell 8.5%, allocation fell about
0.09%, and allocation count fell by 118. Both versions were CPU-profiled.
The fixture is smaller than the historical 70,000-node production workload.

The ordinary traversal-seeded OPTIONAL MATCH control, which runs without a
statement clause plan, took 535.819, 496.079 and 534.946 microseconds on the
same release base versus 565.573, 521.177 and 520.283 microseconds on this
change. Median latency fell 2.6%; both sides made 3,130 allocations/op and
allocated 270,336–270,349 bytes/op. The outlier ranges overlap; this control
does not establish a meaningful ordinary-path speedup, but shows no measured
regression.
