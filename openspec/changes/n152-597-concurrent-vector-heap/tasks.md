# N152-597 and N152-417: bounded vector commit memory

- [x] Pull the live Plane items and preserve the S28/S63 report measurements.
- [x] Reproduce S28 at 86 nodes and S63 at 1/128 scale on the release head.
- [x] Profile allocations and live heap before changing the code.
- [x] Add fail-first tests for pending metadata reads that copy vectors.
- [x] Correct the explicit StripEmbeddings pending-scan option before cloning.
- [x] Reject blanket query-node stripping and wrapper point-read changes: vector procedures need resident vectors and stored-node reads exceeded allocation bounds.
- [x] Share immutable transaction-owned chunks in the prepared before image.
- [x] Reject a private update-image experiment because direct callers observe reconciliation mutations on their After node.
- [x] Add a fail-first case for unchanged separately stored chunks being rewritten on a property update.
- [x] Verify caller ownership, diagnostics, replay, and retained-vector storage after the narrow rewrite fix; include close/reopen and concurrent writes.
- [x] Rerun matched S28 (86, 172, 258 nodes) and S63 (1/128, 1/32) workloads; record live heap, sampled allocations, latency, and zero errors.
- [x] Record macOS process RSS for the matched 1/32 S63 runs and compare with the report's 32 GiB host risk.
- [x] Run the 688-source S28 shape and 1/8-scale S63 shape on this 32 GiB host without an OOM; report that full-scale S63 remains untested.
- [x] Reject a metadata write-scan experiment: it halved allocations but raised peak live heap and RSS in the matched 1/32 run.
- [x] Run focused and affected package checks on the rebased head.
- [ ] Complete the final race check and combined release verification after integration.
- [ ] Open release PR, link Plane, and record exact evidence and remaining limits.
