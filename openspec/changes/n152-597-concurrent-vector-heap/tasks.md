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
- [ ] Verify caller ownership, diagnostics, replay, and retained-vector storage after the narrow rewrite fix.
- [x] Rerun matched S28 (86, 172, 258 nodes) and S63 (1/128, 1/32) workloads; record live heap, sampled allocations, latency, and zero errors.
- [ ] Record macOS process RSS for the matched 1/32 S63 runs and compare with the report's 32 GiB host risk.
- [ ] Prove the largest available production-adjacent scale without an OOM.
- [ ] Run focused, package, race, and release checks on the integrated head.
- [ ] Open release PR, link Plane, and record exact evidence and remaining limits.
