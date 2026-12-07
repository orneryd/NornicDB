# Phase 5: expanding-query baseline

Objective: qualify public executor cost and correct complete returned paths, LIMIT and ordered top-k on named sparse/dense graphs before changing runtime behavior.

- [x] Reuse canonical memory/namespaced fixture and public executor, cache off; seed one start,16 middle nodes,256 leaves with512-byte payloads. Sparse: each middle connects to16 disjoint leaves (256 complete paths). Dense: each middle connects to all256 leaves (4,096 complete paths). Record physical node/edge cardinality and explicit UNIQUE indexes.
- [x] Five operations per shape: two-hop count; all full paths;10 full paths with LIMIT; deterministic top10 ordered by leaf then middle IDs; indexed terminal-leaf join returning complete paths.
- [x] Independent integer-connectivity oracle: exact256/4,096 full path identities, valid directed edge endpoints, complete node properties/payloads, no duplicate edge/path identities. LIMIT may return any10 valid distinct paths; do not infer an ordering guarantee. Ordered top-k must return exactly the oracle's sequence, including dense duplicate-leaf ties broken by middle ID.
- [x] Deep validation before/after timing and lightweight timed row/error checks; keep validation allocations outside reported execution allocations, and explain any measured validation overhead. No helper-only proof.
- [x] All10 correctness controls pass1.470s; three serial repetitions pass47.746s.
- [x] Dense LIMIT CPU/allocation profile passes8.306s. Trace collecting chain entry point to existing yielding owner before a bounded cap prototype.
- [x] LIMIT candidate opens draft PR#2099 against release/v1.5.5 after fail-first public control,matched deterministic-ID comparison,focused race and affected full Cypher package pass.
- [x] COUNT seam study reuses existing chain callback, path binding and aggregate owners. Both shapes pass full path/count controls and race; dense allocation -13.57% but latency +15.17%. No runtime integration accepted; report in docs/performance/v155-chain-aggregate-seam/comparison.md.
- [ ] Broader top-k and other production-blocker addendum qualification remain.

Limits: this finite two-hop cohort is not an exhaustive qualification of arbitrary-depth exponential traversal, persistent IO, FGAC, clustering or network transports. Existing COUNT/EXISTS/DISTINCT merged changes are overlap to qualify, not a reason to duplicate their canonical owners. Post-experiment production-blocker addendum remains separately tracked in the saved plan.
