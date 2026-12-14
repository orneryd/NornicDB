# SIMD accumulator feasibility — primitive evidence only

- [x] Confirm the current scalar file loop is the measured CPU owner.
- [x] Compare scalar/shared-SIMD primitives serially at 128/1024 dimensions and 32/4096 vectors, four 500 ms samples per configuration, with a separate CPU-profile comparison.
- [x] Measure score bit changes and reference errors at dimensions 128/130/1023/1024, including near ties and zero/self/duplicate inputs.
- [x] Publish primitive speed, zero-allocation observations, ranking/threshold diagnostics, exact harness and raw samples.
- [ ] Qualify an actual file-scorer candidate on mapped and ReadAt paths, public consumers, numeric boundaries and recorded SciFact retrieval metrics before accepting a runtime change.

No production scoring change is implemented or accepted. The scalar primitive is only the arithmetic component, not the unmapped decode path. Artificial midpoint comparisons are diagnostics, not defect/pass-fail claims. Code-graph retrieval is incomplete; parent inspected current source. No full local release verification or docs-portal pass is claimed for this research evidence.
