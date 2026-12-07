# Shared SIMD file scoring candidate

- [x] Profile and compare scalar/shared-SIMD primitives before changing production scoring.
- [x] Keep mapped and ReadAt paths on the same existing shared kernel; reuse one decoded scratch row, with no per-vector allocation or unsafe byte reinterpretation.
- [x] Preserve the existing batching, row bounds, error, EOF, lock and cancellation owners.
- [x] Pass direct/pipeline parity, clamped queries, numeric-reference, zero/self, output ownership and error-path contracts (five top-level tests, no skips/failures).
- [x] Measure matched baseline/candidate across all 16 mapped/unmapped × scorer/pipeline × dimension/pool configurations, summarizing initial and follow-up control results in the linked report.
- [x] Balanced full-matrix runs show lower median time in all measured cells; isolated small-case timing remains host-variable and is not a universal latency guarantee.
- [x] Complete affected-package and focused race checks (1,183 package passes/11 skips; seven race passes/no skips).
- [x] Complete actual committed-diff review; correct the allocation wording and independently inspect kernel wrappers/tails and mapped lookup preconditions. Other-architecture runtime and retrieval qualification remain pending.
- [x] Matched SciFact quality: 300 queries/30,000 rows in each arm, file-scorer reached, all five RRF and BM25 metric deltas zero; provider/passage difference from historical Ollama explicitly scoped.
- [x] Open separate draft PR #2098 against release/v1.5.5 with explicit remaining qualification gates.

This candidate deliberately changes float32 accumulation order and may alter low score bits and near-tie order. Mapped/unmapped path equality remains exact. No storage format, API signature, normalization or default configuration changes are introduced. No full local release-verifier pass is claimed. Shared inventory fix #2096 has merged. Rebased onto release 06ff26bc7 after #2095/#2096/#2097; affected file-scoring source/tests unchanged, combined-head checks pending.

- [x] Re-run package/race checks on the combined source: Search1185 passes/11 skips, lexical41 passes, finalCLI9 passes; Search7/CLI2 focused race passes with no skips.

- [x] Reproduce benchmark startup-readiness race with a fail-first CLI regression; join the canonical BuildSearchIndexes owner before the first measured query.
- [x] Complete corrected paired quality runs, documenting the invalid initial run rather than treating it as a numeric regression verdict.

- [x] Maintainer-requested PR evidence cleanup: retain only the linked comparison report; remove raw logs, benchmark/profile dumps, retrieval outputs, overlays and supporting JSON artifacts. Runtime and test source unchanged.
