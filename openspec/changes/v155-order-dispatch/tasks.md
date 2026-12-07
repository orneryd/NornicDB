# Ordered-query dispatch experiment

- [x] Freeze release base06ff26bc7e6417839baa604df4c0682ae7f953e5 plus research harness7bff77f011778cb77f41395167c42104b5a6e3d6; runtime identical to release.
- [x] Fresh sparse/dense public ordered-top10 CPU/allocation profiles, serial5s. Dense16.271ms; ordering19.17% cumulative CPU, common comparison12.11%. No performance claim from profile totals.
- [x] Read-only DeepSeek owner/reuse review64154fb3115e40a68319994813bf3793; parent traced actual ordering consumer and existing numeric comparator. Graph retrieval incomplete.
- [x] Compare a guarded int64/int64 dispatch to the same existing exact integer comparison owner; leave other type routing, stable sorter, pagination and cancellation unchanged. Prototype through a source overlay, no runtime commit before measurement.
- [x] Initial public normal controls pass in both binaries:integer/float/string inputs,integer boundaries,nulls and ties; existing materialized cancellation/stability and indexed/WITH controls. Broader qualification of an accepted runtime candidate remains pending.
- [x] Serial21-cell short CBBC matrix plus28 long BCCB cells and candidate CPU profile complete. Longer integer public ordering -27.01%,dense ordered graph -9.96%; string +1.20% with overlapping ranges. Sparse count +3.61% remains an observational limit.
- [ ] Try native string dispatch through the same comparator/standard string owner; compare against the original baseline before choosing a production candidate.
- [x] Separately fix the reproduced ordered-WITH scope reliability defect in PR#2100; full Cypher package7,030 passes/44 skips,focused/race10 each and repeated benchmark inputs pass.
- [ ] If accepted, separate draft PR against release/v1.5.5 after focused/race and full affected-package checks. Otherwise discard runtime prototype, retain only a concise linked report.

Keep only pertinent comparison reports in a PR. Raw lab measurements remain local; no archives, generated corpus or executables retained after qualification. This is a dispatch experiment, not a new bounded top-k algorithm or full release verification.
