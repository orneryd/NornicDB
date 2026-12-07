# Chained aggregate streaming experiment

Objective: measure whether feeding final admitted chain paths directly into existing row binding and aggregation reduces cost enough to justify a public pipeline change. This is a lab adapter, not production routing or complete public-query qualification.

- [x] DeepSeek read-only investigation `8f49918d0433442d86f90865f8468cf5` completed; parent independently inspected actual chain callback, row-source callers and aggregate retention. Graph retrieval incomplete; no clean duplicate verdict.
- [x] Reuse the exact deterministic-ID sparse/dense fixture from the public expansion matrix; factor its setup into one testing helper rather than copying graph construction.
- [x] Both experimental arms reuse existing traversal, path bindings and `pipelineApplyReturnSource`; only final path collection versus callback delivery changes. Keep all runtime source unchanged.
- [x] Verify count and all retained full paths, including topology, payload and unique identities, for both consumers.
- [x] Run controls with the race detector and public expansion matrix smoke after fixture extraction.
- [x] Run four serial matched-input arms (YCCY), CPU/alloc profiles; report latency/bytes and variability without calling a seam-only result a public-query gain.
- [x] Decision: withhold production integration. Dense bytes fall13.57%, but latency rises15.17% in paired runs and8.86% in the profiled follow-up. This seam does not establish end-to-end public-query cost; retain the reproducible evidence without adding a runtime route.

No separate COUNT walker, storage bypass, ownership elision, persistent format change or new planner feature. Full release verification remains later. Other release blockers retain their existing plan addendum; this experiment does not qualify them.
