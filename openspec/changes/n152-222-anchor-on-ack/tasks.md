# N152-222: journal the acknowledged vector predecessor

- [x] Reproduce the first unchanged-vector property edit writing vector-sized WAL data.
- [x] Move the recovery anchor to the successful embedding acknowledgement, using the existing anchor writer and proof cache.
- [x] Assert the first property edit stays bounded and journal-only replay preserves vectors and properties.
- [x] Verify failed embedding writes do not claim an anchor or a rejected native write. The accepted native action followed by a failed anchor reports CommitApplied.
- [x] Run affected storage and focused race checks. The complete storage package remains a separate verification gate.
- [x] Measure embedding write latency and WAL bytes against the release base; exact journal-only recovery still journals each newly acknowledged vector image once. On 200 2,048-dimensional vectors, acknowledgement moved from 7.6 ms and 440 WAL bytes to 20.4 ms and 2.05 MB. This cost moved from the first subsequent property edit; cumulative initial write bytes did not improve.
- [x] Reproduce and correct namespaced relative-ID anchoring on the public Go route, including a local ID containing a colon; assert live and journal-only recovered vectors after the first edit.
- [x] Run the ten-node journal control on base and candidate: first-edit bytes fell 315,840 to 16,480; combined acknowledgement plus edit bytes stayed 337,920.
- [x] Review the original CI duplicate-checker findings and post an evidence-backed disposition on the PR.
- [ ] Run the affected storage package and focused race checks on the rebased head with the relative-ID correction.
- [ ] Recheck CI and duplicate findings after pushing the corrected head.
