# N152-222: journal the acknowledged vector predecessor

- [x] Reproduce the first unchanged-vector property edit writing vector-sized WAL data.
- [x] Move the recovery anchor to the successful embedding acknowledgement, using the existing anchor writer and proof cache.
- [x] Assert the first property edit stays bounded and journal-only replay preserves vectors and properties.
- [x] Verify failed embedding writes do not claim an anchor or a rejected native write. The accepted native action followed by a failed anchor reports CommitApplied.
- [x] Run affected storage and focused race checks. The complete storage package remains a separate verification gate.
- [x] Measure embedding write latency and WAL bytes against the release base; exact journal-only recovery still journals each newly acknowledged vector image once. On 200 2,048-dimensional vectors, acknowledgement moved from 7.6 ms and 440 WAL bytes to 20.4 ms and 2.05 MB. This cost moved from the first subsequent property edit; cumulative initial write bytes did not improve.
- [x] Reproduce and correct namespaced relative-ID anchoring on the public Go route, including a local ID containing a colon; assert live and journal-only recovered vectors after the first edit.
- [x] Run the ten-node journal control on base and candidate: first-edit bytes fell 315,840 to 16,480; combined acknowledgement plus edit bytes stayed 337,920.
- [x] Verify several later property edits remain small and preserve the vectors through journal-only replay.
- [x] Verify the exact 200-vector, 2,048-dimensional first-edit case and journal-only replay. The release head wrote 2,049,672 bytes; the candidate wrote 632 bytes.
- [x] Verify a second acknowledgement for the same node replaces the predecessor proof, and replay restores the latest vectors.
- [x] Run the opt-in 258-node, 6,058-vector, four-edit journal and replay control. On the shared test shape, first-edit bytes fell from 62,504,024 to 340,464. The full initial journal total remained about 62.74 MB because journal-only recovery needs one complete acknowledged vector image. The public Cypher fixture now asserts total WAL growth, not just the small entity-commit record: 331,216 to 2,336 bytes for the first edit and 307,920 to 0 bytes of vector-count-dependent growth.
- [x] Review the original CI duplicate-checker findings and post an evidence-backed disposition on the PR.
- [ ] Run the affected storage package and focused race checks on the rebased head with the relative-ID correction.
- [ ] Recheck CI and duplicate findings after pushing the corrected head.
