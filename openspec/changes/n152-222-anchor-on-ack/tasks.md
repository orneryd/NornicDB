# N152-222: journal the acknowledged vector predecessor

- [x] Reproduce the first unchanged-vector property edit writing vector-sized WAL data.
- [x] Move the recovery anchor to the successful embedding acknowledgement, using the existing anchor writer and proof cache.
- [x] Assert the first property edit stays bounded and journal-only replay preserves vectors and properties.
- [x] Verify failed embedding writes do not claim an anchor or a rejected native write. The accepted native action followed by a failed anchor reports CommitApplied.
- [x] Run affected storage and focused race checks. The complete storage package remains a separate verification gate.
- [x] Measure embedding write latency and WAL bytes against the release base; exact journal-only recovery still journals each newly acknowledged vector image once. On 200 2,048-dimensional vectors, acknowledgement moved from 7.6 ms and 440 WAL bytes to 20.4 ms and 2.05 MB. This cost moved from the first subsequent property edit; cumulative initial write bytes did not improve.
- [ ] Review duplicate-checker findings and release CI after opening the PR.
