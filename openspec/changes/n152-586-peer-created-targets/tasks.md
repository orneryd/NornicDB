# N152-586: peer-created targets in explicit writers

- [x] Reproduce the inline-property/WHERE divergence on the current release head through two executors sharing one store.
- [x] Establish the write-current versus snapshot-read contract from the report's Neo4j 5.26.30 comparison; retain snapshot-only ordinary reads.
- [x] Route the affected write forms through the shared target admission and lock recheck.
- [x] Cover keyed WHERE and an AND conjunct, WITH, DELETE, later statements, MERGE without SET, indexed lookup, rollback, and own-write orderings with deterministic peer commit sequencing. Opaque tails remain snapshot-only.
- [x] Run focused race and affected-package checks; compare the no-peer hot path against the release base. Storage and Cypher packages pass, and the corrected snapshot regression passes under the race detector. Three serial 500-node benchmark repetitions put the median WHERE SET at 1.464 to 1.472 ms and existing MERGE at 1.077 to 1.078 ms (base to candidate).
- [ ] Review duplicate candidates and open one PR against `release/v1.5.6` only after the integrated correction passes.
