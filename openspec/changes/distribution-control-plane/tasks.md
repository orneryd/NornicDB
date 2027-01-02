# Distribution control plane

- [x] Expose local replication status, mode, and acknowledgement policy.
- [x] Support the operator-verified power-off observation and file-backed audit path.
- [x] Refuse a missing or negative peer fence response.
- [x] Surface explicit composite routing and per-constituent observation.
- [x] Document the layout and component intent for the ten usability heuristics.
- [x] Export and verify a native graph-and-schema checkpoint and restore it into a private persistent store.
- [x] Read bounded native graph and schema journal batches after a verified cut and refuse retired or corrupt history.
- [x] Stage checkpoint and journal input durably and rebuild an unpublished standby store from local staging after reopening.
- [x] Transfer authenticated native baselines and journal batches on the live peer protocol. Preserve async acknowledgements and require the native durable receipt for quorum graph writes and transactional schema changes.
- [x] Persist a local fence and a verifier-approved role transition across restart.
- [x] Bind operator-confirmed promotion to the verified native cut and source epoch. Reseed the returning standby at a native checkpoint with a paired graph projection position.
- [x] Qualify two-node promotion and rejoin for a single physical store with real servers, write-behind enabled, and both acknowledgement policies.
