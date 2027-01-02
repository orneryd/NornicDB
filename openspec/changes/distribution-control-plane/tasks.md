# Distribution control plane

- [x] Expose local replication status, mode, and acknowledgement policy.
- [x] Support the operator-verified power-off observation and file-backed audit path.
- [x] Refuse a missing or negative peer fence response.
- [x] Surface explicit composite routing and per-constituent observation.
- [x] Document the layout and component intent for the ten usability heuristics.
- [x] Export and verify a native graph-and-schema checkpoint and restore it into a private persistent store.
- [x] Read bounded native graph and schema journal batches after a verified cut and refuse retired or corrupt history.
- [x] Stage checkpoint and journal input durably and rebuild an unpublished standby store from local staging after reopening.
- [ ] Transfer baselines and journal batches over the live HA peer protocol, publish the verified standby store, and route async and quorum acknowledgements through the native cut.
- [x] Persist a local fence and a verifier-approved role transition across restart.
- [ ] Bind durable authority to the verified checkpoint and peer generation. Reconcile or reseed the previous primary while it stays fenced.
- [ ] Qualify two-node promotion and rejoin with real servers for both acknowledgement policies.
