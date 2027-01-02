# Distribution control plane

- [x] Expose local replication status, mode, and acknowledgement policy.
- [x] Support the operator-verified power-off observation and file-backed audit path.
- [x] Refuse a missing or negative peer fence response.
- [x] Surface explicit composite routing and per-constituent observation.
- [x] Document the layout and component intent for the ten usability heuristics.
- [x] Export and verify a native graph-and-schema checkpoint and restore it into a private persistent store.
- [ ] Install verified baselines on live standbys and replicate subsequent native graph and schema records.
- [x] Persist a local fence and a verifier-approved role transition across restart.
- [ ] Bind durable authority to the verified checkpoint and peer generation. Reconcile or reseed the previous primary while it stays fenced.
- [ ] Qualify two-node promotion and rejoin with real servers for both acknowledgement policies.
