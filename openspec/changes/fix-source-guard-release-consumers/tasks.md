# Release CI consumers of mutation-source provenance

- [x] Reproduce the release Bolt failures and replication inventory failure.
- [x] Trace the connection EOF to aggregate scratch escaping into a later WITH; reproduce an out-of-bounds access with a growing projection.
- [x] Keep aggregate scratch owned by its group instead of copying it into emitted rows.
- [x] Preserve the approved whole-entity BEGIN conflict contract: verify the Bolt retryable failure, complete rollback, fresh retry and original final graph outcome.
- [x] Independently qualify the replication runtime-field disposition and wire/replay regression.
- [x] Complete focused races, all three affected packages, lexical population, vet and serial aggregate controls.
- [x] Prepare one release repair with exact evidence and recorded skips; CI duplicate review and workspace cleanup are recorded on the PR.
- [ ] Complete combined release verification after integration, as reserved by the approved batch gate.

No snapshot-isolation exception, wire format change or storage migration is introduced.
