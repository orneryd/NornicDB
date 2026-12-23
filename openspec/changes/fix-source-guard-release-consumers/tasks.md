# Release CI consumers of mutation-source provenance

- [x] Reproduce the release Bolt failures and replication inventory failure.
- [x] Trace the connection EOF to aggregate scratch escaping into a later WITH; reproduce an out-of-bounds access with a growing projection.
- [x] Keep aggregate scratch owned by its group instead of copying it into emitted rows.
- [x] Preserve the approved whole-entity BEGIN conflict contract: verify the Bolt retryable failure, complete rollback, fresh retry and original final graph outcome.
- [ ] Independently qualify the replication runtime-field disposition and wire/replay regression.
- [ ] Complete focused races and affected package checks, then inspect CI duplicate findings.
- [ ] Open one release repair PR and clean completed task resources without archives.

No snapshot-isolation exception, wire format change or storage migration is introduced.
