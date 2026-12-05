# N15-113 composite capability errors

- [x] Preserve the original two-constituent partial-read audit and demonstrate the absent error channels.
- [x] Make the four aggregate composite capability reads return the original participant failure and no partial value.
- [x] Migrate Qdrant, schema bootstrap, search warmup/clustering, pending-embedding status, and revision-based caches to checked dispatch.
- [x] Cover nested WAL/namespace wrappers, FGAC revision safety, and public Qdrant/schema consumers.
- [x] Return composite lifecycle status/control/snapshot-reader access failures and migrate DB lifecycle consumers to checked wrapper dispatch.
- [x] Register composite events through the existing checked subscription owner and avoid partial registration on constituent access failure.
- [x] Finish affected-package verification and review exact integrated source before marking the PR ready.
- [x] Resolve the legacy callback no-error contract: return participant errors through all six registrations and report failed GraphQL event wiring when a subscription opens.
- [ ] Run combined release verification on the integrated release branch when the maintainer requests it.
