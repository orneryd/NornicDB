# N15-113 composite capability errors

- [x] Preserve the original two-constituent partial-read audit and demonstrate the absent error channels.
- [x] Make the four aggregate composite capability reads return the original participant failure and no partial value.
- [x] Migrate Qdrant, schema bootstrap, search warmup/clustering, pending-embedding status, and revision-based caches to checked dispatch.
- [x] Cover nested WAL/namespace wrappers, FGAC revision safety, and public Qdrant/schema consumers.
- [ ] Finish affected-package verification and review exact integrated source before opening the PR.
- [ ] Resolve the remaining lifecycle and legacy callback no-error contracts before closing the umbrella Plane ticket.
- [ ] Run combined release verification on the integrated release branch when the maintainer requests it.
