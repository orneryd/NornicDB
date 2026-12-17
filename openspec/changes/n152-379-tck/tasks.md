# N152-379

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. Concurrent runs reset the same database during another test’s setup and assertions. Each reference user now takes an OS lock for the exact URI until cleanup. The lock covers processes sharing the same user cache directory. Separate hosts and different URI aliases still require separate fixtures.
- [x] Run two TestFixedDifferentialCorpusMatchesPinnedNeo4j processes against a single dedicated Neo4j 5.26.30 reference. Exercise exclusive ownership and release with TestReferenceLeaseLifetime.
- [ ] Confirm package and review results before integration.
