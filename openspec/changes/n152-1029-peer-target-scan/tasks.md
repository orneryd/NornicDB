# N152-1029 (report N152-888)

- [x] Reproduce the ten full target-label scans on release/v1.5.6 after an unrelated peer commit, including the public Cypher batch.
- [x] Reuse the storage layer's bounded physical changed-node scope; retain the full scan when that scope is incomplete.
- [x] Check peer-created node admission, coarsened-scope fallback, and the public writer under the race detector.
- [x] Compare serial baseline and candidate measurements on an unindexed 500-node label.
- [x] Run both affected package suites on the final candidate.
- [ ] Review exact-head CI duplicate results and mark the PR ready.
