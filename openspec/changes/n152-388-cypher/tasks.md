# N152-388

- [x] Reproduce against release/v1.5.6 at 107565b9c. A batch size of one leaked into unrelated tests and exposed concurrent counter updates in the adjacency spy.
- [x] Restore each fixture’s incoming configuration and run pinned relationship fallback assertions with two workers under the race detector.
- [ ] Confirm the affected package and review results on the PR before integration.
