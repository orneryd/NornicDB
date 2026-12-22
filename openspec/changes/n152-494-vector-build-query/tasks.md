# N152-494

- [x] Reproduce named node and relationship vector queries taking the full-storage fallback while the service builds.
- [x] Return the existing search-readiness error until that build completes.
- [x] Check both post-build queries still returns its result.
- [ ] Run the affected package and focused race checks.
- [ ] Review the CI duplicate comment and mark the PR ready.

## Default managed-vector query follow-up

- [x] Reproduce `queryNodes('default', ...)` returning rows from a full storage scan while the service build is blocked.
- [x] Apply the same readiness gate to warm procedure reads with or without a schema index.
- [x] Verify named node and relationship query controls, plus the new default-path test and its race check.
- [ ] Verify the implicit default query resumes once the build completes.
- [ ] Verify blocked default reads make no managed-vector storage scan, including an explicit transaction.
- [ ] Run the affected Cypher package check and review the CI duplicate result.
