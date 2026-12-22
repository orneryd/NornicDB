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
- [x] Verify the implicit default query resumes once the build completes, including the explicit transaction read.
- [x] Verify the blocked direct default read makes no managed-vector storage scan. The explicit transaction returns the build error; its concrete transaction stream bypasses the direct-path scan probe, while the shared gate precedes fallback in source.
- [x] Rerun the public build/refusal/resumption test on the rebased worktree from release `8912972758c9`.
- [x] Rerun the public build/refusal/resumption test after the later release-base advance to `47918666689c`; both disabled-service controls also pass on corrected source.
- [ ] Rerun focused race and the vector guide docs check on the final committed head.
- [x] Fail-first the adjacent disabled-service path: on release base `47918666689c`, a populated store scanned once and an empty store returned no-such-index instead of the documented empty result.
- [x] Verify the disabled-service return moved before implicit population discovery, with the post-selection guard retained, against both disabled cases and the original build case in the focused public test.

The final-head focused race compile was interrupted for the serial full-size
measurement (exit 130). It is incomplete and must be rerun before readiness.
- [ ] Run the affected Cypher package check and review the CI duplicate result.
