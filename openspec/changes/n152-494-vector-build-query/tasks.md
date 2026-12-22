# N152-494

- [x] Reproduce named node and relationship vector queries taking the full-storage fallback while the service builds.
- [x] Return the existing search-readiness error until that build completes.
- [x] Check both post-build queries still returns its result.
- [ ] Run the affected package check.
- [x] Run the focused public regression with the race detector on committed head `43f9e0925`.
- [x] Review the CI duplicate comment for committed head `43f9e0925`; it reports no findings, and current-source ownership is documented on the PR.
- [ ] Mark the PR ready after package and docs checks.

## Default managed-vector query follow-up

- [x] Reproduce `queryNodes('default', ...)` returning rows from a full storage scan while the service build is blocked.
- [x] Apply the same readiness gate to warm procedure reads with or without a schema index.
- [x] Verify named node and relationship query controls, plus the new default-path test and its race check.
- [x] Verify the implicit default query resumes once the build completes, including the explicit transaction read.
- [x] Verify the blocked direct default read makes no managed-vector storage scan. The explicit transaction returns the build error; its concrete transaction stream bypasses the direct-path scan probe, while the shared gate precedes fallback in source.
- [x] Rerun the public build/refusal/resumption test on the rebased worktree from release `8912972758c9`.
- [x] Rerun the public build/refusal/resumption test after the later release-base advance to `47918666689c`; both disabled-service controls also pass on corrected source.
- [x] Rerun focused race on committed head `43f9e0925`.
- [ ] Run the vector guide docs check.
- [x] Fail-first the adjacent disabled-service path: on release base `47918666689c`, a populated store scanned once and an empty store returned no-such-index instead of the documented empty result.
- [x] Verify the disabled-service return moved before implicit population discovery, with the post-selection guard retained, against both disabled cases and the original build case in the focused public test.

An earlier focused race compile was interrupted for the serial full-size
measurement (exit 130). The subsequent exact-source race rerun passed.
- [ ] Run the affected Cypher package check. A bounded fresh-process run must
  account for the complete package inventory without calling an interrupted
  monolithic run a pass.
