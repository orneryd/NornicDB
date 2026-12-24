# Transaction causal closure on release/v1.5.6

Base: 193dbbac8d83adaa9c673f05a11441dbce71d4d6.

- [x] Read the new three-issue status report; retain N152-1062 as a passing regression contract.
- [x] Delegate isolated storage correction, all 13 fail-first public mutation cases, and shared-owner design review to DeepSeek.
- [x] N152-425: reproduce large-label/cache-overflow work; fix key-specific candidate repair through the existing snapshot/index publication owner, not a shorter whole-list scan.
- [x] N152-1039: establish the complete mutation-admission/value provenance boundary (pattern properties/labels, UNWIND, expression and CALL subqueries, path values) and converge it on the existing native source validator.
- [x] Demonstrate all 13 new forms fail before the correction and pass afterward, along with original seven forms and N152-1062.
- [x] Validate snapshot reads, locked-image refresh, abort/retry, namespaces, late publication/pruning, memory bounds, and parallel clients.
- [x] Profile the serial large-label public workload and small ordinary write/read-only controls; verify existing/missing keys and cache overflow with deterministic candidate/read counts; report allocation/latency variability.
- [x] Complete affected package/focused race and inventory/census checks; independently review integrated source and canonical reuse.
- [ ] Review the CI duplicate advisory when it posts; queued checks establish no duplicate verdict.
- [x] Push PR #2506 against release/v1.5.6 with complete local acceptance evidence and explicit CI/release skips.
- [x] Remove eight completed task worktrees, nine task benchmark binaries and generated verifier data without archives; preserve the active PR checkout, original failures, profiles and final verification evidence.

Full combined release verification follows integration; focused and package checks are the PR gate authorized by the maintainer.
