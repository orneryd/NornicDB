# v1.5.6 cgroup root startup repair

- [x] Reconcile release verification run 51171313559 at 829e2add9: `make-test / command` fails before ordinary server startup because `/sys/fs/cgroup/memory.max` is absent on the Ubuntu runner. Other command failures are downstream readiness and assertion failures.
- [x] Establish the contract from Linux cgroup v2: the hierarchy root has no `memory.max`; a non-root cgroup whose active limit is absent, unreadable, or malformed still fails closed.
- [x] Add a fail-first fixture for a mounted v2 hierarchy root without `memory.max`, plus negative controls for an unreadable root mount and a non-root missing limit.
- [x] Accept only a verified, readable v2 hierarchy root without `memory.max`. Preserve physical-memory sizing and explicit limit clamping for that root.
- [x] Run `pkg/config` and focused command tests, the cgroup race tests, and Linux cross-compilation.
- [x] Open #2483 against `release/v1.5.6` and report exact checks and skips. The local duplicate checker failed to ingest/search `nornicdbcode`; the GitHub advisory analysis is pending.
- [ ] Review the final-head GitHub duplicate finding and any review comments before readiness.
- [ ] Merge and rerun combined release verification on the new release head.
