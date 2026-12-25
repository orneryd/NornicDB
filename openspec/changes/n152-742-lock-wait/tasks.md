# N152-742: contended entity lock handoff

- [x] Reproduce the release-head queue slowdown with 400 contending writers.
- [x] Keep cycle detection at the wait edge that can create a cycle.
- [x] Verify the focused queue and existing fairness/deadlock checks.
- [ ] Verify the affected storage package and focused race and Bolt paths.
- [ ] Compare the queue timing and review duplicate lock owners.
- [ ] Open a release/v1.5.6 PR with exact-head verification and evidence.
