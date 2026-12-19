# N152-383 and N152-380

- [x] Reproduce against release/v1.5.6 at 107565b9c. The wire client can receive SUCCESS before the server releases its last reservation. Two routing fixtures also bypass disconnect handling and leave transactions visible to the idle monitor.
- [x] Use the existing bounded zero-reservation check and disconnect rollback. Verify both routing tests followed by the idle transaction test, plus 900 race-enabled request runs.
- [ ] Confirm the affected package and review results on the PR before integration.
