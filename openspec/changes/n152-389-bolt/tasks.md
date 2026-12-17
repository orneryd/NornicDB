# N152-389

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. Three seconds without a visible change could end the wait before an atomic batch appeared on the follower. Poll for equality within the existing 20-second budget.
- [x] Run TestClusterJournalParity/ha-async/embedded/below with the race detector.
- [ ] Confirm package and review results before integration.
