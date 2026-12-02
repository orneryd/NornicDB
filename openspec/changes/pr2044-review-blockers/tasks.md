# PR #2044 review blockers

- [x] Bound persisted JWT revocation state while preserving fail-closed revocation under saturation.
- [x] Reject malformed persisted revocation state without re-admitting an old token.
- [ ] Bound active passkey challenges per trusted caller without blocking other callers.
- [ ] Replace passkey finish's account scan with a current account-ID lookup.
- [ ] Verify the combined public HTTP, Bolt, persistence, UI, docs and package paths; push to PR #2044.
