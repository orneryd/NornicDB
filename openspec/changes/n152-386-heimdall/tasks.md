# N152-386

- [x] Reproduce against release/v1.5.6 at 107565b9c. A coverage hook left its cancellation plugin installed for unrelated streaming requests.
- [x] Share the autocomplete test’s scoped manager, restore its predecessor and use the existing event dispatcher and post-execute pool. Check manager identity and streaming after the hooks run under the race detector.
- [ ] Confirm the affected package and review results on the PR before integration.
