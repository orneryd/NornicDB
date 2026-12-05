# N145-12 current-release forwarding matrix

- [x] Confirm the existing forwarded preparation implementation is present on `release/v1.5.4`.
- [x] Add a public follower/leader regression for leaf and homogeneous bulk commands across supported modes.
- [x] Prove the regression detects a lost caller context by temporarily replacing the preparation context with `context.WithoutCancel`; restore the production source afterward.
- [x] Run the focused matrix, its race check, and `go test ./pkg/replication -count=1` on the final test source.
- [ ] Review the PR and run shared release verification on the integrated release head.

This PR adds regression coverage only. The current release code already preserves caller cancellation before acceptance; it does not need a second production implementation.
