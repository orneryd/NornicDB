# N152-375

- [x] Reproduce against release/v1.5.6 at 107565b9c. After a Heimdall server stopped, its closed work lifetime still governed later async principal and system feed probes.
- [x] Scope manager registration and teardown to the tests. Run the OpenAI constructor followed by both access tests and check allowed and denied actions under the race detector.
- [ ] Confirm the affected package and review results on the PR before integration.
