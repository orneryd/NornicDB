# N152-394

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. Maintenance can publish a replacement after the shared build returns. The transition then reinserted queued changes into the retired graph and published it again. Use the graph serving the validated generation under the publication locks.
- [x] Run TestRuntimeTransitionDoesNotReplayIntoServingGraph in both publication orders, plus retirement and mutation ownership controls.
- [ ] Confirm package and review results before integration.
