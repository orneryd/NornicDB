# N152-385

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. The first test inherited the startup flag. Cleanup reset every feature and made later runs depend on execution order.
- [x] Run both TestPerNodeConfig cases with shuffled order and the race detector.
- [ ] Confirm package and review results before integration.
