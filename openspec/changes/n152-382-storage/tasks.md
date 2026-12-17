# N152-382

- [x] Reproduce against release/v1.5.6 at 107565b9c. The benchmark closed its first engine twice and leaked its final replacement at every size.
- [x] Measure one fresh engine per iteration and report construction, bulk creation or close failures. Exercise sizes 10, 100 and 1,000 over multiple iterations.
- [ ] Confirm the affected package and review results on the PR before integration.
