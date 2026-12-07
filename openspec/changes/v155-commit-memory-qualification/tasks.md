# Production memory qualification

Frozen baseline: `5707d7aa06291514f5fdb720c81368d738179062`.

- [x] Recover original S28/S63 source from Plane comments and preserve it unchanged.
- [x] Confirm original assertion, encryption default, workload sizes and latest retest evidence.
- [x] Restart runaway host service; record residual CPU activity as a timing limitation.
- [x] Run serial encrypted S28 inline/worker matrices at 86, 172 and 258 sources, with CPU/allocation profiles. Both 258-source cases fail the original allocation bound.
- [ ] Compare S63 concurrent-update scales, preserving default timeout and explicit memory limits.
- [ ] Fix reproduced causal owners with failing regressions and matched measurements.
- [ ] Run focused, race and affected-package checks for product changes.
- [ ] Publish pertinent comparison evidence and update the experiment plan.

No relaxed allocation assertion, encryption bypass, reduced durability or projected full-scale result counts as acceptance.
