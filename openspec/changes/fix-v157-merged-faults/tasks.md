# v1.5.7 merged fault follow-up

Baseline `50d0e0cecf5f762bb29454ae9f73f1eaabe2808c`, release/v1.5.7.

- [x] Read supplied report and refresh tracker evidence, including withdrawn patches.
- [x] Reproduce and correct canonical temporal uniqueness during creation and transaction writes (1302).
- [x] Reproduce and correct atomic async unique-policy publication (1303).
- [x] Reproduce and correct property lookup retirement, including unlabeled fallback (1304).
- [ ] Reproduce and correct stale mutation populations through the shared read-observation owner (1039).
- [ ] Reproduce and correct DETACH DELETE retained relationship images and recovery indexing (1309).
- [ ] Reproduce and correct list lifetime, memory limits, quoted range and parameter contracts (1305/1306/1307/1313).
- [x] Reproduce and correct ID restart maxima and free-list scan progress (1215).
- [x] Reproduce and correct cache fill after store close (1299).
- [ ] Resolve applicable source inventories, fixture ownership and suite-leak regressions.
- [ ] Resolve operator decisions for 6c, embedded-only 7c/10 and cache sizing.
- [ ] Integrate, run affected public paths and races, compare scoped performance with CPU profiles.
- [ ] Run verification preview and verifier against the actual release base, report all limits.
- [ ] Open one release PR with reproduction and validation matrix.

Current integration: temporal/duration, async schema, index retirement, ID reuse,
quoted-range/parameter types, cache teardown and fixture/status corrections.
Cascade projection is a draft checkpoint pending current-predecessor review and
commit-inclusive performance measurements. Logical population and list lifetime
experiments remain unaccepted until their controls and integrated checks pass.
The user selected the memory-aware list ceiling (6c) and retained the report
exclusions for embedded-only 7c/10. The shared read-cache size stays configurable;
its existing operator setting will be named in the release notes.
