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
- [x] Resolve operator decisions for 6c, embedded-only 7c/10 and cache sizing.
- [ ] Integrate, run affected public paths and races, compare scoped performance with CPU profiles.
- [ ] Run verification preview and verifier against the actual release base, report all limits.
- [x] Open one release PR with reproduction and validation matrix (draft PR #2549).

Current integration includes temporal/duration, async schema, index retirement,
ID reuse, list ownership and runtime-aware limits, cascade projection, cache
teardown and fixture/status corrections. Focused list and cascade normal/race
checks pass. Indexed cascade commit latency remains 3.9–9.8% slower, so its
performance gate is unresolved. Combined verification and the official allocation
ratchet are in progress. The regenerated stored-entity census and lexical/URL
inventory guards pass; the full context-capture check remains pending.

Logical population implementation is excluded: its experimental original 22
cases pass, but four WITH-filter cases and three harmless cross-effect changes
still fail. Tests/design are checkpointed separately at `7e2f55dcf`; this is
unaccepted work, not part of PR #2549's product changes.
The user selected the memory-aware list ceiling (6c) and retained the report
exclusions for embedded-only 7c/10. The shared read-cache size stays configurable;
its existing operator setting will be named in the release notes.
