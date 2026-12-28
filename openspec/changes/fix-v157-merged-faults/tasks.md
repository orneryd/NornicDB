# v1.5.7 merged fault follow-up

Baseline `50d0e0cecf5f762bb29454ae9f73f1eaabe2808c`, release/v1.5.7.

- [x] Read supplied report and refresh tracker evidence, including withdrawn patches.
- [x] Reproduce and correct canonical temporal uniqueness during creation and transaction writes (1302).
- [x] Reproduce and correct atomic async unique-policy publication (1303).
- [x] Reproduce and correct property lookup retirement, including unlabeled fallback (1304).
- [x] Reproduce current stale counts and false conflicts on exact b2c: all58 planned cases executed.
- [ ] Complete the correction through the shared read-observation owner (1039).
- [ ] Reproduce and correct DETACH DELETE retained relationship images and recovery indexing (1309).
- [x] Reproduce and correct list lifetime, memory limits, quoted range and parameter contracts (1305/1306/1307/1313); current-head qualification remains below.
- [x] Reproduce and correct ID restart maxima and free-list scan progress (1215).
- [x] Reproduce and correct cache fill after store close (1299).
- [ ] Resolve applicable source inventories, fixture ownership and suite-leak regressions.
- [x] Resolve operator decisions for 6c, embedded-only 7c/10 and cache sizing.
- [ ] Integrate, run affected public paths and races, compare scoped performance with CPU profiles.
- [ ] Run verification preview and verifier against the actual release base, report all limits.
- [x] Open the original release PR with reproduction and validation matrix (#2549, subsequently merged externally).

Current integration includes temporal/duration, async schema, index retirement,
ID reuse, list ownership and runtime-aware limits, cascade projection, cache
teardown and fixture/status corrections. Focused list and cascade normal/race
checks pass. Indexed cascade commit latency remains 3.9–9.8% slower, so its
performance gate is unresolved. Preceding combined product verification atbf169
passed130m38s. Common fixture verification atc1f0cd0 passed131m7s, including
the official allocation ratchet, conformance and protocol differential checks.
These do not qualify the later fixture heads; fresh verification remains pending.

Logical population implementation is excluded: an earlier unaccepted prototype
passed the original22 cases, but four WITH-filter cases and three harmless
cross-effect changes still failed. Tests/design are checkpointed separately at `7e2f55dcf`; this is
unaccepted work, not part of PR #2549's product changes.
The user selected the memory-aware list ceiling (6c) and retained the report
exclusions for embedded-only 7c/10. The shared read-cache size stays configurable;
its existing operator setting will be named in the release notes.

## Release verification follow-ups (#2550 / #2551)

- [x] Separate admissible index-retirement and mixed-label fallback fixtures.
- [x] Replace probabilistic memory-pool overlap with the existing statement gate.
- [x] Require all five exact retired census identities without changing SSA policy.
- [x] Reproduce partial startup clustering at185 followed by failed final200.
- [x] Establish startup10 then complete growth200 under the existing sampling mutex; focused normal and race pass.
- [x] Qualify deterministic BSP worker/exporter barriers and exact drop/export accounting:18 normal and18 race cases pass.
- [ ] Verify the integrated current heads after propagating timing-fixture repairs.
- [x] Fresh storage-census mutant part4 passed266.067s at e125 after its ENOSPC build failure; this is preceding-source evidence.

The preceding bf169831f full verifier passed; this does not qualify later heads.
Fresh full capture-census passed at47aacc6cd and6405c038e. Earlier47aacc6cd
verification exposed BSP queue-depth and clustering timing failures; automatic
retry successes do not erase first-attempt failures. Corrections preserve the
production queue and20% growth policies. No F4 experimental implementation is
part of either follow-up PR. The original indexed1000-edge cascade latency
regression remains unresolved. Qualifying CI awaits administrator approval.

## Projection-cache fixture isolation follow-up

- [x] Reproduce repeated cache eviction assertion on an exact C1 conformance binary: count2 first pass, second failure expected1/actual4096.
- [x] Isolate the serial fixture cache map under its existing mutex and restore the suite map on cleanup; keep all capacity and result-ownership assertions unchanged.
- [x] Focused thirteen-entrypoint checks passed117 normal and117 race executions (count3, CPU1/2/3), with source/binary hashes unchanged.
- [x] Propagate the shared correction to both follow-up PRs; integrated fcd8112/b2c0087 each passed117 normal and117 race executions.
- [ ] Reverify the updated heads against their actual release base.

This correction changes only fixture ownership, not production cache capacity or behavior. The frozen C1 verifier passed; its results do not qualify the later fixture head. F4 prototype work and the original cascade latency gate remain separate and open.

## Fresh current-source F4 evidence

At b2c0087, the exact58-case pack executed without skips or fixture failures:
22conditions produced9 stale-count commits and5 false conflicts; the four other
write routes produced8 synchronous stale-count commits across wait/nonwait modes.
All14 write-behind route cells returned fresh counts. Eight harmless forms
completed3840 attempts with zero refusals or retries. Source hashes were unchanged.
The test pack is isolated outside these PRs; no F4 correction is claimed.

Current scalar/cascade follow-up runtime is unchanged by this status update.
Quiet cascade qualification remains incomplete after two external-load stops.
Active worktrees/evidence remain necessary; completion cleanup is deferred.

## Integrated release verification follow-up

- [x] Reproduce the endpoint non-egress inventory drift on integrated release source (`941387a68`, base `3ee4020ce`; three built-in test attempts).
- [x] Review `endpointSegment` and its graph traversal callback; refresh only its exact expression classification.
- [x] Verify the corrected inventory with all observability package tests and the race detector: each 272 passed, zero failed, one intentional golden-regeneration skip.
- [ ] Re-run combined release verification after propagating the shared inventory fix; prior canceled runs do not qualify the release.
