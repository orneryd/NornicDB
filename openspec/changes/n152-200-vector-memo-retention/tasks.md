# N152-200 / N152-597 — Bound open vector update retention

- [x] Reproduce the addendum-derived 258-node, four-statement update against the release head; reporter's original file was unavailable.
- [x] Measure open-transaction retained heap and verify all 6,058 vectors after rollback and commit.
- [x] Reuse the private first decode and preserve detached public/full-observer images through four successive writes.
- [x] Prove immutable Badger chunks by bounded full key and positive item version; use SHA-256 for staged, zero-version and oversized-key records.
- [x] Avoid pending-vector copies in metadata-only Cypher rows while preserving explicit vector properties, `RETURN n`, direct reads and search.
- [x] Run focused ownership, collision, retry, WAL recovery, CDC and race checks.
- [x] Compare matched release-base/candidate S28, no-vector, 1/32 four-client and derived 258-node controls.
- [x] Complete exact-source full storage/config/CLI packages and bounded fresh-process Cypher/server inventories.
- [x] Crosscompile config/CLI test binaries for Linux arm64, Linux amd64 and Windows amd64; test checked cgroup/physical auto sizing and explicit precedence.
- [x] Complete final-source full-size workload in a 16 GiB/no-swap Linux cgroup with every source read back.
- [x] Review seven CI duplicate candidates and document dispositions on the PR.
- [ ] Run combined release verification on the integrated release branch after merge, as directed for this batch.

## Final-source evidence

Runtime source `d3212737810d0648da99510ba736858a7886a873` against release base `c5a835ed68788fb7197468945bb8b561e7e2abb3`. The derived 258-node control carried 6,058 unchanged vectors (47.3 MiB raw). Open-transaction retained heap fell 169.6 to 59.9 MiB (64.7%), about 12.6 MiB above one raw copy for node and transaction metadata. Both arms passed rollback/readback. A permanent bounded four-write ownership regression is committed; the reporter's original file was unavailable.

Four matched S28/default-WAL pairs had release commit times `[163,158,154,158]` ms and candidate `[158,162,158,158]` ms (both medians 158 ms). All eight original/recovered 6,058-vector readbacks passed. First-update journal bytes were 340,464 each; whole-test allocation profiles including setup fell 2,866.47 to 2,698.55 MB (5.9%). The earlier digest-only trial's 25 ms commit regression was corrected before this measurement.

Matched c5/d321 guarded 1/32-scale four-client runs verified all 65 updated sources and 26,140 vectors. Peak process-tree RSS fell 3,794.1 to 3,743.1 MiB, peak live Go heap 1,666 to 1,565 MiB; both workload windows took 32.0 s. An earlier profiled pair's cumulative allocation fell 5,374 to 2,817 MiB (47.6%). The small no-vector control remained at 216 allocations/op and about 15,668 B/op; median time moved 54,072 to 51,085 ns/op across five samples.

The final d321 full-size Linux arm64 run used a real 17,179,869,184-byte cgroup limit without swap. It loaded 2,063 sources, 179,071 chunk vectors and 460,000 background nodes; all four commits and all 2,063 source readbacks passed, zero errors. Workload phase took 211.8 s in a virtualized environment. Peak cgroup charge was 16,954,195,968 bytes, leaving 225,673,216 bytes (about 215 MiB) below the limit. Deltas for `memory.events max`, `oom`, `oom_kill`, `pgscan`, `pgsteal` and file refaults were zero. The narrow margin and differing cache histories prevent a universal 16 GiB safety claim. Earlier incomplete guard stops and prior-source Linux results remain separate evidence.

Full storage passed in 795.314 s; config/CLI passed in 0.684/548.915 s. Bounded fresh-process Cypher inventory covered 7,266 top-level entries (7,222 passed, 44 test-declared skips, zero missing/failures, all 12 NOR79 cells). Server inventory covered 977 entries (969 passed, eight declared skips). Focused race, recovery, CDC, public vector-image and platform compilation checks passed. Combined release verification remains pending until merge.
