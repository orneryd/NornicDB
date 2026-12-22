# N152-200 / N152-597 — Bound open vector update retention

- [x] Build and run an addendum-derived 258-node, four-statement update against the v1.5.6 release head (the reporter's original file was unavailable).
- [x] Profile retained live bytes while the transaction is open.
- [x] Reuse the write target's private first decode and retain a digest instead of encoded chunk bytes.
- [x] Keep count-only captures private and preserve detached public and full-observer images.
- [x] Compare serial release-head and changed-head workloads on this machine.
- [x] Complete focused ownership and race checks.
- [x] Compare four-client 1/32-scale release-head and candidate workloads.
- [x] Compare the small no-vector transaction path on the same release base and candidate, including allocation and CPU profiles.
- [x] Remove the measured S28 SHA-256 commit regression with exact bounded Badger item key and commit-version identity. Staged, zero-version and oversized-key values retain digest verification; four matched S28 pairs returned to baseline median latency.
- [x] Compare the full-size four-client workload against the release head with an RSS guard, including retained-vector ownership and every counter/vector readback.
- [ ] Complete the full-size workload under a 16 GiB, no-swap Linux cgroup on the final source with exact readbacks. The prior source passed all four commits and 2,063 source readbacks, but cgroup charge reached its hard limit and caused cache reclaim without OOM. The exact-item-version correction requires a second controlled run; latency is not compared across the Linux VM and native macOS.
- [x] Verify that metadata-row reads after a pending scalar write do not copy resident vectors while direct storage and full-image query consumers preserve their vectors. Exact c5-based focused Cypher/storage and race checks passed; full Cypher package remains pending.
- [x] Verify that four successive metadata-only writes retain one private vector backing and explicit vector properties survive a later scalar SET. Exact c5-based focused storage/Cypher and race checks passed.
- [ ] Validate 60% physical-host and finite-cgroup automatic Go sizing, explicit setting precedence, startup warnings, fail-closed cgroup detection, and macOS/Linux/Windows builds. Exact c5-based focused config/CLI and race checks plus full config/CLI packages passed; cross-platform compilation remains pending. A live 16 GiB cgroup preflight selected the expected 60% Go soft target.
- [ ] Complete recovery and package checks. Exact c5-based full `pkg/storage`, `pkg/config`, and `cmd/nornicdb` packages passed; focused WAL recovery/CDC and race controls also passed. Full Cypher/server inventories remain pending.
- [ ] Review the CI duplicate result and report release verification separately.

The exact-commit full Cypher inventory found a stale pending metadata-row
expectation in `TestVectorSearchNodeIdentityAcrossReadImages`. The release
baseline retained one vector in that row. The candidate omits the pending
metadata copy by design; the same public test still requires the full-image
and stored-node paths to return the exact vector. The corrected focused test
passed with both parsers. The failed group and original output are retained;
the full inventory must be rerun on the corrected test commit.

## Duplicate review

The pending-vector metadata read reuses the existing `readTransactionEntity`
owner and `copyNodeForStrippedRead` clone. `GetNodeProjected` is unsuitable
for the unprojected row contract: a nil property selection hydrates a full
committed node, while an empty selection drops user properties needed by SET.
Direct `BadgerTransaction.GetQueryNode` deliberately returns independently
mutable resident vectors to storage callers, so its current contract stays
separate from the transaction wrapper's metadata-only query rows. The
wrapper selects the new policy only after the statement image contract admits
metadata reads. CI duplicate-checker findings still require review.

## Measured result

On Mac14,6 with 32 GiB RAM and Go 1.27.4, a 258-node, four-statement control
derived from the addendum's shape carried 6,058 unchanged 2,048-dimensional
vectors (47.3 MiB raw). It is not the reporter's original test file. Both
serial runs used a fresh server and the same default WAL, search services,
property shape and readback assertions, with no other benchmark active.

| Measure | Release head 47918666689c | Candidate be6fba44 plus metadata-row correction |
| --- | ---: | ---: |
| Raw vectors carried | 47.3 MiB | 47.3 MiB |
| Open transaction heap retained | 169.7 MiB | 59.5 MiB |
| Retained per vector | 28.7 KiB | 10.1 KiB |
| Completion / readback | 0.76 s / pass | 0.70 s / pass |

The candidate is 12.2 MiB above one raw vector copy in this derived control.
A permanent bounded ownership test checks that four writes retain one private
vector backing and public reads remain detached. The earlier, differently
configured serial pair measured 225–226 to 115–116 MiB retained, while its
commit allocation stayed near 194–196 MiB and its old two-times-raw-vector
commit budget failed on both heads. Those older commit numbers are not a
measurement of the current release head. Retained-vector reduction does not
claim to eliminate unrelated WAL framing or property serialization costs.

A commit-only CPU profile of the 258-node default-WAL path found the initial
digest-only memo added about 30 ms of SHA-256 work in
`embeddingChunkDecodes.decodeValue`, matching a four-pair median commit
regression of about 159 → 184 ms. The corrected memo identifies an immutable
Badger item by its full bounded key and nonzero commit version, retaining the
SHA-256 value proof for staged records, zero versions and long keys. Four new
matched c5-based S28 pairs had base commit times `[163,158,154,158]` ms and
candidate `[158,162,158,158]` ms (both medians 158 ms). Every run journaled
340,464 bytes for the first edit and passed original and recovered readback of
all 6,058 vectors. A whole-test allocation profile (including setup) moved
2,866.47 → 2,698.55 MB (−5.9%); it is not a commit-only allocation measure.
Focused item-version, staged-value, zero-version, long-key, hash-collision,
rollback, recovery and CDC tests passed. The corrected-source full storage
package passed in 795.314 seconds with no skips requested.

The four-client 1/32-scale workload used 65 sources, 26,140 vectors, four
concurrent streams, 14,375 background nodes, the default WAL, and an 8 GiB
Go soft limit. Four serial runs (base, candidate, candidate, base) all passed
their counter and vector readbacks. Peak live heap fell from 1,565–1,622 MiB
on the release head to 1,335–1,442 MiB on the candidate. Cumulative
allocation fell from 5,622–5,692 MiB to 5,043–5,389 MiB. Sampled RSS growth
during the workload fell from about 810–1,035 MiB to 312–684 MiB. Absolute
process peak RSS varied with setup: base 3,595–3,675 MiB and candidate
3,129–3,817 MiB, so the candidate is not proven to lower every process peak.
On the newer c5a835ed6 release base, an identical test-only opt-in fixture
(SHA-256 `8b9b128765e90131efad4769899163668b02c70a51ff8c9f52889ed791ef4a5e`)
ran once per arm at 1/32 scale with an explicit 60%-of-16-GiB Go target and
`HS2_EMBED_INCLUDE=view_text,search_text`. Both arms verified every one of the
65 updated sources and all 26,140 vectors after four concurrent commits;
369 read calls completed and both reported zero errors. Peak live heap fell
1,496 → 1,322 MiB (−11.6%), peak heap objects fell 2,960 → 2,520 MiB
(−14.9%), and the four COMMIT durations summed to 3,447 → 3,121 ms (−9.5%).
The workload allocation profile total fell 5,374 → 2,817 MiB (−47.6%);
the base profile's largest flat owner was `copyChunkVectors` at 2,214 MiB.
Setup live heap was already 1,075 → 959 MiB, so the rise from each run's
setup to peak was 421 → 363 MiB (−58 MiB), rather than the entire 174 MiB
peak gap being attributable to the concurrent writes.
Both completed their workload in 31.9 seconds. The fixture's macOS RSS field
prints zero, so this pair does not establish an RSS difference. Logs are
`/private/tmp/n152200-heapspike-c5-{base,candidate}.log`. The permanent
`TestHeapSpikePulses` fixture now has an opt-in exact-vector readback for
every updated source; its ordinary package invocation remains skipped.
For a separate no-vector Badger transaction control on the same c5 base,
`BenchmarkTransactionNodeUpdateWithoutVectors` ran 100 operations × 5 with
CPU profiles. Median time moved 54,072 → 51,085 ns/op (−5.5%); both used
216 allocations/op and 15,668–15,669 bytes/op. This small update shows no
allocation regression, while five short runs cannot establish a universal
latency improvement. Logs and profiles share the
`/private/tmp/n152200-small-no-vector-{base,candidate}-c5` prefix.
The exact-inclusion four-client full-size workload on release head 47918666689c
completed in 2,817 seconds with all four readbacks and no errors. Peak
process-tree RSS was 17,941.5 MiB and peak live Go heap was 8,898 MiB. The
candidate completed in 2,813 seconds with the same readbacks and no errors;
peak RSS was 17,885.0 MiB, only 56.5 MiB lower, while peak live heap fell to
7,608 MiB. That profile identified roughly 388 MiB of pending-vector
query-row copies and 316 MiB of copies during following scalar updates.
The metadata-row correction now omits those pending vectors without removing
explicit vector properties or the full-image storage contract; the public
Cypher regression failed before the correction and passed afterward. The
source worktree and guard logs record the exact pair.

A separate full-size candidate run with a 13.6 GiB Go soft target and a
15 GiB process-tree RSS guard reached the corpus and baseline readback, then
the guard stopped it during phase B at 15,375.5 MiB RSS. The first collection's
286-source committed readback passed; the other three collections and final
heap summary did not run. This **fails** the 16 GiB-host safety gate and is
not complete workload acceptance evidence. The guard summary and process log
are under `/private/tmp/n152200-fullsize-candidate-479186666-13gib/`.
Baseline live heap was 5,036 MiB after index build; phase B rose to 7,008 MiB
live and 12,596 MiB heap objects. The raw plus normalized in-memory vector
index accounted for roughly 2.8 GiB of the prior complete run's live profile.
The 70% Go soft-target arm also exceeded the same guard at 15,413.6 MiB
after all four committed readbacks but before `WORKLOAD_DONE`; it is incomplete.
The unchanged candidate completed with a 60% target in 2,760.4 seconds,
all four committed readbacks, `WORKLOAD_DONE`, and zero errors. Peak tree RSS
was 14,230.8 MiB, peak live Go heap 6,952 MiB, and the four commit calls
totaled 30,278 ms versus 32,130 ms on the 20 GiB release-head baseline.
At 55%, the same source and fixture also completed all readbacks with zero
errors, but peak tree RSS rose to 14,299.8 MiB, peak live Go heap fell to
6,649 MiB, `WORKLOAD_DONE` took 178.0 versus 163.8 seconds at 60%, and the
four commits totaled 34,638 ms. The lower Go target did not improve the
process peak in this matched pair. Both runs were on macOS; neither proves
the 16 GiB Linux cgroup outcome because Linux also charges file cache.
An exact-c5 candidate full-size run in a Linux arm64 Colima VM with a real
16 GiB/no-swap cgroup completed in 3,810.46 seconds. It loaded 2,063 sources,
179,071 chunk vectors, and 460,000 background nodes, then committed all four
collections and verified all 2,063 updated sources with zero errors. The
60%-of-cgroup Go soft target was 10,307,921,460 bytes in the live checked
preflight. The test fixture explicitly set `CV_MEMLIMIT=10307921510`, 50 bytes
above that target, so the preflight and fixture are separate checks. The four
commit calls were 12,230, 23,213, 5,943, and 928 ms;
workload phase elapsed time was 219.3 seconds. The fixture's Linux process RSS
peak was 11,889 MiB, but cgroup charge peaked at the full 16 GiB limit because
file cache is included. A peak sample held 10.29 GB anonymous memory and 6.66
GB file cache. The kernel reported over a thousand `memory.events max` events
and no `oom` or `oom_kill` event; this was a pressured completion, not a proof
of spare cgroup capacity for every production workload. The first controlled
Linux attempt stopped at a conservative 15 GiB early guard during setup and
is incomplete, with zero OOM events. Logs and guard summaries are under
`/private/tmp/n152200-linux16-natural/` and `/private/tmp/n152200-linux16/`.
The VM's elapsed time is not comparable to native macOS timing.
The CLI now has a checked cgroup detection path so an unreadable or malformed
active limit cannot silently use host RAM. Its v1/v2 and CLI startup focused
checks passed on the c5-based branch, including race checks; cross-platform
compilation and full Cypher/server packages remain pending. Full config and
CLI packages passed on the exact c5-based source. The existing embedded
resolution method remains source compatible, with a new checked method for
fail-closed callers.

The lab harness printed zero for macOS RSS, so a separate 100 ms process
sampler measured the 258-node run. On two smaller serial controls the sampled
peak was 825 versus 822 MiB at 86 nodes and 1,387 versus 1,323 MiB at 172
nodes. The 172-node run included variable background compaction allocation;
these process peaks establish only this matched single-client fixture. Both
the release and changed heads still fail the harness's old commit-allocation
assertion. The separate concurrent full-size results above measure a different
contract: retained memory and complete readback under four clients.
