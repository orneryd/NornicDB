# Vector-bearing commit memory qualification

## Result on the merged change

[PR #2102](https://github.com/orneryd/NornicDB/pull/2102) merged into `release/v1.5.5` as `b3eb79463`. Its final head, `41db77589`, has the same source tree. The cold S28 transaction updated 258 nodes with the default WAL and verified all 6,058 vectors in each layout.

| Layout | Cumulative allocation during commit | Original target | Live heap after collection |
| --- | ---: | ---: | --- |
| Inline | 194 MiB | 94.66 MiB | Below the pre-commit level |
| Worker sidecar | 194 MiB | 94.66 MiB | Below the pre-commit level |

The maintainer accepted this result for v1.5.5. Both runs exceeded the original target by 99.34 MiB and the assertion remains unchanged. The transaction buffer accounted for 59 MiB and WAL recovery encoding accounted for 54 MiB. Cumulative allocation counts bytes allocated over time. It cannot predict peak RSS or establish that concurrent writes fit a particular container. Production-scale S63 qualification remains open.

The merged build pins `orneryd/nornic-badger` at `9c51455386bb`, the source reviewed in [Badger #11](https://github.com/orneryd/nornic-badger/pull/11). That change preserves input tables when a compaction output write fails. See [read cache budgets](../../operations/memory-management.md#badger-read-cache-budgets) for separate per-engine memory limits.

## Earlier comparison at `ef28f24a6`

The initial 36-case comparison used baseline `5707d7aa06291514f5fdb720c81368d738179062` and candidate `ef28f24a654f167154e4661d4203c0a602a919fe`. Later experiments below use their own baselines.

## Causal corrections

- Chunk vectors use five MessagePack bytes per float32 in the stored codec. Comparing their element count with a byte budget missed the production 22 x 2048 shape. One shared predicate now proves when the vectors cannot fit inline; property-only updates preserve existing separate chunk keys.
- The encrypted frame owner assembles a segmented WAL payload inside private ciphertext storage and seals in place. Already contiguous input is sealed directly. Caller input, random nonces, authenticated headers, frame versions, CRC and atomic output are preserved.
- Full-text removal sizes its temporary deduplication map from the largest field vocabulary, a lower bound on the document union. It retains no new persistent scratch and avoids a sum that overallocates when fields overlap.

An attempted sharing of pinned predecessor images was rejected by an existing ownership test and reverted. Notifications continue to receive detached values.

## Initial S28 comparison

Three repetitions per cell, alternating arm order, inline/worker-sidecar creation, 86/172/258 updated sources. All 36 bitwise vector-value/chunk-boundary readback checks passed. Every 258-source case in both arms still fails the original 2x whole-commit allocation assertion; those twelve test failures are retained. Smaller cases do not apply that assertion.

Medians in MiB and milliseconds:

| Creation layout | Sources | Commit allocation baseline → current | Commit ms baseline → current | Sampled commit live-at-last-GC baseline → current | Whole-case RSS baseline → current |
| --- | ---: | ---: | ---: | ---: | ---: |
| inline | 86 | 1672 → 885 | 936 → 742 | 968 → 870 | 1793.97 → 1449.45 |
| inline | 172 | 2989 → 2500 | 1723 → 1371 | 1381 → 1235 | 2958.28 → 2541.95 |
| inline | 258 | 4259 → 2216 | 2452 → 1885 | 1560 → 1458 | 3861.66 → 3146.25 |
| sidecar | 86 | 989 → 891 | 884 → 747 | 575 → 705 | 1379.8 → 1448.98 |
| sidecar | 172 | 2791 → 2524 | 1649 → 1362 | 1052 → 1491 | 2585.09 → 2661.84 |
| sidecar | 258 | 2547 → 2295 | 2336 → 1914 | 1569 → 1377 | 3389.53 → 3085.98 |

These are not uniformly lower memory peaks. The sidecar 172-source case has higher sampled live heap (1052 → 1491 MiB median), higher heap-object peak (1999 → 2185 MiB), and higher whole-case RSS (2585.09 → 2661.84 MiB). RSS ranges overlap (2502.86–2648.75 versus 2346.34–2856.38 MiB), but that alone does not clear the live-heap concern. Its starting forced-GC heap also differs: baseline 606/845/618 MiB versus current 846/852/847 MiB. A separate settled-fixture control is recorded below; it does not replace this original-workload result. No blanket peak-memory improvement is claimed.

At 258 inline sources, allocation is 4259 → 2216 MiB (-48.0%), latency 2452 → 1885 ms (-23.1%), and whole-case RSS 3861.66 → 3146.25 MiB (-18.5%). At 258 sidecar sources, allocation is 2547 → 2295 MiB (-9.9%) and latency 2336 → 1914 ms (-18.1%). Allocation is cumulative process TotalAlloc during commit, including contemporaneous background work. Whole-case RSS includes setup, profiling and later readback; it is not a commit-only RSS figure. Live-at-last-GC is sampled Go GC data, not continuous exact liveness.

The retained 258-source cap is about 94.7 MiB, whereas this fixture changes large property arrays in addition to carrying unchanged vectors. A one-dimension diagnostic of the same property workload still allocated 1909 MiB before tuning. The operator-owned acceptance budget remains unresolved; no assertion has been weakened and no GC/memory configuration was tuned to force acceptance.

### Sidecar 172-source diagnostic

To investigate the higher original median, six additional serial runs used the same arms and data, adding embedding-queue drain and two GC cycles before the original starting-GC measurement. No production code or memory/GC setting changed. Three repetitions per arm, alternating order; all six exact vector readbacks pass. This is an instrumented diagnostic, not a substitute for the original workload.

| Median | Baseline | Current |
| --- | ---: | ---: |
| Starting live heap, MiB | 848 | 877 |
| Commit allocation, MiB | 2704 | 2450 |
| Commit latency, ms | 1660 | 1357 |
| Commit live-at-last-GC, MiB | 1346 | 1234 |
| Commit heap objects, MiB | 2322 | 2309 |
| After-commit forced-GC heap, MiB | 1151 | 891 |
| Whole-case RSS, MiB | 2648.97 | 2648.48 |

The higher live-heap median did not recur in this control. Starting heaps still vary substantially (baseline 842–1071 MiB, current 850–1062 MiB), so the evidence supports sensitivity to fixture/background/GC timing, not a proven retained-memory regression or a universal peak-memory guarantee. Original higher cells remain visible above. Production-scale memory qualification is still required.

## Original S63 concurrent workload

Original recovered CV fixture, inline creation, 1/32 scale: 65 sources, 26140 chunks and 14375 background nodes. One baseline/current pair; exploratory evidence, not a statistically qualified throughput gain.

| Measurement | Baseline | Current |
| --- | ---: | ---: |
| Initial live heap, MiB | 1150 | 1041 |
| Peak sampled live-at-last-GC, MiB | 1980 | 1808 |
| Peak heap objects, MiB | 3594 | 3533 |
| Whole-case external RSS, MiB | 4476.06 | 4497.17 |
| Test runtime, seconds | 151.34 | 153.51 |
| Workload errors | 0 | 0 |

Neither arm reproduced the historical OOM or proves sustained-growth resolution at full production scale. Both used an 18 GiB Go soft limit on this 32 GiB Mac, not a Linux hard container cap. A separate per-metadata-commit bitwise readback check passed for all 65 sources across four collection commits, before the later intentional text changes. Its extra readback allocations are excluded from this original-workload comparison.

## Encrypted frame measurements

Apple M2 Max, 32 GiB physical RAM, GOMAXPROCS=4, serial runs, CPU profiles collected during benchmarks. Five samples per cell; median ns/op and B/op. The contiguous 2 MiB cell also has eight counterbalanced 500 ms baseline/current pairs because its initial independent samples suggested a regression.

| Input | Payload | Baseline ns/op | Current ns/op | Baseline B/op | Current B/op |
| --- | ---: | ---: | ---: | ---: | ---: |
| Segmented | 256 B | 1083 | 1022 | 1288 | 880 |
| Segmented | 2 MiB | 2530348 | 2388258 | 6316072 | 4210704 |
| Segmented | near 16 MiB | 19520809 | 19198812 | 50331697 | 33554448 |
| Contiguous | 256 B | 1030 | 1026 | 904 | 880 |
| Contiguous | 2 MiB, paired follow-up | 2430524 | 2442042 | 4210728 | 4210704 |
| Contiguous | near 16 MiB | 18870094 | 18790320 | 33554481 | 33554448 |

The paired contiguous 2 MiB medians differ by +0.47%, with overlapping ranges (baseline 2425257–2440307 ns/op; current 2400185–2452175 ns/op). No payload copy was added to the contiguous path. Segmented large-frame allocations fall about one third; these are frame-writer measurements, not total transaction memory.

## Full-text removal measurements

Five samples, ten timed removals per sample. Fixture indexing is outside the timer; Go StartTimer/StopTimer also exclude its allocations. Physical document slots grow across iterations, identically in both arms. These results qualify a fixed ten-iteration workload, not an indefinite steady-state churn claim.

| Terms per field | Field overlap | Time change | Allocated-byte change |
| ---: | --- | ---: | ---: |
| 64 | none | -38.47% | -23.85% |
| 64 | full | -45.21% | -46.67% |
| 4096 | none | -22.44% | -24.96% |
| 4096 | full | -39.24% | -49.93% |
| 32768 | none | -20.46% | -24.99% |
| 32768 | full | -32.82% | -49.99% |

## Verification

Complete affected-package checks passed on runtime candidate ef28f24:

```sh
GOMAXPROCS=4 go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/storage ./pkg/search ./pkg/server -count=1 -timeout=45m
```

Storage: 773.780 seconds; search: 269.007 seconds; server: 1139.460 seconds. There were 11, 11 and 10 skip events respectively. Skips include opt-in memory/profile/large-GPU workloads, unavailable reference Neo4j and installed-store/cross-version fixtures, CUDA/Vulkan, Linux-only loader coverage, legacy removed loaders, and child tests invoked through their parent. The explicit S28/S63 workload runs are recorded separately; a package pass does not mean their opt-in memory assertions passed.

Expanded chunk regressions cover three vector shapes, four experimental/projected combinations, and plaintext/AES/XChaCha stores, with staged-key inspection and readback after reopen. Existing commit/rollback, encrypted recovery, snapshot, CDC and mutable-image tests remain in the affected package runs. WAL tests verify caller preservation, authenticated tamper refusal, bounds and both supported encrypted frame versions.

Focused race checks passed for encrypted WAL bounds/authentication/recovery, carried-chunk commit/reopen/concurrent updates and full-text field provenance/removal. The allocation probe also requires a child completion marker, preventing a renamed or unmatched test from passing without measuring. The final-runtime S28 matrix completed; the separate S63 vector readback check passed, and the separate sidecar memory control completed. Full release verification and full production-scale S63 qualification have not run for this change. CI duplicate advisory completed successfully with two reuse candidates. Both were dispositioned against actual source in PR #2102: writeWALFrame already forwards to the shared writeWALFrameData owner; removal already calls the sole provenance writer and additionally owns postings/count retirement. No second implementation was added. Local graph tooling was unavailable; no clean local checker result is claimed.

## Reproduction commands

Run under the mesh host slot, with no concurrent compile/test/benchmark process. For the committed S28 fixture, run each size and layout in a fresh test process, three repetitions per arm, alternating baseline/current order. Both arms use the same fixture and the release baseline runtime files are overlaid for the baseline; a historical test binary with a different fixture is not an equivalent comparison.

```sh
GOMAXPROCS=4 CS_RUN=1 CS_SIZES=258 HS_MEMLIMIT=19327352832 CS_PROFILE=1 NORNICDB_EMBEDDING_PROPERTIES_INCLUDE=view_text,search_text go test -tags noui,nolocalllm ./pkg/server -run '^TestCommitSpike$' -count=1 -timeout=30m -v
```

Repeat with CS_SIZES=86 and 172, and VECTOR_LAYOUT=sidecar for worker sidecar loading. CS_PROFILE_DIR selects the temporary profile destination. The 258-source command retains the original failing whole-commit assertion.

Leaf benchmark selectors are BenchmarkEncryptedWALLayoutWrite, BenchmarkEncryptedWALContiguousWrite and BenchmarkFulltextFieldRemoval. Collect CPU profiles during benchmark runs; use the same iteration count and fixture in both arms. The S63 source was recovered from Plane N152-597 comment 2dd8bc8f-ec24-49e0-8444-3481519bf6b9. It is the original TestCarriedVectorWorkload with CV_RUN=1, CV_SCALES=0.03125 and CV_MEMLIMIT=19327352832, not the older repository HS2 fixture. Source and overlay hashes are recorded with the measurements.

## Source provenance

Common committed S28 fixture SHA-256: `c221c039f27c965e0d75c6de5fde5599d775e0c5f65c96837fe5dfa6d3760ebc`. Original recovered S63 source SHA-256: `49d42cf8626c51ba16c63271e82c4e65a8904a745519b10a09041cdb9a45544b`. The baseline runtime overlay replaces the six changed production Go files, including the moved transaction chunk helper module, while leaving the common fixture identical in both arms. Test-only allocation-probe changes do not alter the measured runtime.

Documentation verification uses the actual PR routing metadata with the immutable comparison SHA: `GITHUB_BASE_REF=release/v1.5.5 GITHUB_HEAD_REF=perf/v155-commit-memory make verify ONLY=docs FETCH=0 BASE=5707d7aa06291514f5fdb720c81368d738179062`. An initial invocation without that metadata failed the maintenance-only scope assertion (39/40 docs tests passed); an immutable SHA alone cannot identify a release branch to that policy. The publication PR verification comment records the corrected run result. Only the docs step is selected; no full release-verifier pass is implied.

## Spanned WAL writes and BM25 document removal

The comparison uses `42e166536` as the control and `6c20b6c9f` as the candidate. Both checkouts contain the same S28 fixture (SHA-256 `f74ee17ab2a2b42ef62ca63768ab82aac718c772eb840c5a0e23c93b60d6e718`). Each run uses a fresh process on the M2 Max with four Go workers. The workload updates 258 sources carrying 6,058 unchanged 2,048-dimensional vectors. The control was built in its own detached checkout. The first comparison using a local path overlay was discarded because the Go checkout path resolved differently.

A spanned WAL record used to allocate its part data, join it with its header in another owned buffer, and copy that into the final atomic frame. All parts still pass admission before writing starts. Each part now retains its own metadata and data through the same plaintext or authenticated frame writer used for ordinary appends. The isolated 18 MiB preparation case allocated 37,793,736 B against a 19,136,512 B limit before the fix. The corrected path passed the same bound five times.

BM25 used a temporary map of terms to avoid retiring a document's postings twice when words repeated or fields overlapped. The index now records the last retired document slot on the term under its existing write lock. Slots increase monotonically for the life of an index generation. A replacement receives a new slot. The checkpoint loader rebuilds live state from postings for both save modes. The added 8-byte field takes the term state from 40 to 48 bytes on this 64-bit target, within the same 48-byte Go allocation size class.

| Serial benchmark | Median allocation before → after | Median time before → after |
| --- | ---: | ---: |
| WAL append, 16 MiB | 52.06 → 36.04 MiB | 11.24 → 9.97 ms |
| Remove two disjoint 4,096-term fields | 655,456 → 160 B | 475 → 144 µs |
| Remove two overlapping 4,096-term fields | 218,592 → 160 B | 225 → 117 µs |
| Remove two disjoint 32,768-term fields | 5,242,656 → 160 B | 3.73 → 1.26 ms |
| Remove two overlapping 32,768-term fields | 1,747,616 → 160 B | 1.49 → 0.92 ms |

WAL medians use five samples. BM25 medians use three samples per field size and overlap condition. Each sample ran four iterations. Both 64-term fixtures also allocated 160 B per removal, down from 10,216 B disjoint and 3,656 B overlapping. Benchmarks captured CPU profiles. Background macOS media analysis was active during part of verification, so the timing estimates are machine-specific.

| Encrypted S28 layout, two runs per arm | Commit allocation, MiB | Commit time, ms | Peak process RSS, MiB | Sampled commit heap rise, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 1,587 → 1,526 | 1,838 → 1,753.5 | 3,317 → 3,225 | 327.5 → 156 |
| Worker sidecar | 1,645.5 → 1,585.5 | 1,844 → 1,788 | 3,199 → 2,886 | 249 → 234 |

All eight runs verified exact vectors and chunk boundaries for all 258 updated sources. All eight exceeded the original 94.7 MiB allocation cap. The second sidecar pair allocated 1,584 → 1,590 MiB, showing the variability behind the reduction in medians. RSS covers the entire process including setup. Heap rise is sampled during commit and varies with GC.

Historical readers still need their pinned versions. Full-image callbacks still receive detached mutable data, and the journal still authenticates frames and retains the records needed for recovery. The removed buffers served neither version visibility nor conflict detection. In the first candidate inline run, allocation profiles attributed 142 MiB to full-text analysis, 130 MiB to reading embedding records during change capture, and 128 MiB to property serialization on the commit path. Tokenization and encoder growth are separate from snapshot isolation. A capture optimization must establish the consumer's projection and the exact before/after versions before it can omit a read or share backing memory.

Fresh checks passed for the full storage and search packages with `-tags noui,nolocalllm -count=1` (762.689 s and 277.233 s). Focused race runs passed in storage (301.612 s) and search (8.002 s), including torn and encrypted WAL recovery, snapshot truncation, conflicting writes, delayed delivery, BM25 removal/replacement and snapshot behavior. The normal server entry point was exercised by the encrypted workload. The full server package and full release verifier were not rerun in this round.

## BM25 tokenization on encrypted commits

The prior head `28a140472` and candidate `d956d53e5` ran in separate builds with the same 258-source, 6,058-vector encrypted S28 fixture. Runs were serial, used four Go workers, and alternated build order. Two additional sidecar pairs followed because both initial pairs had higher whole-process peak RSS on the candidate.

| Layout | Pairs | Median commit allocation, MiB | Median commit latency, ms | Median whole-process peak RSS, MiB | Median post-GC live heap, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| inline | 2 | 1,593 → 1,308.5 | 1,780.5 → 1,601 | 3,024.7 → 2,948.1 | 905 → 913.5 |
| sidecar | 4 | 1,504.5 → 1,415.5 | 1,764 → 1,618.5 | 3,041 → 3,054.6 | 925 → 812.5 |

All 12 runs returned the exact vector contents and boundaries and exceeded the original 94.7 MiB allocation cap. RSS spans setup, indexing, and the commit. Post-GC heap is the fixture's live heap measurement after the transaction. The small sample and background macOS media analysis limit timing and peak-memory comparisons.

The previous tokenizer applied Unicode normalization and accumulated temporary word spans for ASCII input. The candidate counts word starts, allocates the token slice once and uses the existing word-boundary predicate to fill it. Non-ASCII input continues through Unicode NFKC and case folding before splitting. The locator shares the ASCII word classification. Persisted tokenizer version and stemming contracts are unchanged.

| Tokenizer input | Median B/op before → after | Median time before → after |
| --- | ---: | ---: |
| Short query | 304 → 48 | 230 → 95 ns |
| Mixed-case ASCII property text | 462,848 → 110,592 | 329 → 153 µs |
| Lowercase ASCII property text | 225,792 → 49,152 | 214 → 84 µs |
| Unicode property text | 537,153 → 537,153 | 560 → 542 µs |

CPU-profiled tokenizer medians use five 150 ms samples per input. The 3,072-token allocation regression failed with 11 allocations on the prior head and passed with one on the candidate. Focused race checks and the full search package passed with `-tags noui,nolocalllm -count=1`. Token equality covers the entire ASCII byte range, mixed Unicode, normalization expansion, malformed UTF-8 and empty input. Existing tests cover stemming, field provenance and result locations.

In the first candidate inline profile, 132 MiB was attributed to reading chunk records for snapshot-bound change capture and 127 MiB to property encoding. The semantic payload stays live through asynchronous application. Immediate buffer reuse would violate its ownership contract. This round changes search tokenization only. Full release verification remains pending.

## Semantic transaction buffer sizing experiment

A sampled allocation stack attributed 117 MiB to semantic property encoding during the first baseline inline commit. The experiment reserved buffer space from the lengths of top-level string and byte properties, capped at 16 MiB. Each build used the same property encoder, MessagePack format, and asynchronous payload ownership.

On an M2 Max with four Go workers, five CPU-profiled 200 ms samples gave the following medians. The cold document case writes 128 node images containing 32 KiB of string data each. Northwind uses the existing 2,000-relationship encoder benchmark.

| Workload | Baseline | Reserve on undersized encoders | Reserve on cold encoders only |
| --- | ---: | ---: | ---: |
| Cold documents, allocated bytes/op | 10,475,804 | 4,749,369 | 4,749,369 |
| Cold documents, µs/op | 791 | 375 | 385 |
| Northwind relationships, µs/op | 1,164 | 1,244 | 1,173 |

Each encrypted layout ran two serial, order-reversed pairs against draft head `7d3b3b052` for each candidate. Values below are medians for baseline → candidate. Process RSS includes setup and background indexing. All 16 runs verified the 258 vector images and 6,058 chunk updates and exceeded the original 94.7 MiB commit allocation limit.

| Reservation | Layout | Commit allocations, MiB | Commit latency, ms | Process peak RSS, MiB |
| --- | --- | ---: | ---: | ---: |
| All undersized encoders | inline | 1,307 → 1,356 | 1,588.5 → 1,620.5 | 2,918.2 → 3,200.5 |
| All undersized encoders | sidecar | 1,363 → 1,353 | 1,583.5 → 1,625.5 | 2,760.5 → 3,150.2 |
| Cold encoders only | inline | 1,356.5 → 1,289 | 1,606 → 1,603.5 | 2,969.4 → 3,155.3 |
| Cold encoders only | sidecar | 1,434 → 1,301.5 | 1,606 → 1,623.5 | 3,072.8 → 3,156.1 |

A separate instrumented run per layout recorded the actual buffer capacity and reservation decision. The 1,691-operation commit already held 8,224,768 bytes inline and 6,389,760 bytes on sidecar. Both skipped the cold-only reservation. One single-operation inline encode qualified for a 1,695,081-byte hint. Both trace runs verified the vector contents. The paired allocation differences therefore do not establish a direct cold-reservation saving on the target commit. The broad reservation was discarded. The cold-only reservation was retained for large document batches.

Snapshot capture also needs the exact transaction read boundary. An explicitly locked node can be read at its last committed version while the transaction still has an older pinned snapshot. Anchor eligibility alone cannot authorize reusing the observed vector image. This experiment preserves the existing capture and ownership rules.


The retained cold-only implementation was remeasured with four parallel encoders on the M2 Max. Each operation encodes a 4 MiB document batch with a fresh encoder. Northwind runs separately with the same build, profiling settings, and Go worker limit. Medians are from five 250 ms CPU-profiled samples.

| Workload | Baseline µs/op | Candidate µs/op | Baseline B/op | Candidate B/op |
| --- | ---: | ---: | ---: | ---: |
| Concurrent cold document encoding | 469 | 224 | 10,475,999 | 4,749,462 |
| Northwind relationship encoding | 1,157 | 1,173 | 958,449 | 958,639 |

This measures encoding throughput and cumulative heap allocation per batch. The S28 commits used warm encoders in the trace above, and the S28 allocation cap remains open.

## Encrypted WAL batch frame scratch experiment

This prototype reused up to 1 MiB of temporary frame storage across entries in a single encrypted WAL batch. The shared frame writer still generated a fresh nonce for every entry and authenticated the existing header. Small frames used the writer's buffer. Frames above the scratch limit continued through the existing contiguous write path.

With 32 encrypted 256 KiB frames per batch, five CPU-profiled samples gave a median of 8,650,779 → 270,360 B/op and 9.33 → 8.92 ms/op. The 256-byte and 2 MiB controls had identical allocation counts and less than 1% median time differences. A batch with mixed frame sizes reopened through the authenticated frame reader and returned the original node IDs, property bytes and sequence order.

The table compares two serial, order-reversed pairs per layout at 258 sources against `3c7c1d565`. Process RSS includes setup and indexing.

| Layout | Median commit allocations, MiB | Median commit latency, ms | Median process peak RSS, MiB |
| --- | ---: | ---: | ---: |
| Inline | 1,425 → 1,243 | 1,634 → 1,680.5 | 2,851.8 → 2,870.6 |
| Sidecar | 1,286 → 1,381 | 1,617.5 → 1,650 | 3,315.9 → 2,962.7 |

The sampled allocation stack for the batch frame writer fell from 69–76 MiB to 12–20 MiB across layouts. A separate 54 MiB spanned-record stack persisted. Whole-commit allocation moved in opposite directions across layouts. All eight runs verified the 258 vector images and 6,058 chunk updates and exceeded the original 94.7 MiB allocation limit. The initial trial kept this change in the lab for more measurements.

Two additional counterbalanced pairs per layout brought the scratch trial to four pairs each. Median whole-commit allocation was 1,411.5 → 1,238.5 MiB inline and 1,294 → 1,314 MiB sidecar. Median latency was 1,626.5 → 1,669 ms inline and 1,623.5 → 1,647 ms sidecar. Peak RSS moved from 2,959.8 to 3,018.4 MiB inline and from 3,106.6 to 2,963.9 MiB sidecar. All additional runs verified the vector contents. The inline allocation saving persisted across four pairs. The release decision retained scratch reuse alongside borrowed spanned appends.

## Borrowed payloads for spanned WAL appends

A separate prototype borrows slices of the original serialized record until the synchronous append finishes. It computes the part checksum over those slices and copies them directly into the final frame. Owned records used by maintenance still materialize their part data. The comparison uses the existing frame writer, encryption and recovery formats.

Five 250 ms CPU-profiled samples for a 54 MiB record gave the following preparation medians.

| Preparation | Bytes allocated per record | Median time, ms |
| --- | ---: | ---: |
| Owned parts | 56,659,576 | 8.94 |
| Borrowed parts | 2,432 | 6.16 |

Two serial, order-reversed pairs per layout compared the implementation with `cf0343bf7`. The table reports medians for the baseline and candidate. Whole-process RSS includes setup and indexing. The Mac was running background media analysis during the trials.

| Layout | Commit allocations, MiB | Commit latency, ms | Process peak RSS, MiB |
| --- | ---: | ---: | ---: |
| Inline | 1,363 → 1,232.5 | 1,637.5 → 1,632.5 | 3,331.9 → 3,178.5 |
| Sidecar | 1,433.5 → 1,237 | 1,670.5 → 1,650 | 3,101.5 → 2,826.6 |

The 54 MiB preparation stack appeared in every baseline profile and fell below the reported stacks in every candidate profile. The final-frame allocation remained visible. All eight runs verified the 258 vector images and 6,058 chunk updates and exceeded the original 94.7 MiB allocation limit. A focused test compared owned and borrowed frames byte for byte after overwriting the entry header scratch buffer. Existing tests exercised authenticated replay, torn parts, and snapshot rewriting.

## Integrated encrypted WAL measurements

The integrated candidate includes borrowed spanned appends and batch frame scratch with an explicit 1 MiB capacity cap. Counterbalanced serial runs compare with `cf0343bf7`. This adds two inline pairs to check peak RSS. The heap values come from the fixture, and RSS covers setup and the commit.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Process peak RSS, MiB | Starting live heap, MiB | Peak live heap during commit, MiB | Post-GC live heap, MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| inline | 4 | 1,304.5 → 1,189.5 | 1,653 → 1,630 | 2,889.1 → 3,293 | 918 → 1,106.5 | 1,349 → 1,326.5 | 840 → 1,042.5 |
| sidecar | 2 | 1,358.5 → 1,193.5 | 1,644 → 1,620 | 3,046.7 → 2,903.5 | 1,014.5 → 1,003.5 | 1,334.5 → 1,301 | 810 → 885.5 |

Every run verified the exact vectors and exceeded the original 94.7 MiB allocation limit. Focused storage race tests and the uncached storage package passed with the two changes integrated. This fixture does not establish an RSS bound for production.

## Inline RSS by workload phase

Three more serial, counterbalanced inline pairs compared `cf0343bf7` with `cde7d6a1c`. A macOS process sampler polled resident bytes every 50 ms and associated each sample with the harness's setup, statements, commit, after-commit, or vector verification phase. The reported values are the medians of each run's phase peaks.

| Build | Setup RSS, MiB | Statements RSS, MiB | Commit RSS, MiB | After-commit RSS, MiB | Readback RSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 3,194.0 | 3,109.7 | 3,234.4 | 3,234.5 | 3,249.1 |
| Integrated WAL | 2,699.8 | 2,580.3 | 2,804.1 | 2,804.2 | 2,820.3 |

Every sampled process peaked during readback. The 14% increase in the preceding whole-process comparisons did not reproduce in this set. Run-to-run variation also changed median commit allocations from 1,302 to 1,306 MiB despite removal of the sampled WAL allocation stacks. The phase evidence separates the sampled process peak from commit-local allocation. It does not establish the cause of the earlier RSS spread or a production memory bound. All six runs verified exact vectors and exceeded the original allocation cap.

## Reusable Badger point reader experiment

The local dependency prototype reuses a Badger item and its byte buffers across sequential embedding chunk reads for one node. Each lookup goes through the shared ordinary point-lookup implementation at the original transaction timestamp, including pending writes and conflict tracking. The application consumes the item before the next lookup. Stored-entity images retain their independent decoded vectors.

Two serial, order-reversed pairs per layout compare the local fork and its call site against `cde7d6a1c`.

| Layout | Commit allocations, MiB | Commit latency, ms | Commit peak RSS, MiB | Readback peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 1,250.5 → 1,127 | 1,624 → 1,601.5 | 2,932.3 → 2,787.9 | 2,976.6 → 2,804.3 |
| Sidecar | 1,252.5 → 1,134.5 | 1,605 → 1,626 | 3,116.0 → 3,054.6 | 3,143.3 → 3,067.3 |

The sampled lookup stack fell from 115–139 MiB to 62–73 MiB across the four pairs. A separate 62–65 MiB value-copy stack fell below the reported profile entries. All eight runs verified the exact vectors and exceeded the original S28 allocation cap. A focused fork race test exercised a pinned snapshot, a newer committed write, a pending write, a write conflict, and a discarded transaction. Focused NornicDB race tests exercised embedding decode ownership, equivalent commit images and stored-entity capture. The maintainer approved keeping the reader after package verification. Badger’s runtime suite and NornicDB’s uncached storage package passed. The fork’s protobuf regeneration check passed in the Git checkout with protoc 3.21.12 after the module-cache copy lost executable permissions and the installed protoc could not load its libraries. The dependency pin uses the verified reader from [Badger #5](https://github.com/orneryd/nornic-badger/pull/5).

## SST point-read scratch experiment

This follow-up reuses the buffer that copies a value out of a table iterator. Separate candidate and winner buffers preserve the best version while the lookup searches subsequent LSM levels. Each buffer belongs to one sequential point reader.

Two serial, order-reversed encrypted S28 pairs per layout compare this prototype with the retained reusable point reader.

| Layout | Commit allocations, MiB | Commit latency, ms | Sampled process peak RSS, MiB |
| --- | ---: | ---: | ---: |
| Inline | 1,135.5 → 1,068 | 1,591 → 1,600.5 | 2,887.9 → 2,903.9 |
| Sidecar | 1,183 → 1,015.5 | 1,623 → 1,565.5 | 2,734.4 → 2,678.3 |

The sampled chunk-record lookup stack fell from 66–75 MiB to 8–15 MiB. All eight runs verified 258 vector images and 6,058 chunks and still exceeded the 94.7 MiB allocation limit. A focused race test read from a reopened on-disk store, checked that the SST scratch was used, and compared the results with ordinary point reads at the same snapshot while a newer value was present.

The fork runtime packages and uncached NornicDB storage suite passed for this candidate. The fork's protobuf regeneration check had already passed against the same generated sources and was excluded from this runtime rerun. The maintainer accepted the inline tradeoff. The consumer pins the verified SST implementation from [Badger #5](https://github.com/orneryd/nornic-badger/pull/5).

## Managed-vector anchor serialization buffer experiment

The prototype encodes pending anchor records into disjoint ranges of a transaction-local 1 MiB buffer. The batch can reuse those ranges after its synchronous append and sync finish. The first anchor uses the existing encoder path, so a transaction with one anchor avoids reserving the buffer. An encoded entry that outgrows its range owns its grown allocation through batch completion.

Across five CPU-profiled samples, the 128-anchor benchmark went from 1,862,810 to 1,191,669 B/op and 19.52 to 19.60 ms/op. Both arms performed two syncs per batch. The single-anchor control went from 15,332 to 15,290 B/op and 5.97 to 5.76 ms/op with one sync per batch.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled process peak RSS, MiB | Setup peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 2 | 1,129 → 1,029 | 1,601.5 → 1,571 | 3,047 → 2,907 | 3,018.5 → 2,907 |
| Sidecar | 4 | 1,065 → 1,094 | 1,615 → 1,583.5 | 2,774.9 → 3,092.1 | 2,734.4 → 3,076.2 |

The four sidecar pairs include two additional pairs after the initial RSS increase. The median sidecar process peak was 317 MiB higher, with a 342 MiB difference already present during setup. These measurements leave the cause of the RSS spread unresolved. All 12 encrypted runs verified exact vectors and exceeded the original S28 cap. Focused anchor and WAL race checks and the uncached storage package passed. The anchor candidate awaits the maintainer's decision.

## Reusable ciphertext buffer for spanned WAL records

This experiment reuses a ciphertext buffer across parts of one synchronous encrypted WAL record. Its capacity is bounded by the maximum aligned physical frame. The buffer belongs to the record writer until its final part is written. The journal still writes complete frames using the existing authenticated writer.

Five CPU-profiled samples measured the frame writer before and after reuse. The 54 MiB input went from 56,655,872 to 16,719,872 B/op and from 64.57 to 67.55 ms/op. The 17 MiB input went from 17,842,262 to 16,720,049 B/op and from 20.54 to 21.33 ms/op.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled process peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 4 | 1,012 → 1,044.5 | 1,600 → 1,609.5 | 3,006.9 → 2,864.1 |
| Sidecar | 4 | 1,132 → 974 | 1,600 → 1,570.5 | 2,881.3 → 2,952.8 |

The commit fixture compared against the retained SST build at `e38b54c22`, with two extra pairs per layout after the initial two. The sampled spanned-frame allocation stack fell from about 54 MiB to about 15–16 MiB. The integrated workload moves in both directions across allocation, latency, and RSS. All 16 runs verified exact vector readback and exceeded the 94.7 MiB S28 limit.

Spanned-record and encrypted recovery race tests passed, including authentication and snapshot rewriting. The uncached storage package passed. The candidate stays isolated while the maintainer reviews the integrated tradeoffs.

## Encoder ownership through local WAL application

This experiment leases the encoded semantic transaction to the local WAL appender and then to its asynchronous application. The appender releases the encoder on an early exit. When the native application takes ownership, it returns the encoder after its last use of the bytes and before joining the settlement callback. Replication callers continue to use the owning public encoder API.

Two serial, order-reversed encrypted S28 pairs per layout compare this lease with the SST-pinned build at `e38b54c22`.

| Layout | Commit allocations, MiB | Commit latency, ms | Sampled process peak RSS, MiB |
| --- | ---: | ---: | ---: |
| Inline | 1,081.5 → 1,013 | 1,607 → 1,601.5 | 2,880.4 → 2,842.1 |
| Sidecar | 1,077.5 → 1,013 | 1,625.5 → 1,603 | 2,830.9 → 2,803.3 |

The sampled 54 MiB semantic payload clone fell below the reported allocation stacks. The eight runs verified the exact vectors and exceeded the original 94.7 MiB limit. Focused race checks covered accepted application, settlement, and replay paths. The uncached storage package passed and the lease was retained.

## Replay admission scratch reuse

The candidate reuses temporary tokenized properties and node frame buffers while measuring the replay body for admission. It calls the same encoders and checks each actual encoded length before examining the next node. Ordinary writes still receive owned bytes. The focused regression compared the scratch and ordinary encodings after reuse across four projected and experimental layout configurations.

Five CPU-profiled samples of the 128-document admission check went from 17,898,741 to 2,312,669 B/op and from 1.174 to 0.417 ms/op. The single-document control stayed within 100 B/op of baseline.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled process peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 4 | 1,010 → 998.5 | 1,578 → 1,568.5 | 3,042.6 → 3,084.5 |
| Sidecar | 4 | 1,043.5 → 921.5 | 1,576.5 → 1,556.5 | 2,924.8 → 2,983.7 |

In the first inline profile the two largest property-buffer stacks for replay admission accounted for 66 MiB and fell below the reported candidate stacks. Commit allocations and median time improved on both layouts, while process peak RSS rose modestly. All 16 runs returned the exact vectors and exceeded the original 94.7 MiB cap. The replay-size rejection and scratch encoding race checks passed. The uncached storage suite passed in 727 seconds. The maintainer kept the candidate out of the draft.

## Warm encoder reservation from staged bodies

This experiment estimates capacity for large prepared transactions from physical node body lengths already present in the staged write set. It skips bodies below 8 KiB and caps the reservation at 16 MiB. The estimate only influences buffer capacity.

Five CPU-profiled samples of the Northwind relationship encoder and single-node accepted WAL commit controls showed no material slowdown. Across two serial, counterbalanced pairs per layout, the encrypted S28 result was mixed.

| Layout | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB | Setup peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 1,014 → 1,015 | 1,585 → 1,559 | 2,706 → 3,294.3 | 2,624.8 → 3,265.9 |
| Sidecar | 1,048.5 → 1,014 | 1,582 → 1,590 | 3,039.2 → 3,138.5 | 3,007.2 → 3,132.3 |

The inline peak RSS increase was already visible in setup, and this run does not establish its cause. All eight runs verified exact vector readback and exceeded the S28 cap. The focused race checks passed. The maintainer kept this experiment out of the draft.

## Point-reader reuse for prepared body conflicts

The candidate uses the retained Badger point reader for version checks in the prepared-command admission view. The same transaction, keys, visibility, and error handling govern conflict detection. The reader's item expires at the next lookup, after the version has been read.

Five CPU-profiled samples checked one body and 128 bodies containing 32 KiB of document text. The 128-body median fell from 5,275,907 to 53,504 B/op and from 328 to 128 µs/op. The single-body median went from 41,345 to 41,185 B/op and from 2.54 to 2.52 µs/op. The sampled body-conflict allocation stack fell below the reported profile entries.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB | Setup peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 4 | 1,010 → 982 | 1,569.5 → 1,577 | 2,855.7 → 3,229.1 | 2,831 → 3,195 |
| Sidecar | 4 | 1,013 → 1,017 | 1,569 → 1,565.5 | 2,689 → 3,046.4 | 2,689 → 3,010.2 |

All 16 runs verified exact vector readback and exceeded the original S28 allocation cap. Focused snapshot, policy-rewrite, and relationship-conflict race tests passed. The maintainer kept this candidate out of the draft.

## Full-text field frequency sort scratch

This experiment reuses a bounded buffer for sorting the terms of each document field. The scratch borrows string references only while sorting. It clears all retained references before returning to the pool. Field frequencies remain independent, immutable results.

Five CPU-profiled samples measured two fields with 8 or 4,096 terms each. The small case went from 760 to 504 B/op and from 776 to 733 ns/op. The large case went from 144,248 to 13,339 B/op and from 729 to 718 µs/op.

| Layout | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB |
| --- | ---: | ---: | ---: |
| Inline | 1,038.5 → 1,057 | 1,571 → 1,581.5 | 2,996.6 → 3,037.2 |
| Sidecar | 1,042 → 1,015 | 1,566 → 1,540 | 3,103.8 → 3,137.6 |

All eight runs verified exact vector readback and remained above the original S28 allocation cap. Focused race checks covered field provenance, restricted keyword search, and concurrent field mutations. The uncached search package passed in 263 seconds. The maintainer kept this candidate out of the draft.

### Replay admission enabled only at commit

Two extra encrypted pairs per layout used one executable. Both arms shared the setup path. The candidate enabled admission scratch reuse immediately before the measured commit. Inline allocations went from 1,040 to 920.5 MiB and sidecar from 1,100 to 964.5 MiB. Inline median commit time went from 1,587.5 to 1,569 ms and sidecar from 1,587 to 1,629 ms. Sampled RSS remained mixed. The maintainer kept the candidate out of the draft.

## Borrowed semantic payload in the WAL recovery envelope

The candidate uses the canonical MessagePack encoder to write the recovery envelope. When it writes the original large semantic payload directly, the WAL carries that byte slice between the encoded prefix and suffix. The existing admission, checksum, frame writer and encryption consume the same logical bytes. Small records follow the original encoding path. A focused test compared exact frame bytes for both single and spanned records, including capture and schema metadata.

Across five samples, wrapping a 54 MiB payload went from 56.63 MB to 217 B/op. That benchmark measures envelope construction before checksumming and frame writes. The 256-byte control stayed at 377 B/op.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB |
| --- | ---: | ---: | ---: | ---: |
| Inline | 4 | 1,011 → 998.5 | 1,596.5 → 1,590 | 2,880.8 → 2,907 |
| Sidecar | 4 | 1,042.5 → 987.5 | 1,583 → 1,586 | 2,810.2 → 2,723.5 |

Full caller stacks measured the recovery-envelope growth at 54.40 MiB inline and 54.47 MiB on sidecar in the additional baseline profiles. Neither candidate profile sampled allocations on that stack. All 16 comparison runs verified exact vector readback and still exceeded the original S28 cap. Focused race checks passed for byte equality and spanned, encrypted and accepted-commit behavior. The uncached storage package passed in 741 seconds.

Inline median peak RSS was already 64 MiB higher during setup and was 52 MiB higher during commit. Sidecar median peak RSS was already 98.5 MiB lower during setup and was 87 MiB lower during commit. Within each run, the rise from the last pre-commit RSS sample to the commit peak fell from 123 to 93 MiB inline and from 134 to 116 MiB on sidecar. Cumulative commit allocation fell on both layouts. The RSS variation during setup limits what can be attributed to the WAL change.

## Remaining allocation sources

One additional profile per arm and layout captured complete allocation stacks. The inline baseline sampled roughly 47 MiB of vector copies on the synchronous Cypher post-commit search refresh and 49 MiB on the stored-entity capture before-image path. Those reads have distinct ownership contracts. The refresh uses an independently owned full node, and capture publishes a detached predecessor. The profiles also identify separate deferred search refresh and encrypted physical frame allocation stacks. These measurements locate further work without attributing the full process RSS peak to any one allocation stack.

## Prepared BM25 term-count reuse

This experiment reuses the temporary frequency map for documents with at most 8,192 analyzed terms on the synchronous full-text index path. The map is cleared after use. Alternate index implementations keep their existing map ownership, including if the configured index changes between preparation and consumption.

Five CPU-profiled samples of live refresh with one 4,096-term document and 257 distinct fixture terms measured 453,263 to 234,810 B/op and 626 to 600 µs/op. With eight terms, it went from 2,517 to 2,006 B/op and from 15.6 to 15.4 µs/op. The test verifies the expected posting after repeated updates. Focused field, authorization and refresh race checks passed.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB | RSS rise from last pre-commit sample, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 2 | 1,047 → 998.5 | 1,607 → 1,591 | 2,623.6 → 2,730.3 | 140.7 → 110.4 |
| Sidecar | 2 | 1,076.5 → 959 | 1,592.5 → 1,567.5 | 3,129.2 → 2,836.7 | 117.0 → 89.8 |

All eight runs verified exact vector readback and exceeded the original allocation limit. Inline setup peak RSS was already 110 MiB higher in the candidate. Sidecar setup peak was 210.5 MiB lower.

The follow-up used one executable and shared setup logic. Both arms used ordinary counting until immediately before the measured commit, when the candidate enabled reuse.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB | RSS rise from last pre-commit sample, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 2 | 1,042 → 990.5 | 1,584 → 1,588.5 | 2,790.6 → 2,951.2 | 79.1 → 90.5 |
| Sidecar | 2 | 1,070.5 → 991.5 | 1,599 → 1,572 | 2,713.1 → 2,750.3 | 59.7 → 127.8 |

The follow-up reproduced the allocation savings on both layouts and raised the sampled commit RSS rise on both. The inline peak rose by 160.5 MiB even though the setup peak, before reuse was enabled, was already 177.5 MiB higher. Sidecar peak RSS was 37.2 MiB higher, reversing the direction seen in the first comparison. This establishes allocation savings and leaves the production RSS effect unresolved. All eight additional runs verified exact vector readback and exceeded the allocation cap. The candidate is still in the lab.

## Single-buffer MVCC undo records

This experiment writes the undo format tag before the canonical MessagePack encoder writes the body to the same buffer. The old path encoded the body and copied it to prefix the tag. The focused test compares byte-identical node and relationship records and confirms that subsequent encodes leave earlier records intact.

Five CPU-profiled samples with a 64 KiB prior property measured 148,527 to 74,794 B/op and 12.6 to 6.4 µs/op. A 32-byte property measured 1,385 to 1,064 B/op and 738 to 686 ns/op. Focused race tests passed for undo, node and relationship history, and preservation of active snapshots through pruning.

| Layout | Pairs | Commit allocations, MiB | Commit latency, ms | Sampled peak RSS, MiB | RSS rise from last pre-commit sample, MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 2 | 1,041 → 1,008 | 1,609.5 → 1,587.5 | 2,902.6 → 3,169.5 | 101.1 → 148.3 |
| Sidecar | 2 | 1,048 → 1,012 | 1,591 → 1,590.5 | 3,027.2 → 2,882.8 | 117.8 → 142.7 |

All eight runs verified exact vector readback and exceeded the original allocation limit. The allocation improvement came with a higher sampled commit RSS rise on both layouts. The candidate remains in the lab pending review.

## Replay sizing and ownership of captured vectors

The encrypted 258-source workload passes through two store-value checks during the same commit. The first runs before vector anchors are written. The second runs before the large WAL record is appended. Both used the full node serializer to determine replay size. On one baseline inline run the sampled stacks for building tokenized property buffers in those calls accounted for 33 and 29 MiB, and final node-frame assembly accounted for another 16 and 14 MiB. A separate 45 MiB stack cloned previously decoded vectors for the staged after-image.

The replay sizing candidate sends ordinary string and binary values through the canonical MessagePack encoder into a byte counter. It calculates the frame length with the same property IDs, metadata and inline decision as a write. Projected frames and experimental compressed values retain their existing encoding and validation. In the 128-document replay check, the median of three runs fell from 17,898,782 to 2,169,672 bytes and from 1,186 to 166 microseconds. The one-document control fell from 2,220,404 to 2,097,525 bytes and from 78 to 72 microseconds.

The vector candidate transfers a matching private memo entry to the staged after-image under the memo lock. Other consumers still receive independent vectors. A changed value is decoded afresh and a corrupt value still returns its decode error. The detached predecessor and search refresh continue to own their images.

The following medians use two alternating pairs on each layout with both candidates enabled. The baseline executable used runtime commit `2003e9c74`, identical in product source to draft head `1b859251e`. RSS was sampled at 50 ms intervals. Setup, statement execution, commit and readback share a process.

| Layout | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | Setup peak RSS (MiB) | Commit peak RSS minus last statement sample (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 1,068 → 889.5 | 1,586 → 1,568 | 2,791 → 2,929 | 2,711 → 2,844 | 158 → 170 |
| Sidecar | 1,043 → 929.5 | 1,583.5 → 1,563 | 2,669 → 2,791 | 2,662 → 2,785 | 94 → 114 |

The eight runs verified all 258 node images and 6,058 carried vectors. All eight exceeded the original 94.7 MiB allocation bound. Most of the difference in whole-process RSS was already present in setup. These pairs alone do not establish a reduction in the production OOM risk.

### Identical setup with activation at commit

A second comparison used one instrumented executable for every run. Setup and all statements used baseline storage behavior. Immediately before commit the fixture selected the baseline, replay sizing, vector transfer, or both. The switch reset after the final memory sample. Each layout ran the four arms forward and in reverse order. The table gives two-run medians. Every run checked the exact vector contents. All 16 still failed the unchanged allocation cap.

| Layout / commit implementation | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | RSS rise in commit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Inline baseline | 1,008 | 1,587.5 | 2,813 | 118 |
| Inline replay sizing | 987 | 1,569 | 2,504 | 128 |
| Inline vector transfer | 1,047 | 1,588.5 | 3,049 | 168 |
| Inline both | 881.5 | 1,562 | 3,070 | 97 |
| Sidecar baseline | 1,049 | 1,568 | 2,814 | 182 |
| Sidecar replay sizing | 946.5 | 1,569 | 3,321 | 177 |
| Sidecar vector transfer | 1,052.5 | 1,584.5 | 3,001 | 193 |
| Sidecar both | 879.5 | 1,553.5 | 3,119 | 111 |

With both fixes, whole-process peak RSS rose 257 MiB inline and 305 MiB on sidecar. The median setup peaks already differed by 266 and 374 MiB respectively, before either fix ran. The same-binary commit-phase RSS rise decreased in both layouts, while the separate-build comparison above recorded increases. These observations support reduced cumulative commit allocation across both comparisons. They leave the direction of production peak RSS unresolved.

One inline combined profile still attributes about 109 MiB of cumulative allocation to semantic transaction serialization, 67 MiB to detached anchor payloads, and 54 MiB each to the WAL recovery envelope and writing encrypted physical frames. The latter is a sum across frames. The profile also shows separate 56 and 50 MiB vector-copy stacks for synchronous search refresh and the detached predecessor. Changes to searchable metadata and concurrent refresh ordering prevent treating an unchanged vector as proof that the whole search document can be skipped.

Focused storage race checks passed in 6.086 seconds. The full uncached storage package passed in 727.640 seconds, including the 128-document allocation regression. The same regression failed against the baseline at 17,899,087 bytes against its 6 MiB budget. Draft PR #2102 includes both verified storage changes in commit `ef3885275`. The full release suite and a production-scale OOM reproduction were outside this run.

### Semantic serializer capacity trace

A separate instrumented baseline run in each layout recorded the buffer capacity only when it grew. Both runs encoded the 1,691-operation transaction and verified all vector readbacks. Inline encoded 57,033,702 bytes, reserving 16 MiB and then growing to 32 and 64 MiB. These allocations totaled 112 MiB and copied 50,285,657 bytes of already encoded data. Sidecar started with 7,241,728 bytes of capacity, grew three times and ended at 57,933,824 bytes for 57,109,991 bytes of data. The three new allocations totaled 96.7 MiB and copied 50,542,521 bytes. This confirms repeated growth of one contiguous output. Its existing lease requires a final contiguous payload of roughly 54.4 MiB on both layouts.

### Serializer reservation experiment

Counting the entire semantic payload by encoding it twice reproduced a correctness failure in an embedded program. A registered MessagePack map encoder ran 256 times for 128 documents, compared with 128 calls under the baseline. The experiment stopped at that regression.

A separate candidate keeps one encoding pass and the original writer. Once more than 16 MiB of real output exists, it estimates the remaining top-level string and binary data and can reserve up to 64 MiB once. A compressed workload that produces a short output keeps its existing capacity. Focused tests verified the registered callback count and writer identity, the final wire bytes, and the output lease. In a 48 MiB document benchmark starting with a 6 MiB warm buffer, the median of three short samples fell from 195.1 to 102.9 MB allocated and from 8.56 to 4.49 ms. The candidate emitted a diagnostic line when it reserved.

Two alternating pairs per layout compared this candidate alone against the baseline, using one binary. The reservation activated in all four candidate commits at approximately 16 MiB of actual output. All eight runs verified the vector values and exceeded the original allocation bound.

| Layout | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | Setup peak RSS (MiB) | RSS rise in commit (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 1,056.5 → 1,006 | 1,596.5 → 1,590.5 | 2,963 → 3,004 | 2,927 → 2,960 | 137 → 100 |
| Sidecar | 1,038.5 → 990 | 1,571.5 → 1,574 | 2,909 → 3,251 | 2,868 → 3,203 | 94 → 79 |

The higher absolute RSS and lower commit-phase rise require separate interpretation. Most of the sidecar peak difference was present in setup. This candidate remains in the lab pending review. Its checks covered the focused serializer tests and workload. Integration with replay sizing and vector transfer, a full package pass on all three, and release verification are pending.

## BM25 frequency-map reservation

A commit-only trial on `ef3885275` used existing per-node BM25 metadata to estimate the previous document's distinct-term count before reserving the replacement's frequency map. Across two alternating pairs per encrypted layout, all eight runs reserved 1,573,414 entries for 297 documents, the same as the baseline. The documents contained 1,178,208 distinct terms counted per document. The prior metadata bound never reduced a reservation. All eight runs verified the vectors and exceeded the 94.7 MiB allocation limit.

A separate inline trace captured per-document token and vocabulary counts. Replaying those cardinalities with synthetic strings measured 63,157,368 bytes allocated using the token count and 57,914,744 bytes using the exact vocabulary size. Even an exact hint saved only 5.0 MiB here. In a control with 4,096 distinct terms, underestimating the replacement vocabulary with a hint of 16 increased allocation from 218,432 to 435,960 bytes and median time from 57.9 to 197.0 microseconds. A focused refresh test verified postings, scores, field provenance and capacity accounting after replacing repetitive text with unique terms.

## MVCC undo property ownership

On the retained replay-sizing and vector-transfer revision, an inline S28 allocation profile attributed 26 MiB to cloning integer slices, 9 MiB to cloning string slices, and 9 MiB to building complete property maps while constructing MVCC undo records. The undo record stores only the old properties it needs to restore. The existing builder first detached every property and then determined which ones differed.

The trial compares built-in integer and string slices before copying. It preserves the distinction between a missing property, a typed nil slice, and an empty slice. Changed slices and the retained metadata still belong to the undo record. For custom values and other types, comparison still uses the detached representation. Focused race checks covered node and edge reconstruction, snapshot readers, retention and the ownership regression.

| 24 large slice properties per node | Baseline bytes per undo | Trial bytes per undo | Baseline time (µs) | Trial time (µs) |
| --- | ---: | ---: | ---: | ---: |
| All slices unchanged | 1,182,024 | 560 | 938 | 89 |
| One integer and one string slice changed | 1,182,024 | 98,912 | 928 | 96 |
| All slices replaced | 1,183,824 | 1,182,584 | 929 | 221 |

Each case also changes a scalar revision. The table gives medians of three CPU-profiled samples on the M2 Max. Changed array values in these controls differ at their last element.

Four alternating baseline/trial pairs per layout ran serially. Each pair used the same executable and enabled the candidate only at commit. All 16 runs verified 258 node images and 6,058 vectors of 2,048 dimensions. All 16 exceeded the original 94.7 MiB cumulative allocation limit.

| Encrypted layout | Commit allocation (MiB) | Commit time (ms) | Whole-process peak RSS (MiB) | RSS rise during commit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Inline | 858 → 858.5 | 1,578.5 → 1,519.5 | 2,889.7 → 3,036.3 | 140.1 → 115.6 |
| Sidecar | 883.5 → 898.5 | 1,568 → 1,535 | 2,626.5 → 2,799.4 | 118.8 → 160.7 |

The final two pairs per layout also recorded macOS physical footprint. Median lifetime peaks went from 2,427.9 to 2,808.5 MiB inline and from 2,378.1 to 2,510.6 MiB on sidecar. The corresponding setup peaks already differed by +380.5 and +137.7 MiB before the candidate ran. The workload demonstrates faster commits and no improvement against the cumulative allocation cap. Attribution of the process peak to the undo change remains uncertain.

The unchanged-slice regression allocated 394,160 B/op on the baseline and exceeded its 16 KiB limit. The clean candidate passed the full storage package uncached in 762.140 seconds and focused MVCC race checks in 3.768 seconds. This candidate remains in the lab for the maintainer's tradeoff decision. Full release verification was outside these experiment checks.

In one inline candidate profile, the largest commit allocation stacks were semantic transaction encoding (159 MiB) and owned WAL recovery payload bytes for managed vector anchors (73 MiB). The latter is a target for checking how long recovery bytes must remain detached across the batch writer and flush.

## WAL anchor buffer after the first full batch

This follow-up to the [earlier anchor buffer trial](#managed-vector-anchor-serialization-buffer-experiment) used the storage code at `d4fff0087`. It starts reusing a private 1 MiB buffer only after one multi-record batch reaches the WAL's byte limit and the transaction queues another anchor. A record can outgrow the remaining space and keep its own allocation through flush. The existing codec, frame writer, checksum and sync paths handle both cases.

Four alternating baseline/trial pairs ran serially per encrypted layout on the M2 Max. Each pair used one executable, with the candidate enabled only during commit. For the final two pairs in each layout, the candidate also guarded buffer reset on receiving a nonzero journal sequence or discarding the pending batch. Every measured commit used the enabled WAL. All 16 runs read back 258 node images and all 6,058 vectors. All exceeded the original 94.7 MiB cumulative allocation limit.

| Encrypted layout | Commit allocation (MiB) | Commit latency (ms) | Peak RSS (MiB) | RSS rise during commit (MiB) | Peak macOS physical footprint (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 845.5 → 856 | 1,538 → 1,555 | 2,823 → 2,945 | 79.9 → 68.5 | 2,623.5 → 2,720.8 |
| Sidecar | 859 → 816.5 | 1,540 → 1,530.5 | 2,837 → 2,773 | 119.5 → 79.6 | 2,644.2 → 2,566.4 |

The table shows medians within each arm. The four paired changes in allocated MiB were −41, −29, +40 and −18 inline, and −30, −39, −52 and −34 on sidecar. Whole-process RSS varied before the change was even enabled. Median setup RSS moved from 2,787 to 2,945 MiB inline and from 2,822 to 2,773 MiB on sidecar. On one inline pair the sampled anchor payload copy fell from 68 to 7 MiB, while buffer growth during encoding remained visible. The sidecar workload consistently moved closer to the limit. The inline evidence is mixed. The maintainer chose to keep delayed buffer reuse in the lab.

The ownership review also reproduced a separate durability defect. If the WAL was disabled after queuing an anchor, the batch API returned zero sequences and no error. The anchor path accepted that result as durable. The fix rejects a zero sequence for a pending anchor, discards its queued bytes, and keeps its proof out of the cache. The ordinary empty-batch contract is preserved. The PR regression also re-enables the WAL, retries, checks that exactly one anchor was written, and verifies its proof. The isolated buffer candidate passed the uncached storage package in 731.200 seconds and focused race checks in 2.986 seconds. The PR carries only the durability correction from this experiment, at `79abad6a3`. Its focused race checks passed in 2.954 seconds and its uncached storage package passed in 730.515 seconds.

In all 16 runs the sampler captured its highest live-heap profile before commit began. In one inline trial, this profile showed 1,126 MiB live, with 495 MiB cumulatively attributed to building search indexes. This includes 89 and 83 MiB sampled at the normalized and raw vector allocations. They preserve different scoring semantics for non-unit vectors. The snapshot iterator also delivered nodes with full embedding chunks to the index builder. These stacks describe live heap in this fixture; the production process peak and the cumulative commit allocation cap are separate measurements.

## Search index build batch diagnostic

The S28 fixture rebuilds its search indexes before opening the measured transaction. The existing build can hold up to 5,000 decoded nodes before flushing them into its indexes. The diagnostic changed the flush threshold to the existing full-text chunk size of 250 in both build iterators. Each run processed 542 nodes. The change affected setup and was isolated from the WAL and MVCC trials.

Two alternating pairs per layout measured the build call and the following transaction, with CPU profiling and 50 ms process memory sampling. Build allocation counts all allocations in the process during the call. RSS rise is relative to the last pre-build sample. Raw vector readbacks passed in all eight runs. The workload retained its original allocation assertion and all eight runs exceeded it.

| Encrypted layout | Build time (ms) | Build allocation (MiB) | Build peak RSS (MiB) | RSS rise from before build (MiB) | Build peak physical footprint (MiB) | Whole-process peak RSS (MiB) | Later commit allocation (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Inline | 9,659.5 → 9,719.5 | 1,682 → 1,675 | 2,684.2 → 2,708 | 420.2 → 398.2 | 2,516.9 → 2,442.9 | 2,798.9 → 2,770.4 | 934.5 → 886 |
| Sidecar | 9,715 → 9,685 | 1,696 → 1,698.5 | 3,026.9 → 2,857.5 | 585.9 → 593 | 2,853.5 → 2,687.9 | 3,026.9 → 2,907.6 | 919.5 → 884.5 |

This diagnostic measures one fixture and does not qualify a new default. It does not measure retrieval quality or concurrent rebuild throughput.

## Search index build with an estimated 8 MiB batch limit

The candidate flushes decoded nodes to the existing index writer before the next node would exceed an estimated 8 MiB, with a maximum of 5,000 nodes. A single oversized node is processed on its own. Accounting includes labels, text, common nested properties, typed numeric slices, chunk vectors and named vectors. The limit applies to estimated input payloads. The published indexes, storage caches, transient indexing work and allocator overhead have separate lifetimes.

Six alternating pairs per encrypted layout compared the candidate with the count-only baseline. All 24 serial runs processed 542 nodes, verified 258 node images and 6,058 vectors, and exceeded the 94.7 MiB commit allocation limit. The final two pairs per layout added batch instrumentation and bounded traversal of deeply nested properties. All pairs used the same executable for both arms of that pair.

| Layout | Build time (ms) | Build allocation (MiB) | Build peak RSS (MiB) | RSS rise during build (MiB) | Peak physical footprint during build (MiB) | Physical footprint rise during build (MiB) | Whole-process peak RSS (MiB) | Later commit allocation (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Inline | 9,694.5 → 9,667.5 | 1,673.5 → 1,676.5 | 2,908.3 → 2,932.6 | 544.2 → 436.2 | 2,740.4 → 2,736.9 | 550 → 392.1 | 2,939.3 → 3,020.5 | 865.5 → 859.5 |
| Sidecar | 9,679.5 → 9,706.5 | 1,697 → 1,697 | 2,853.2 → 2,885.6 | 507.7 → 409.8 | 2,612.3 → 2,718 | 513.5 → 427 | 2,910.9 → 2,897.6 | 886.5 → 862.5 |

The table shows within-arm medians. The original S28 allocation assertion starts after the rebuild, so its changes are downstream observations.
In both instrumented layouts, the baseline processed all 542 nodes in one batch. The candidate used 15 batches with at most 40 nodes each. Peak estimated input was 7.95 MiB inline and 7.96 MiB on sidecar.

Focused race checks covered the byte and node limits, oversized records, flush errors, cyclic input accounting, cancellation, dimensions, concurrent rebuilds and exact BM25 and vector ranks and scores on a 12-document fixture across snapshot, iterator and stream fallback. The complete search and utility packages ran with the 8 MiB option enabled. No full release verifier or SciFact quality run was part of this experiment.

| Collect 5,000 input nodes (flush counts rows) | Elapsed time (µs) | Allocation (KiB) |
| --- | ---: | ---: |
| Small | 40.1 → 285.2 | 151.1 → 151.1 |
| Mixed | 39.7 → 327.7 | 151.1 → 157.1 |

The collector benchmark measures the cost of estimating and grouping already decoded nodes. The full rebuild timings above include BM25 and vector indexing. The byte-based candidate remains in the lab pending review.

## Reusing owned token slices for field frequencies

On PR revision `a875a90fa`, the live BM25 path had already counted the document terms for capacity admission. It then validated each field's tokens in document order and copied each field's token slice solely to sort it. The candidate sorts the validated range in place when the service's built-in unstemmed analyzer supplied a fresh slice and the destination is the built-in index. The public prepared API, replacement indexes and custom analyzers keep their input ownership contracts. Frequency outputs retain their own storage.

Every candidate S28 commit sorted 1,573,414 existing token headers, avoiding about 24 MiB of header copies on this 64-bit host. The baseline copy site accounted for 16–25 MiB in the reported allocation stacks. It no longer appeared among the candidate's top 30 stacks. All 16 encrypted runs verified 258 node images and 6,058 vectors and exceeded the original 94.7 MiB commit allocation cap.

| Four alternating pairs per layout | Commit allocation (MiB) | Commit time (ms) | Whole-process peak RSS (MiB) | RSS rise from immediately before commit (MiB) | Peak macOS physical footprint (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 868.5 → 836.5 | 1,577.5 → 1,574 | 3,033.1 → 2,921.2 | 119.8 → 128.1 | 2,783.1 → 2,680.5 |
| Sidecar | 858 → 842 | 1,568 → 1,561 | 2,873.2 → 2,650.7 | 130.3 → 124.5 | 2,621.1 → 2,431.5 |

The allocation changes in paired run order were −79, −28, −15 and +14 MiB inline, and −21, −11, −15 and −52 MiB sidecar. Median setup peak RSS differed by −115.9 MiB inline and −269.1 MiB sidecar before enabling the candidate. The isolated workload identifies the copy reduction more reliably than the whole-process peak.

Three CPU-profiled benchmark samples at 4,096 terms measured 137,672 → 72,136 B/op and 540.7 → 533.4 µs/op. At eight terms they measured 520 → 392 B/op and 946 → 905 ns/op. The instrumented focused race checks passed in 2.034 seconds after correcting a test fixture that left its store open. Checks covered repeated public input, a custom analyzer that retains its token slice, mismatched field boundaries, frequency saturation, exact postings and restricted keyword scoring.

The maintainer accepted token reuse after the clean implementation passed focused race checks and the complete uncached search package (275.406 s). PR #2102 includes that implementation.

In the first inline candidate commit, the largest remaining sampled stack was semantic property encoding (117 MiB), followed by materializing an owned WAL recovery payload for vector anchors (72 MiB). Two distinct vector-copy stacks accounted for 60 MiB during point reads and 52 MiB during committed change capture. These are sampled allocation stacks, not measurements of simultaneously live memory.

## Building searchable text and field boundaries together

This separate trial on `a875a90fa` visited each searchable property once to construct the BM25 document and its named fields. The candidate used 7,484 field spans per measured commit. Each baseline and candidate ran in the same binary with the candidate enabled only for the measured commit. Each of the 16 encrypted runs verified all 258 node images and 6,058 vectors. All exceeded the 94.7 MiB allocation cap. These results measure the field change independently of token-slice reuse.

| Four alternating pairs per layout | Commit allocation (MiB) | Commit time (ms) | Whole-process peak RSS (MiB) | RSS rise from immediately before commit (MiB) | Peak macOS physical footprint (MiB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Inline | 855.5 → 857 | 1,577 → 1,569 | 2,989.7 → 2,809.1 | 87.5 → 113.9 | 2,745.3 → 2,541.6 |
| Sidecar | 922.5 → 856 | 1,589.5 → 1,570 | 2,888.7 → 2,921.5 | 144 → 75.7 | 2,554.9 → 2,703.4 |

All four sidecar pairs used less allocation during commit (74, 64, 68 and 10 MiB less). Its median setup peak was already 28.9 MiB higher before enabling the candidate. Inline commit allocation stayed within 0.2% across medians.

Three CPU-profiled samples exposed the tradeoff. A changed 8 KiB text property took 1,898 → 1,078 ns and 19,728 → 10,176 B per operation. An unchanged one took 876 → 1,071 ns and 9,832 → 10,176 B. The current index can skip rewriting an unchanged document after comparing its text. Eager field collection costs 344 extra bytes on that path. Focused race checks passed in 2.051 seconds, including field counts and ranking after repeated updates. The implementation remains experimental.

## Reusing BM25 token buffers across documents

This independent trial on `c85e76aaa` reused the backing array for ASCII tokens under the existing index lock. The candidate cleared token references after indexing and retained at most 8,192 slots per service (128 KiB on this host). Four alternating pairs ran serially on each encrypted layout. Every run verified 258 images and 6,058 vectors and exceeded the 94.7 MiB cumulative commit allocation cap.

| Encrypted layout | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | RSS rise during commit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Inline | 861.5 → 867 | 1,555 → 1,559 | 2,873.5 → 2,899.2 | 112 → 101.2 |
| Sidecar | 832.5 → 805 | 1,548.5 → 1,541 | 2,921.4 → 2,933.6 | 27.5 → 44.4 |

Each candidate commit reused storage for 1,299,267 to 1,325,528 token headers. The four inline allocation differences in MiB were +43, −84, −35 and +33. Sidecar differences were −27, −14, −22 and −31. Focused race checks passed, including prior-document scoring and field provenance after scratch reuse, Unicode, and large documents. The maintainer kept cross-document token-buffer reuse in the lab. The earlier optimization that sorts privately owned tokens remains on the PR.

### Allocations from the Badger write goroutine

The workload's summary groups allocation stacks by their first eight NornicDB frames. It prints an empty group when a stack has no NornicDB frame. Inspecting the complete allocation profiles from eight runs accounted for 37.0–50.5 MiB per commit in that group. In one inline baseline, 14.6 MiB came from joining an entry's key and value before encrypting the memtable log, and another 10.5 MiB from the AES stream writer's output buffer. AES cipher setup and value-log writes accounted for other samples. These numbers describe allocations sampled during commit, including background writes.

The synchronous search refresh also reads a full node image by calling the engine's `GetNode`. Its vector-state comparison needs the coordinates, and the refresh can queue work across an index build. Substituting a metadata-only property read at that call would omit data the refresh consumes.

## Encrypting Badger log entries in the output buffer

A separate trial used NornicDB `c85e76aaa` and its pinned Badger fork `98cdcec72f66`. The candidate reserved space in the log writer's buffer for a key and value, encrypted them in that space and committed the ciphertext to the existing writer and CRC. The entry's caller-owned key and value remained separate. The switch activated only during the measured commit. Each candidate handled about 14.3 MiB of input on this path.

| Encrypted layout | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | RSS rise during commit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Inline | 896 → 804.5 | 1,567.5 → 1,547 | 2,917 → 2,946 | 110.4 → 113.8 |
| Sidecar | 839.5 → 860.5 | 1,535.5 → 1,533.5 | 2,783.7 → 2,577.3 | 101 → 103 |

All four inline pairs allocated less (110, 13, 43 and 100 MiB less). Sidecar paired differences were −42, −46, +27 and +46 MiB. The run-to-run variation exceeds the input handled by this writer, so the inline median improvement cannot all be attributed to the two eliminated buffers. Median setup peak RSS was already 31.6 MiB higher inline and 195.2 MiB lower on sidecar before activation. All 16 S28 runs verified every vector and missed the original cap.

Focused Badger race checks passed for the baseline and candidate wire bytes at multiple offsets and payload sizes, unchanged caller input, decoding through the recovery reader, erasing the uncommitted plaintext on an encryption error, and reopening and compacting a store across AES and XChaCha mode changes.

Three CPU-profiled isolated samples with a warmed output buffer measured the following median cost per encoded entry. The S28 workload above used its existing AES configuration.

| Cipher and value size | Allocated bytes per entry | Time per entry (µs) |
| --- | ---: | ---: |
| AES, 32 B | 1,344 → 1,136 | 0.449 → 0.341 |
| AES, 8 KiB | 20,195 → 1,136 | 3.487 → 2.275 |
| AES, 256 KiB | 542,006 → 1,136 | 91.971 → 67.488 |
| XChaCha20-Poly1305, 32 B | 216 → 152 | 0.469 → 0.453 |
| XChaCha20-Poly1305, 8 KiB | 9,624 → 152 | 9.813 → 9.114 |
| XChaCha20-Poly1305, 256 KiB | 270,488 → 152 | 296.310 → 279.851 |

The maintainer accepted the encrypted output buffer for the fork. The production implementation uses the ordinary writer without a benchmark switch. On an 8 KiB value its median across three CPU-profiled samples was 1,080 B/op and 2.221 µs with AES, and 96 B/op and 9.206 µs with XChaCha. The base revision failed the 8 KiB allocation regression at 20,197 and 9,624 B/op respectively. The clean implementation passed focused race checks, byte compatibility and the uncached fork package suite; the root package took 283.563 seconds. The protobuf generator reproduced the checked-in file using the repository's compiler version. [Badger PR #6](https://github.com/orneryd/nornic-badger/pull/6)

NornicDB pins the fork in `95c5d5742`. Its full storage package passed uncached in 762.156 seconds and focused encrypted-recovery race checks passed in 2.972 seconds. One fresh S28 run per layout on that pin measured 854 MiB and 1,568 ms inline, and 875 MiB and 1,548 ms on sidecar. Each verified all vectors and failed the 94.7 MiB allocation assertion. These single runs verify the production pin and are separate from the paired experiment.

## Repeated properties within the semantic transaction

Two diagnostic commits on the unchanged release candidate used the normal semantic property encoder with a byte counter and compared consecutive entity images. Inline and sidecar produced identical counts. The 1,691-operation transaction encoded 56,536,707 bytes of property maps (53.92 MiB). For 1,071 updates, the same transaction had already supplied a preceding image of the same entity. Comparing those images identified 42,042,917 bytes of repeated property data (40.10 MiB) before mode flags and deletion keys. This comparison needs no lookup in the database. A separate count of byte-identical encoded values of at least 1 KiB found 4,712 repeat occurrences totaling 39.88 MiB. The two counts overlap.

Using the supplied predecessor even for the first update to an entity would identify 52.99 MiB of repetition before encoding deletion keys. That figure assumes a starting image that could be absent during stand-alone replay. The intra-transaction experiment below carries the first image in the record itself. The extra diagnostic passes ran only in the lab; their timing and allocation figures do not measure a faster commit.

A second pass actually encoded and decoded the proposed property stream on both fixtures. It used the original operation order and entity IDs, emitted a full map on first use or creation, and applied changed properties and explicit deletions to later updates. Entity deletion removed the prior image from the decoder. For every property-bearing operation, the decoded map matched the ordinary semantic decoder's result. Both layouts emitted 581 full images, 1,071 patches and 65 property removals. Separately, 39 entity deletes reset decoder state.

Including mode flags, map framing and deletion keys, the property section measured **56,536,707 → 14,499,864 bytes (−74.35%, 40.09 MiB less)** on each layout. Both diagnostic commits also passed final vector readback. The actual durable commit still wrote its normal format. This verifies the property-stream size and intermediate map contents on the S28 fixture. End-to-end commit allocation, independent ownership after decode, bounded reconstruction, durable recovery and compatibility with earlier readers remain open for a production codec.

The follow-up retained all 1,652 decoded property images and copied inherited mutable values using the storage caller-copy implementation. Three alternating pairs per layout decoded the same property records, with a GC before each arm. Inline median allocation fell from 62.78 to 28.79 MiB and time from 30.08 to 13.13 ms. Sidecar fell from 63.11 to 28.79 MiB and from 30.04 to 12.87 ms. Every reconstructed image matched the ordinary decoded image. This timing uses precomputed predecessor indices and excludes parsing the outer transaction, finding predecessors, decoding other fields, replaying storage operations and durable writes. It measures the property decoding stage only.

A focused race test mutated a nested map and a binary value in a reconstructed update and verified that both earlier values retained their original contents. It also checked that deleting a property from the update preserved it in the earlier image. It passed in 2.424 seconds.

### WAL-only integration and upgrade compatibility

The integrated trial leaves the portable transaction encoder in charge of custom serialization. Inside the local journal writer, it identifies equal, already-encoded property values in prior images of the same entity and represents them with backward references. The reader checks the bounds and reconstructs the original canonical byte sequence before normal decoding. This approach still allocates the canonical transaction during the write and reconstructs it during replay. The 29 MiB result above measured a different decoder that applied property changes directly.

Separate binaries from released v1.5.4 and PR revision `c85e76aaa` each created an encrypted WAL fixture. The trial reader recovered both original files without rewriting them (unchanged SHA-256 digests), appended an opt-in compact record, and recovered the mixed journal with compact writing disabled. These tested upgrades required no WAL migration. Focused race checks also covered an unchanged portable transaction, public transaction-log rendering, managed vector references, delete/recreate, malformed references, and the admission limit on the logical size of a record that compresses below one physical frame. The final focused race run passed in 2.874 seconds.

| Integrated WAL trial on `c85e76aaa`, four pairs per layout | Commit allocation (MiB) | Commit latency (ms) | Whole-process peak RSS (MiB) | RSS rise during commit (MiB) |
| --- | ---: | ---: | ---: | ---: |
| Inline | 866.5 → 797.5 | 1,550.5 → 1,488.5 | 2,873.9 → 2,854.6 | 48.3 → 88.5 |
| Sidecar | 861.5 → 801 | 1,544 → 1,487 | 2,841.1 → 2,762.4 | 116.9 → 100.9 |

The full semantic payload stored in the WAL fell from 57,033,702 to 16,861,444 bytes inline, and 57,109,991 to 16,937,733 bytes on sidecar. All 16 runs verified the 258 images and 6,058 vectors. Every run exceeded the unchanged 94.7 MiB cumulative allocation cap. Inline allocation fell in all four pairs (73, 73, 65 and 57 MiB); sidecar changed by +12, −47, −74 and −142 MiB. Commit latency fell in every pair. The candidate remains 702.8 MiB above the cap inline and 706.3 MiB above on sidecar. This experiment ran separately from the new Badger pin; the measurements cannot be added together.

The first inline candidate profile still sampled 184 MiB on the semantic property serialization stack, 66 MiB materializing owned vector-anchor recovery bytes, 49 MiB copying vectors on a full node read, and 46 MiB copying vectors for the committed predecessor image. Reducing the size of the on-disk journal alone cannot eliminate those upstream allocations.

## Reusing synced vector-anchor buffers with the default serializer

S28 updates properties on 258 nodes carrying 6,058 unchanged vectors. When the WAL needs a recovery anchor, its batch must own the encoded record until the write succeeds. The candidate lets later anchors in the same transaction reuse backing arrays from a full batch after the WAL has written, synced and rotated it successfully. It retains at most 1 MiB of reusable array capacity per private anchor batch. Larger entries go through the existing encoder. No on-disk or recovery format changes.

The maintainer kept the single-pass semantic serializer reservation in the lab. This comparison uses the PR serializer and the default WAL in both arms. The baseline was PR head `c40808739`, including its pinned Badger writer. The candidate used the production implementation with no experiment switch. Each encrypted layout ran eight alternating baseline/candidate pairs serially on the M2 Max.

| Median | Inline, baseline → reuse | Sidecar, baseline → reuse |
| --- | ---: | ---: |
| Cumulative commit allocation | 814 → 755.5 MiB (−7.2%) | 803.5 → 814 MiB (+1.3%) |
| Commit latency | 1,572 → 1,574 ms (+0.1%) | 1,549.5 → 1,563.5 ms (+0.9%) |
| RSS growth during commit | 133.8 → 100.5 MiB | 145.3 → 107.4 MiB |
| Whole-process peak RSS | 3,040.5 → 2,861.7 MiB | 2,681.5 → 2,897.7 MiB |
| Setup peak RSS | 2,956.1 → 2,851 MiB | 2,652.7 → 2,839.3 MiB |
| Lifetime peak macOS physical footprint | 2,663.3 → 2,638.3 MiB | 2,478.6 → 2,662.4 MiB |

Inline saved cumulative allocation in six of eight pairs, sidecar in four of eight. The median within-pair changes were −52 MiB inline and −0.5 MiB sidecar. The table compares the median of each arm. Sampled allocation at the owned anchor copy fell in every pair, from a median of 74 to 24 MiB inline and 72.5 to 21.5 MiB sidecar. The independent serializer allocation varied substantially: in the first four inline pairs its sampled stack ranged from 96 to 198 MiB. Endpoint RSS includes setup, commit and readback.

All 32 runs verified 258 node images and 6,058 vectors. Every run exceeded the original 94.66 MiB cap. Median allocation remained 660.84 MiB above target inline and 719.34 MiB above target sidecar. The uncached storage package passed in 752.787 seconds, and the managed-vector anchor race suite passed in 53.937 seconds. Replay covered 160 distinct node images across buffer reuse. No full release verification was run.

## Opt-in WAL property references on the anchor-reuse build

The local WAL can store a reference when a transaction repeats identical, already encoded property bytes from an earlier image of the same entity. The writer defaults to off. Each compact record contains the bytes needed to expand those references. The portable transaction encoder still creates the original envelope.

The S28 comparison used the checkpoint fix and compact writer integrated on `3181cd059`, before syncing the release branch. Both arms used the same executable. Only the database configuration differed. Four alternating pairs per encrypted layout ran serially with the 18 GiB memory limit on the M2 Max.

| Median | Inline, off → on | Sidecar, off → on |
|---|---:|---:|
| Cumulative commit allocation | 776 → 692.5 MiB (−10.8%) | 785.5 → 766 MiB (−2.5%) |
| Commit latency | 1,567 → 1,512.5 ms | 1,545.5 → 1,492.5 ms |
| RSS growth during commit | 164.8 → 33.6 MiB | 163.5 → 117.2 MiB |
| Process peak RSS | 3,123.9 → 2,898.6 MiB | 2,993.1 → 3,306.3 MiB |
| Setup peak RSS | 2,984.8 → 2,895.7 MiB | 2,832.2 → 3,130.7 MiB |
| Lifetime peak physical footprint | 2,817.7 → 2,734.6 MiB | 2,670 → 2,964.7 MiB |

All 16 runs verified 258 node images and 6,058 chunk vectors. Every commit was faster with compact writing. Allocation fell in four of four inline pairs and three of four sidecar pairs. Both layouts still exceeded the 94.66 MiB cap. The maintainer retained this writer behind the opt-in given the sidecar process peak.

A v1.5.4 binary wrote an encrypted journal. The candidate recovered it, appended a compact transaction and recovered the mixed journal with its final property values. SHA-256 comparisons around each recovery confirmed that reading either journal preserved the files.

The independent BM25 column-layout trial remains in the lab. The checkpoint ownership correction applies to the current row layout. See the [checkpoint and column comparison](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7536310091).

## Commit-triggered refresh of unchanged chunks

The allocation profile for the encrypted 258-source transaction included two reads of unchanged vector coordinates. In one deep-stack control, Cypher's synchronous post-commit refresh allocated 56 MiB on the chunk-copy stack. The database's deferred refresh allocated another 16 MiB on the same operation. Capturing the stored predecessor for observers allocated 43 MiB independently. These are sampled allocations within the commit interval. Process RSS also includes the database, indexes, cache and work performed before the transaction.

The refresh can now compare an immutable observation of the stored chunks with the raw coordinates already in the resident index. The body and chunks come from one visible read. Index rebuilds, changed chunks and unavailable resident coordinates use independently owned vectors when required. An unknown storage decorator keeps its ordinary visible read. The store, journal and backup formats are unchanged.

On the M2 Max, comparing all coordinates on a cached node with 24 chunks of 2,048 float32 values allocated 198,080 bytes in 31 allocations with the mutable reader and 832 bytes in six allocations with an observation. Three 100-iteration samples agreed on these byte counts. This measures storage reads and coordinate comparison, independently of whole-commit allocation and RSS.

Four alternating serial pairs per layout compared the complete notification and refresh changes with prior PR head `f33e238e8`. Package suites were idle. Each run used the default WAL, refreshed 258 sources, and verified all 6,058 carried chunk values and boundaries.

| Median | Inline control → candidate | Sidecar control → candidate |
| --- | ---: | ---: |
| Commit allocation (MiB) | 759 → 733 | 761 → 689 |
| Commit latency (ms) | 1,587.5 → 1,591.5 | 1,570 → 1,539 |
| Sampled RSS rise within commit (MiB) | 98.3 → 114.1 | 82.6 → 62.5 |
| Whole-process peak RSS (MiB) | 3,002.1 → 2,776.0 | 2,925.9 → 2,769.2 |

The inline median moved 26 MiB closer to the allocation cap and the sidecar median moved 72 MiB closer. All 16 runs still exceeded the original 94.66 MiB allocation limit. The maintainer accepted the higher inline commit-phase RSS rise. A separate four-pair-per-layout comparison isolated chunk observation with the other notification changes in both arms. The two refresh-copy stacks fell below the top reported stacks in both layouts. The stored before-image copy remained visible. Its optimization requires separate qualification.

## Count-only observer trial

The matched control at the published refresh implementation captured a fully detached predecessor even when the managed observer received only count deltas. The trial retained the pinned predecessor's immutable chunk coordinates for count-only admission. Public Changes() calls and subsequent full observers still received detached images. The storage read boundary continued to execute before publication.

| Median of four serial pairs | Inline | Sidecar |
| --- | ---: | ---: |
| Commit allocation (MiB) | 752.5 → 645 | 739.5 → 677.5 |
| Commit latency (ms) | 1,553.5 → 1,537.5 | 1,546 → 1,543 |
| Sampled RSS growth during commit (MiB) | 120.1 → 106.0 | 182.6 → 115.5 |
| Process peak RSS (MiB) | 2,962.6 → 2,993.4 | 3,031.5 → 2,900.1 |

The sampled predecessor chunk-copy stack accounted for a median 44.5 MiB inline and 47 MiB sidecar in the controls. It fell below the reported stacks in all eight candidates. All 16 runs verified the 258 updated node images and 6,058 chunk vectors. All 16 exceeded the 94.66 MiB whole-commit allocation limit. The remaining median excess in the candidate was 550.34 MiB inline and 582.84 MiB sidecar.

## BM25 term counts after the count-only observer change

The implementation replaces a temporary document-frequency map with counts over the built-in analyzer's private sorted tokens. Configured search budgets use the original admission-first path. Budget-refusal controls on 8 and 4,096 tokens retained baseline allocation counts and median latency within 0.5%. Focused ownership, posting, budget and race checks passed.

Four alternating serial pairs per layout compared the candidate with the count-only observer implementation published at `b1954edd9`. Both arms used the default WAL and checked the complete vector readback.

| Median | Inline | Sidecar |
| --- | ---: | ---: |
| Whole-commit allocation (MiB) | 644.5 → 576.5 | 636 → 583.5 |
| Commit latency (ms) | 1,533 → 1,637.5 | 1,536 → 1,622 |
| Sampled RSS growth during commit (MiB) | 70.9 → 51.9 | 67.9 → 117.7 |
| Whole-process peak RSS (MiB) | 2,966.9 → 2,898.2 | 2,691.8 → 3,097.4 |
| Setup peak RSS (MiB) | 2,961.4 → 2,898.2 | 2,684.8 → 3,093.6 |

All 16 runs verified 258 node images and 6,058 chunks and exceeded the 94.66 MiB cap. The sidecar setup peak was already higher before the measured transaction. The within-commit RSS increase and latency regressions also matter. The maintainer accepted the tradeoff. PR #2102 includes this change in `07e4fc408`. The uncached search package passed in 265.024 seconds.

## Reusing unchanged BM25 fields

With the document frequency-map change in both arms, four alternating S28 pairs per encrypted layout compared independently rebuilding every field's frequency array with sharing a previous immutable array. The built-in analyzer checks the current field identity, length, terms and saturated counts before sharing. Field-local spellings bound the amount of old text that a shared entry can retain.

| Median over four runs per arm | Inline baseline → reuse | Sidecar baseline → reuse |
| --- | ---: | ---: |
| Cumulative commit allocation, MiB | 622 → 555 | 588.5 → 548.5 |
| Commit latency, ms | 1,647.5 → 1,667.5 | 1,612.5 → 1,607.5 |
| Sampled RSS growth during commit, MiB | 148.3 → 102.5 | 133.9 → 99.9 |
| Sampled whole-process peak RSS, MiB | 2,889.3 → 2,740.8 | 3,112.9 → 3,025.5 |

All 16 runs verified the vectors and exceeded the 94.66 MiB cumulative allocation limit. The remaining median gap was 460.3 MiB inline and 453.8 MiB sidecar. The indexing microbenchmark allocated 18.6% less when one of eight fields changed, 2.1% more when seven changed, and 5.2% more on fresh documents. The paired trial used lab commit `29a59bae7` with the built-in analyzer. The follow-up correction keeps custom analyzers on their prior storage path. [Experiment record](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7538274507)
