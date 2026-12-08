# Vector-bearing commit memory qualification

## Scope and result

This work corrects three measured sources of avoidable work: unchanged stored-vector rewrites, an encrypted WAL plaintext join, and repeated growth of full-text removal scratch. Encryption, synchronous commit durability, CDC payload contents and independently mutable notification images remain enabled.

This is not a claim that the original S28 whole-commit allocation limit or the full production S63 memory envelope passes. The original S28 assertion is retained and still fails in the final matched comparison. The final-runtime 36-case S28 comparison is complete; the separate concurrent readback check passed, and a separate sidecar memory follow-up completed.

Frozen release baseline: `5707d7aa06291514f5fdb720c81368d738179062`. Runtime candidate: `ef28f24a654f167154e4661d4203c0a602a919fe`. Later allocation-probe changes affect tests only.

## Causal corrections

- Chunk vectors use five MessagePack bytes per float32 in the stored codec. Comparing their element count with a byte budget missed the production 22 x 2048 shape. One shared predicate now proves when the vectors cannot fit inline; property-only updates preserve existing separate chunk keys.
- The encrypted frame owner assembles a segmented WAL payload inside private ciphertext storage and seals in place. Already contiguous input is sealed directly. Caller input, random nonces, authenticated headers, frame versions, CRC and atomic output are preserved.
- Full-text removal sizes its temporary deduplication map from the largest field vocabulary, a lower bound on the document union. It retains no new persistent scratch and avoids a sum that overallocates when fields overlap.

An attempted sharing of pinned predecessor images was rejected by an existing ownership test and reverted. Notifications continue to receive detached values.

## Final runtime S28 comparison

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
