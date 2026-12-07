# Vector-bearing commit memory qualification

## Scope and result

This work corrects three measured sources of avoidable work: unchanged stored-vector rewrites, an encrypted WAL plaintext join, and repeated growth of full-text removal scratch. Encryption, synchronous commit durability, CDC payload contents and independently mutable notification images remain enabled.

This is not a claim that the original S28 whole-commit allocation limit or the full production S63 memory envelope passes. The original S28 assertion is retained and still fails in the initial matched comparison. Final-head workload measurements are in progress.

Frozen release baseline: `5707d7aa06291514f5fdb720c81368d738179062`. Runtime candidate: `ef28f24a654f167154e4661d4203c0a602a919fe`. Later allocation-probe changes affect tests only.

## Causal corrections

- Chunk vectors use five MessagePack bytes per float32 in the stored codec. Comparing their element count with a byte budget missed the production 22 x 2048 shape. One shared predicate now proves when the vectors cannot fit inline; property-only updates preserve existing separate chunk keys.
- The encrypted frame owner assembles a segmented WAL payload inside private ciphertext storage and seals in place. Already contiguous input is sealed directly. Caller input, random nonces, authenticated headers, frame versions, CRC and atomic output are preserved.
- Full-text removal sizes its temporary deduplication map from the largest field vocabulary, a lower bound on the document union. It retains no new persistent scratch and avoids a sum that overallocates when fields overlap.

An attempted sharing of pinned predecessor images was rejected by an existing ownership test and reverted. Notifications continue to receive detached values.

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

Focused race checks passed for encrypted WAL bounds/authentication/recovery, carried-chunk commit/reopen/concurrent updates and full-text field provenance/removal. The allocation probe also requires a child completion marker, preventing a renamed or unmatched test from passing without measuring. Final-head macro comparisons are pending. Full release verification and full production-scale S63 qualification have not run for this change. CI duplicate checking is pending; local graph tooling was unavailable, so reuse review was based on the actual callers and existing canonical owners.

## Reproduction commands

Run under the mesh host slot, with no concurrent compile/test/benchmark process. For the committed S28 fixture, run each size and layout in a fresh test process, three repetitions per arm, alternating baseline/current order. Both arms use the same fixture and the release baseline runtime files are overlaid for the baseline; a historical test binary with a different fixture is not an equivalent comparison.

```sh
GOMAXPROCS=4 CS_RUN=1 CS_SIZES=258 HS_MEMLIMIT=19327352832 CS_PROFILE=1 NORNICDB_EMBEDDING_PROPERTIES_INCLUDE=view_text,search_text go test -tags noui,nolocalllm ./pkg/server -run '^TestCommitSpike$' -count=1 -timeout=30m -v
```

Repeat with CS_SIZES=86 and 172, and VECTOR_LAYOUT=sidecar for worker sidecar loading. CS_PROFILE_DIR selects the temporary profile destination. The 258-source command retains the original failing whole-commit assertion.

Leaf benchmark selectors are BenchmarkEncryptedWALLayoutWrite, BenchmarkEncryptedWALContiguousWrite and BenchmarkFulltextFieldRemoval. Collect CPU profiles during benchmark runs; use the same iteration count and fixture in both arms. The S63 source was recovered from Plane N152-597 comment 2dd8bc8f-ec24-49e0-8444-3481519bf6b9. It is the original TestCarriedVectorWorkload with CV_RUN=1, CV_SCALES=0.03125 and CV_MEMLIMIT=19327352832, not the older repository HS2 fixture. Source and overlay hashes are recorded with the measurements.
