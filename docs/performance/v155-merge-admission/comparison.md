# Phase 4: fixed-population MERGE baselines

No runtime optimization is proposed. This report separates transaction-control cost from autocommit matching and updates. Measurements use Apple M2 Max, Go 1.27.4 darwin/arm64, source 723add8753b69587bf73abf2bc1f2f9572373758 on release 06ff26bc7e6417839baa604df4c0682ae7f953e5 plus additive experiment harnesses. All experiments run serially; sessions within a deliberately concurrent cell are part of that one workload. macOS media analysis/FSEvents background CPU activity remains, so timings are exploratory, not quiet-host/P99 qualification.

## Existing transaction family

`BenchmarkMergeAdmissionFamily` ran twice at 2 s/cell, 16 shapes, passed in 103.274 s. Its explicit BEGIN/MERGE/ROLLBACK calls include transaction setup/undo and do not isolate statement-only cost. Median scalar-node match/create: 43.610/61.609 us, 14,775/23,062 B/op. Two-hop create/rollback: 106.417 us and 42,104 B/op. These existing cells check errors but do not independently assert rollback completeness or result identity; they are exploratory references, not the correctness proof for the new matrix. Unbounded-create cells in BenchmarkMergeUniqueKey were not run.

## Asserted autocommit matrix

The additive `BenchmarkV155MergeFixedMatrix` reuses canonical newTestMemoryEngine (in-memory Badger), namespaced engine, executor and UNIQUE admission. It seeds exactly 1,000 distinct keys. Dimensions: 16/256-byte string keys; 1/100 keys per request; rotating matches, repeated hot matches, four-session shared-hot matches, four-session contended updates. Hot batch100 means the same set of 100 distinct keys, not 100 copies of one key. Width refers to encoded string length, not composite-key arity. There is no result cache; request maps/slices and executor warmup are outside timing.

Each request checks exact ordered returned keys and shape. Joined workers report errors to the parent, never Fatal from a worker. Before/after snapshots require the exact 1,000 unique keys and exact per-node counters, including untimed warmup increments. Result checks are inside ns/op; final population/counter scans are outside. Four-session ns/op is aggregate elapsed time per completed request, not individual request latency. Allocation counts are aggregate per request. No network, disk IO, create/miss, composite arity, Zipf skew or flat-heap guarantee is established here.

All 16 controls passed at 40 operations/cell (2.864 s). All four contended-update cells passed with -race at 40 operations/cell (9.070 s). The earlier 12-cell match-only 1x smoke is retained separately and is not a contention measurement. Full package/release verification is not claimed for this additive research branch.

Three fresh serial repetitions of every cell passed in 73.382 s. The table reports per-request medians and ranges; batch100 performs 100 keys per request. This is a baseline across workload shapes, not a before/after optimization comparison.

| Configuration | Median us/request | Range us/request | Median B/request | Median allocations/request |
| --- | ---: | ---: | ---: | ---: |
| bytes16/batch1/rotating | 47.963 | 46.999–49.979 | 17,009 | 177 |
| bytes16/batch1/hot | 46.927 | 46.344–48.965 | 16,952 | 176 |
| bytes16/batch1/shared_hot | 13.052 | 13.051–13.294 | 16,951 | 176 |
| bytes16/batch1/contended_update | 138.566 | 136.983–140.323 | 106,993 | 1,021 |
| bytes16/batch100/rotating | 1049.127 | 1029.337–1118.403 | 647,895 | 6,853 |
| bytes16/batch100/hot | 1037.861 | 1021.392–1039.056 | 646,796 | 6,834 |
| bytes16/batch100/shared_hot | 365.678 | 335.876–383.548 | 646,790 | 6,834 |
| bytes16/batch100/contended_update | 4198.865 | 3999.655–4214.625 | 2,579,960 | 27,895 |
| bytes256/batch1/rotating | 49.557 | 46.261–49.855 | 17,284 | 177 |
| bytes256/batch1/hot | 46.383 | 46.342–46.760 | 17,208 | 176 |
| bytes256/batch1/shared_hot | 13.034 | 12.889–13.266 | 17,207 | 176 |
| bytes256/batch1/contended_update | 145.447 | 145.255–150.325 | 109,743 | 1,023 |
| bytes256/batch100/rotating | 1087.618 | 1051.740–1093.814 | 673,913 | 6,854 |
| bytes256/batch100/hot | 1076.964 | 1060.393–1091.815 | 672,397 | 6,834 |
| bytes256/batch100/shared_hot | 346.096 | 334.548–357.524 | 672,388 | 6,834 |
| bytes256/batch100/contended_update | 3948.778 | 3945.369–3990.517 | 3,255,116 | 28,156 |

## Profile and next target

The 256-byte/batch100/four-session update profile passed (8.546 s; measured sample4.224 ms/request,3.307 MB/request). The CPU profile contains6.79 sampled CPU seconds over6.75 seconds. Flat samples are dominated by runtime pthread_cond_signal (51.84%); this does not establish that a particular application lock should be removed. The current-profile public Execute stack accounts for24.89% cumulative CPU and PublishCommit13.11%. Allocation/commit work is the next causal unit to investigate.

The sampled allocation profile totals4.99 GiB across the entire process, including setup/calibration/background work; it is allocated bytes, not live heap. ownedEntries accounts for6.75% flat, Badger arena allocation6.52%, SafeCopy6.33%, and Badger Get12.20% cumulative. UpdateGraphNode is19.02% cumulative and copyNodeWithoutEmbeddings10.00%. These cumulative shares overlap and must not be added. Parent located the canonical ownership-copy functions in storage/property_ownership.go and transaction.go. Retained mutable node/property ownership is required; removing a copy without proving the ownership boundary would invalidate earlier reliability fixes. No such change is authorized by a profile alone.

Next: trace commit publication and repeated property/constraint materialization on this exact workload; compare a bounded canonical-owner candidate only after identifying avoidable work. Separate create/miss and composite-key controls remain required before completing phase4. No optimization or new product PR is accepted by these baseline results. CPU/allocation top tables and raw run outputs are adjacent; raw pprof evidence remains task-owned locally, while the profiling executable is removed.

## Commands / reuse review

```
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkMergeAdmissionFamily$' -benchmem -benchtime=2s -count=2 -timeout=30m
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155MergeFixedMatrix$' -benchmem -benchtime=40x -count=1 -timeout=15m
go test -race -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155MergeFixedMatrix/.*/.*/contended_update$' -benchtime=40x -count=1 -timeout=20m
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155MergeFixedMatrix$' -benchmem -benchtime=1s -count=3 -timeout=20m
```

Parent inspected existing concurrent_merge_unique_key_test.go for per-session/shared-store ownership, merge.go prepareMergeKeys, storage merge_key_prepare.go and schema_unique_values.go. The benchmark calls these canonical public executor paths; it adds no alternate MERGE/admission implementation. DeepSeek read-only job 58c016aacf764891a86bced0935b596b examined the two existing benchmarks and suggested controls. Parent rejected its unverified concurrency-error assumptions and avoided subtracting unrelated timings. Its graph retrieval failed DNS/init; only the named benchmark sources were available to that worker. Local duplicate checker omitted per operator instruction; no clean verdict claimed.

Profile command: the same go test invocation restricted to `BenchmarkV155MergeFixedMatrix/bytes256/batch100/contended_update`, with `-benchtime=5s -count=1 -cpuprofile=/tmp/v155-merge.cpu.pprof -memprofile=/tmp/v155-merge.mem.pprof -o /tmp/v155-merge-profile.test`. `go tool pprof -top` and `-alloc_space -top` produce the adjacent text tables.

## Expanded qualification

[Current40-cell tuple/create comparison](tuple-and-create.md) now adds composite key arity and asserted create/rollback controls, with fresh scalar repeats and focused race checks. [Copy-owner investigation](copy-owner-review.md) found no demonstrated redundant copy to remove safely; runtime ownership behavior remains unchanged.
