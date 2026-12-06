# Stack-buffer compact grouping — rejected

This candidate is **rejected**; no production change is retained. All old and extended correctness controls passed, but the unlimited-page allocation control regressed by about 22%. This does not establish a benefit for the small-page matrix, which was not benchmarked after the rejection gate fired.

| Workload | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| 4,096 unique vectors,128 dimensions, k=0 (all results), allocated B/query |1,032,077|1,261,448|+22.2%|
| Allocations/query |36|37|+1|
| Single exploratory timing,µs/query |501.689|511.709|+2.0% (host-noisy)|

Baseline source is release06ff26bc7 plus the committed online-HNSW harness5262b83fa. Candidate changes only `groupCandidatesByNode`, applying the previously rejected compact-record patch and adding a local32-record buffer when the initial capacity fits. For wider capacities it still allocates compact records and then full scoring nodes. The large all-results case requires an extra 4,096 ×56-byte staging array:229,376 bytes, matching the observed229,371-byte allocation increase within sampling noise. A stack buffer for small pools does not remove that larger-case cost.

The parent extended the original fixed-shape oracle harness to cover pool32/4,096, unique/duplicate8/all-duplicate/pruned/hidden-member populations, and k0/128/4,096, while retaining the original k10 controls. Both sources passed those contracts. The gate benchmark ran serially, one 1-second sample per source, on this Apple M2 Max with continuing FSEvents activity. The candidate compiler run enabled `-gcflags=github.com/orneryd/nornicdb/pkg/search=-m` for escape diagnostics; this reports compilation decisions and does not disable optimization. No latency improvement, peak-live-memory reduction or full package/race/release pass is claimed for this rejected experiment. Allocation cost, not host-variable timing, is the rejection evidence.

Reproduce by copying the retained harness into `pkg/search/grouping_capacity_experiment_test.go` at baseline5262b83fa, running `go test -p 1 -parallel 1 -tags noui,nolocalllm ./pkg/search -run '^TestGrouping(Capacity|WidePage)ExperimentContracts$' -bench '^BenchmarkGroupingWidePageExperiment$/^pool=4096$/^unique$/^k=0$' -benchmem -count=1 -benchtime=1s -timeout=15m`, applying `rejected-candidate.patch` with `git apply --unidiff-zero`, then rerunning. No further expensive qualification was run after rejection.

DeepSeek job44f7856a05654b098e1e2a5b42d37b47 made the bounded prototype; the parent inspected its exact diff and independently ran the controls. The runtime patch and experimental worktree/branch were removed after preserving text evidence. No corpus, generated executable or archive is retained. The next online-HNSW workloads remain tombstones/churn and concurrent read/write behavior; this result does not exhaust every possible grouping design.
