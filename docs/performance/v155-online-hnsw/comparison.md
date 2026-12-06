# Online HNSW: filtered public-search baseline

This stage measures existing release behavior; **no production optimization is included**. Both serial matrices and the independent-oracle control passed. The selective CPU/heap profile identifies candidate grouping as the largest query-path allocation owner; further candidates require matched controls before acceptance.

## Workload and limits

Release base `06ff26bc7e6417839baa604df4c0682ae7f953e5`, Apple M2 Max/darwin-arm64, Go 1.27.4. Random seeded 128-dimensional corpus, 5,000 or10,000 nodes, 16 independently seeded queries, one named vector per node. CPU-built HNSW fast preset: M=16, efConstruction=100, configured efSearch=50. Request ef=50/100/200 is swept explicitly; actual beam widens to hold the candidate pool, so requested ef is not a fixed upper bound on every retry.

Each case uses public `Service.Search`, cache off, BM25 off, no clustering/persistence/live strategy transitions. Type filters select all/10%/1% of the corpus. The uncapped arm permits ordinary completion; the 200-candidate arm is explicitly bounded. The similarity floor is-1 to measure open-page ANN retrieval, rather than the production default threshold. These are query type filters, not FGAC authorization checks; no data-isolation conclusion is inferred. This is a controlled configuration, not an operator recommendation. Setup/oracle/build are untimed. Every query checks HNSW path identity, finite ordered scores, eligibility, uniqueness and row limit. An independent float64 cosine oracle measures eligible top10 membership. Recall is measured over the 16-query warmup; timed requests rotate the same queries and report returned rows, raw candidates and retries.

All experiment processes ran serially. Continuing FSEvents activity was observed around 86% CPU / 18 GiB RSS on this 32-GiB host. Latencies are exploratory, not quiet-host acceptance, P99 or cross-system guarantees. Allocated bytes are per-request allocation traffic, not peak/live heap. There is one timing sample per matrix cell; no before/after speedup is claimed.

## Selected comparisons (requested ef100)

| Nodes | Filter | Cap | µs/request | KiB/request | Recall@10 | Returned rows | Raw candidates | Retries |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 5000 | all | uncapped | 124.5 | 23.0 | 0.8938 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 200 | 126.2 | 23.0 | 0.8938 | 10.00 | 30.0 | 0.00 |
| 5000 | type10pct | uncapped | 794.1 | 189.7 | 0.9750 | 10.00 | 274.9 | 3.25 |
| 5000 | type10pct | 200 | 711.7 | 152.3 | 0.9375 | 10.00 | 200.0 | 3.00 |
| 5000 | type1pct | uncapped | 877.9 | 167.9 | 1.0000 | 10.00 | 50.0 | 4.00 |
| 5000 | type1pct | 200 | 701.7 | 146.7 | 0.1938 | 1.94 | 200.0 | 3.00 |
| 10000 | all | uncapped | 142.4 | 23.0 | 0.8438 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 200 | 138.4 | 23.0 | 0.8438 | 10.00 | 30.0 | 0.00 |
| 10000 | type10pct | uncapped | 1023.6 | 260.4 | 0.9125 | 10.00 | 499.6 | 3.38 |
| 10000 | type10pct | 200 | 735.3 | 152.3 | 0.8563 | 10.00 | 200.0 | 3.00 |
| 10000 | type1pct | uncapped | 1063.5 | 182.7 | 1.0000 | 10.00 | 100.0 | 4.00 |
| 10000 | type1pct | 200 | 766.7 | 147.0 | 0.2687 | 2.69 | 200.0 | 3.00 |

The one-percent uncapped cases return ten rows with recall1.0 in this cohort. The200-candidate cap returns shorter pages and lower recall. This is not an equivalent-quality performance alternative. At10,000 nodes some unfiltered/10% uncapped ANN cases still have recall below 1.0; a filled page does not prove exhaustive coverage.

## Full matrix

| Nodes | Filter | Ef | Cap | µs/request | B/request | Recall@10 | Rows | Raw candidates | Retries |
| ---: | --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 5000 | all | 50 | uncapped | 76.2 | 22110 | 0.7500 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 50 | 200 | 76.3 | 22109 | 0.7500 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 100 | uncapped | 124.5 | 23516 | 0.8938 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 100 | 200 | 126.2 | 23524 | 0.8938 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 200 | uncapped | 213.6 | 25690 | 0.9750 | 10.00 | 30.0 | 0.00 |
| 5000 | all | 200 | 200 | 225.0 | 25698 | 0.9750 | 10.00 | 30.0 | 0.00 |
| 5000 | type10pct | 50 | uncapped | 704.8 | 191723 | 0.9750 | 10.00 | 274.9 | 3.25 |
| 5000 | type10pct | 50 | 200 | 614.4 | 153419 | 0.9375 | 10.00 | 200.0 | 3.00 |
| 5000 | type10pct | 100 | uncapped | 794.1 | 194278 | 0.9750 | 10.00 | 274.9 | 3.25 |
| 5000 | type10pct | 100 | 200 | 711.7 | 155991 | 0.9375 | 10.00 | 200.0 | 3.00 |
| 5000 | type10pct | 200 | uncapped | 1039.9 | 200475 | 0.9750 | 10.00 | 274.9 | 3.25 |
| 5000 | type10pct | 200 | 200 | 949.6 | 162138 | 0.9375 | 10.00 | 200.0 | 3.00 |
| 5000 | type1pct | 50 | uncapped | 776.7 | 169374 | 1.0000 | 10.00 | 50.0 | 4.00 |
| 5000 | type1pct | 50 | 200 | 610.2 | 147595 | 0.1938 | 1.94 | 200.0 | 3.00 |
| 5000 | type1pct | 100 | uncapped | 877.9 | 171947 | 1.0000 | 10.00 | 50.0 | 4.00 |
| 5000 | type1pct | 100 | 200 | 701.7 | 150186 | 0.1938 | 1.94 | 200.0 | 3.00 |
| 5000 | type1pct | 200 | uncapped | 1109.0 | 178063 | 1.0000 | 10.00 | 50.0 | 4.00 |
| 5000 | type1pct | 200 | 200 | 896.1 | 156334 | 0.1938 | 1.94 | 200.0 | 3.00 |
| 10000 | all | 50 | uncapped | 87.4 | 22111 | 0.6438 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 50 | 200 | 84.1 | 22107 | 0.6438 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 100 | uncapped | 142.4 | 23520 | 0.8438 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 100 | 200 | 138.4 | 23525 | 0.8438 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 200 | uncapped | 243.2 | 25698 | 0.9437 | 10.00 | 30.0 | 0.00 |
| 10000 | all | 200 | 200 | 242.1 | 25705 | 0.9437 | 10.00 | 30.0 | 0.00 |
| 10000 | type10pct | 50 | uncapped | 930.3 | 263983 | 0.9125 | 10.00 | 499.2 | 3.37 |
| 10000 | type10pct | 50 | 200 | 691.9 | 153392 | 0.8563 | 10.00 | 200.0 | 3.00 |
| 10000 | type10pct | 100 | uncapped | 1023.6 | 266611 | 0.9125 | 10.00 | 499.6 | 3.38 |
| 10000 | type10pct | 100 | 200 | 735.3 | 155981 | 0.8563 | 10.00 | 200.0 | 3.00 |
| 10000 | type10pct | 200 | uncapped | 1341.6 | 272716 | 0.9125 | 10.00 | 499.4 | 3.37 |
| 10000 | type10pct | 200 | 200 | 1093.4 | 162195 | 0.8563 | 10.00 | 200.0 | 3.00 |
| 10000 | type1pct | 50 | uncapped | 1053.5 | 184533 | 1.0000 | 10.00 | 100.0 | 4.00 |
| 10000 | type1pct | 50 | 200 | 628.7 | 148036 | 0.2687 | 2.69 | 200.0 | 3.00 |
| 10000 | type1pct | 100 | uncapped | 1063.5 | 187104 | 1.0000 | 10.00 | 100.0 | 4.00 |
| 10000 | type1pct | 100 | 200 | 766.7 | 150560 | 0.2687 | 2.69 | 200.0 | 3.00 |
| 10000 | type1pct | 200 | uncapped | 1376.8 | 193197 | 1.0000 | 10.00 | 100.0 | 4.00 |
| 10000 | type1pct | 200 | 200 | 1009.5 | 156743 | 0.2687 | 2.69 | 200.0 | 3.00 |

## Profile and next hypothesis

The5,000-node,1% filter, ef50, uncapped profile attributes the largest query-path allocation to `groupCandidatesByNode` (~288MB across sampled calls). CPU samples include HNSW neighbor relaxation, heaps, type admission and shared-kernel calls. Profile tables are filtered by the precise `(*Service).Search` frame; setup/build allocations are excluded from displayed owners, while pprof percentages still use its whole-profile denominator. This does not establish that one slice accounts for the whole function allocation.

The earlier compact-record grouping experiment is already rejected because pruned and small hidden-member cases allocated more. The next separate hypothesis is to keep a small compact staging buffer on the stack while growing larger cases normally, then allocate full scoring nodes once. That must be checked against the earlier unique/duplicate/pruned/hidden-member matrix as well as this public search matrix; any accepted overhead needs a measured benefit and the maintainer’s stated tradeoff. No runtime candidate is accepted by this baseline report.

## Reproduction and verification

Harness: `pkg/search/v155_online_hnsw_experiment_test.go`. Its1,000-node wide-beam control checks every filter against the independent oracle; success in this fixture is not a claim that arbitrary ANN graphs are exhaustive. Before measurement, parent review corrected the1% label, selected the unrestricted canonical fixture so metrics remain visible, supplied required namespace-prefixed storage IDs, and disabled cache explicitly. The initial fixture-prefix failure is not a product defect.

Run each corpus separately with `go test -p 1 -parallel 1 -tags noui,nolocalllm ./pkg/search -run ^TestOnlineHNSWExperimentOracleMatchesPublicPath$ -bench ^BenchmarkOnlineHNSWServiceSearch$/^nodes=5000$ -benchmem -count=1 -benchtime=1s -timeout=30m` (substitute10000 for the second invocation). Profile only the selective cell with `-run ^$ -bench ^BenchmarkOnlineHNSWServiceSearch$/^nodes=5000$/^filter=type1pct$/^ef=50$/^candidates=uncapped$ -benchtime=3s -cpuprofile=... -memprofile=...`. The plain matrices passed in 26.406s / 27.986s; the profile run passed in 5.493s. Raw samples, metrics and profile tops are retained. No fresh full package/race/release pass is claimed for this additive harness yet. Tombstones/churn and concurrent read/write experiments remain separate, pending workloads.

Follow-up: the [small stack-buffer grouping prototype](../v155-grouping-stack/comparison.md) was tested and rejected: requesting all 4,096 unique results added229,371 allocated bytes/query (about 22.2%), matching its extra compact record array. Correctness controls passed, but no runtime change was retained. Tombstone/churn and concurrent read/write experiments are next.
