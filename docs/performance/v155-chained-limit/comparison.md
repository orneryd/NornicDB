# Stop chained traversal after its admitted-path limit

A seeded chained MATCH with an unordered LIMIT now stops the existing traversal after enough complete qualifying paths. Unlimited,count,ordered top-k and indexed-endpoint queries keep their existing behavior. The canonical prefix/identity/relationship checks and complete returned path values remain in the shared yielding owner.

Public fail-first control on release06ff26bc7e6417839baa604df4c0682ae7f953e5 recorded17 adjacency reads although the first22-leaf branch could satisfy LIMIT 10. The candidate passes the at-most3-read bound,complete leaf payloads,unlimited352-path enumeration and zero-read LIMIT 0; public later filters,ordering,inline/bound endpoints and explicit snapshot controls pass too.

## Paired performance

Apple M2 Max,Go 1.27.4, darwin/arm64,sourcee279912a08c761023feb4ac87123dd42160de57a. Canonical in-memory Badger/namespaced engine,Nornic parser,result cache off. Both binaries use the same benchmark source. The baseline overlays only traversal.go from the immutable release; its binary reproduces the 17-read failure. Explicit synthetic physical IDs pin adjacency/pre-sort input order in both arms; UUID-length IDs use fixed odd-multiplier permutations. No persisted corpus/store is archived.

Four serial1-second-per-cell arms ran candidate/baseline/baseline/candidate. All 40 measured query cells passed the independent full-path/top-k oracle before/after timing. Setup and deep validation are outside reported query allocations; timed iterations check errors/row counts. Each graph contains273 nodes and either272or4,112 edges; sparse/full paths256,dense/full paths4,096. LIMIT returns10complete paths; indexed leaf returns1/16 paths with different semantics.

| Query | Baseline us/request | Candidate us/request | Time delta | Baseline B/request | Candidate B/request | Byte delta |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| sparse/count | 707.876 | 710.961 | +0.44% | 827,314 | 827,314 | -0.00% |
| sparse/full_paths | 759.806 | 754.011 | -0.76% | 896,714 | 896,714 | +0.00% |
| sparse/limited_paths | 428.947 | 123.219 | -71.27% | 468,255 | 80,649 | -82.78% |
| sparse/ordered_top10 | 1014.328 | 963.719 | -4.99% | 1,022,764 | 1,022,764 | -0.00% |
| sparse/indexed_leaf | 85.568 | 83.569 | -2.34% | 28,736 | 28,736 | +0.00% |
| dense/count | 9825.692 | 9511.522 | -3.20% | 13,303,630 | 13,303,652 | +0.00% |
| dense/full_paths | 10500.134 | 10450.469 | -0.47% | 14,447,437 | 14,447,437 | +0.00% |
| dense/limited_paths | 4709.623 | 354.608 | -92.47% | 7,171,420 | 346,764 | -95.16% |
| dense/ordered_top10 | 16018.311 | 16103.923 | +0.53% | 16,384,672 | 16,384,633 | -0.00% |
| dense/indexed_leaf | 163.762 | 164.292 | +0.32% | 117,113 | 117,113 | +0.00% |

Dense LIMIT reduces allocated bytes by95.16% and average time by92.47%; sparse LIMIT reduces bytes82.78% and time71.27% in this cohort. The other short-series timing changes are not claimed as gains. A targeted5-second-per-arm BCCB repeat of dense ordered top-k measured medians15.833 ms baseline and15.790 ms candidate(-0.27%),with overlapping ranges. No top-k slowdown was reproduced on matched deterministic input. Background macOS FSEvents/Spotlight activity remained,so these are workload-specific average measurements,not quiet-host/P99 qualification.

The earlier generated-ID series is retained separately: it showed an apparent6.9% top-k slowdown,while leaving pre-sort input order uncontrolled. That series is not the no-regression acceptance evidence. A preliminary fixed-ID correctness smoke overlapped candidate linking; it is superseded by the saved serial baseline/candidate smokes and is not a timing sample. No test or benchmark was canceled or counted as passed after a timeout.

## Verification

Focused public controls: pass 1.794 s. Six focused race tests: pass 6.483 s,no failures/skips. Full affected Cypher package check passed in896.431s:7,029top-level passes,44top-level skips,zero failures (186,912named passes and55named skips including subtests). The [top-level skip inventory and command](package-verification.json) record the checked source and source locations. Opt-in diagnostic/performance, large-data and live Neo4j-reference workloads remain outside this gate; isolated child entry points may also be exercised through their parent driver. No full release verification,portal/browser check,other hardware backend or restricted/server-transport qualification is claimed. Local duplicate checker omitted as requested; CI analysis remains intact. See[bounded review and resolved leads](review.md).

## Reproduction

Compile the current search-free Cypher test binary with `go test -c -tags noui,nolocalllm ./pkg/cypher -o /tmp/candidate.test`. For baseline,use `git show 06ff26bc7e6417839baa604df4c0682ae7f953e5:pkg/cypher/traversal.go` and a Go overlay mapping the checkout's traversal.go to that file; compile with identical flags. The benchmark command is `-test.run=^$ -test.bench=^BenchmarkV155ExpansionMatrix$ -test.benchmem -test.benchtime=1s -test.count=1 -test.timeout=20m`. The longer control uses `-test.bench=^BenchmarkV155ExpansionMatrix$/dense$/ordered_top10$ -test.benchtime=5s`. Execute each process to completion before the next. Raw logs and source/binary hashes are adjacent; executables are task-owned temporary artifacts,not release assets.


## Matched CPU/allocation profiles

Both fixed-ID dense LIMIT profiles passed. Baseline ran1,274measured requests at4.904ms/request and7,171,526B/request; candidate ran16,570at0.354ms/request and346,771B/request. Raw process allocated-space totals are not compared as per-request memory: the faster candidate executes many more operations in the same5-second window, and setup/calibration/background work is also profiled. Normalized benchmark allocations establish the reduction.

The baseline allocating join closure is22.82% flat in the sampled allocated-space profile, with findPaths74.51% cumulative. After early termination it is absent from the top20 allocation owners; remaining costs concentrate in required node/edge ownership and endpoint reads. CPU/allocation top tables and raw profile run outputs are adjacent. Raw pprof evidence is retained locally; generated executables are removed after validation.


Documentation package checks pass40/40 with no skips after generating the source graph/pages and setting VERIFY_BASE=origin/release/v1.5.5, using Node24.15.0. The initial direct npm test invocation failed because generated inputs were absent and the default docs-maintenance scope was inappropriate for this release-targeted product PR; preparation plus the actual base resolved those failures without changing assertions. Portal rendering/browser checks remain unexecuted.
