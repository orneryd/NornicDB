# v1.5.5 online HNSW baseline experiments

Additive experiment harness only: no production change, no commit, no push.
The parent owns every serial run, so no test, build or benchmark result is
claimed here.

- [x] Add `pkg/search/v155_online_hnsw_experiment_test.go`: a serial public `Service.Search` matrix over a CPU-built global HNSW graph, reusing the canonical vector-service/storage fixture (`newVectorService`, `indexVectorNodes`, `pointNode`), the canonical seeded vector corpus owner (`benchmarkStorageVector`) and the fixture's own service/engine close.
- [x] Pin the measured configuration per case: `NORNICDB_VECTOR_CPU_BRUTE_MAX_N=0` (no exact-scan fallback at either corpus size), `NORNICDB_HNSW_BUILD_GPU_ENABLED=false` plus `NORNICDB_GPU_BACKEND=cpu`, result cache disabled, live strategy transitions off, BM25 off (`SetIndexFlags(false, true)`), no clustering, no index persistence, ANN quality preset pinned to its documented default.
- [x] Matrix: corpus 5,000 and 10,000 at 128 dimensions; filter all / type 10% / type 1%; `HNSWEf` 50 / 100 / 200; uncapped production completion versus an explicit `MaxCandidateLimit=200`. One benchmark, sequential cells, no concurrency.
- [x] Independent float64 cosine oracle, computed untimed once per corpus and once per filter; 16 seeded queries that are disjoint from the corpus seeds.
- [x] Per cell, report `recall@10` against the oracle, `results/op`, `candidates/op`, `retries/op`, `searches/s`, `ns/op` (exactly one `Search` per iteration, so `ns/op` is the per-request latency) and `B/op` (`ReportAllocs`).
- [x] Assert only page properties that must hold at any budget: `SearchMethod == "vector_hnsw"`, at most `Limit` rows, finite descending scores, unique IDs, and rows the requested type admits. The bounded arm's short pages and lower recall are recorded measurements, not correctness failures.
- [x] Confirm the current owner's beam rule in `pkg/search/vector_pipeline.go`: `HNSWCandidateGen.searchBeam` returns `max(requestedEf, candidateLimit)` when the request carries an `HNSWEf`, and the configured `EfSearch`/`SearchBeamFactor` rule only when it does not. The harness reports the beam a request actually carries rather than assuming a beam-multiplied `ef`.
- [x] Add `TestOnlineHNSWExperimentOracleMatchesPublicPath` on the same fixture (200 vectors, beam at corpus size): the public path must return the oracle's eligible top 10 for an unfiltered request and for a 10%-typed request that has to complete its page from the minority type.
- [ ] Parent: inspect the harness, then run the serial baseline and the CPU/allocation profiles before any optimization is attempted.
- [ ] Parent: record the measured `recall@10`, short pages, candidate counts and retry counts per cell, and state explicitly which cells lose recall or page rows to the candidate cap.
- [ ] Parent: repeat any latency qualification on a quiet host before accepting any timing comparison.

## Scope notes

- `gofmt -e -l pkg/search/v155_online_hnsw_experiment_test.go` in this worktree reports no syntax error and no formatting change. Not executed here: `go test`, `go vet`, `go build` and any benchmark.
- The harness imposes no wall-clock, memory or `b.N` ceiling on the workload; any such budget is the operator's decision, not a fixture constraint.
- `vector_hnsw` is approximate by construction: a returned page is never treated as an exhaustive result set. Verification leads with the measured recall against the independent oracle.
- The corpus, its queries and the filter membership are fixed per corpus, so the numbers are comparable across runs; latency naturally varies with the host. The HNSW level RNG seed and the engine's key-ordered node iteration are fixed, so the graph is rebuilt identically from the same corpus.
- Out of scope here and still separate work: tombstones and churn, concurrent reads/writes during search, clustering/IVF-HNSW, quantization, persistence and restart, and any candidate policy beyond uncapped versus a single 200-candidate cap.

Parent review corrections before execution: use distinct Rare/Rarest labels for 10%/1% admission, use the unrestricted canonical fixture so candidate metrics cannot be silently suppressed, require non-nil metrics, and test every filter against the oracle on a 1,000-node control. No benchmark has run yet.

- [x] Parent: oracle control passes after fixture corrections.
- [x] Parent: serial5k and10k full36-cell baseline passes; CPU/heap profile captured before optimization.
- [x] Test small-stack compact-staging candidate plus wide-page controls; reject for22.2% allocated-byte regression at k0/all results. Retain patch/report and remove prototype worktree/branch.
- [ ] Complete separate tombstone/churn and concurrent read/write workloads.
