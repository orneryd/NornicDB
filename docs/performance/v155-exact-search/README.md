# Public exact-search experiment

This follows the [experiment plan](https://chatgpt.com/space/page_14c759b40eb48191b5f4d7de981f6987) after merged PRs #2092/#2094. It measures `Service.VectorQueryNodes` with `Exact=true`, including query admission, complete candidate scoring, selection and hit construction. Profiles identified per-candidate copies in the exact in-memory scoring path. The candidate borrows the index’s immutable published vectors for immediate scoring; the owning vector accessor remains detached. File-backed, restricted and approximate routes retain their existing owners.

The existing canonical vector-service fixture owns service/storage lifecycle. The existing deterministic vector generator supplies independent query/corpus seeds. An independent float64 cosine oracle checks all eight query rankings and scores before timing. The experiment uses in-memory indexed vectors on the canonical test storage fixture, unrestricted, static, cosine, top-10; it does not establish persistent-store I/O, FGAC, HTTP/Bolt, neural reranker, concurrent write or production memory performance.

```sh
go test -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/search \
  -run '^TestExactQueryExperimentReference$' -count=1 -timeout=15m

go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^$' \
  -bench '^BenchmarkExactQueryServiceSerial$' -benchmem -benchtime=500ms -count=4 -timeout=30m
```

Run configurations serially. Corpus sizes are 1024/4096 and dimensions 128/1024. Query groups of 1/8 are **sequential public requests**, not a batch API, fusion or parallel workload. `ns/op`, `B/op` and `allocs/op` cover a group; divide by its size to compare per-query cost. `queries/s` and p50/p95/p99 are per-query. Percentiles use the first 4096 measured calls after correctness warmup and include instrumentation overhead; low sample counts cannot establish production P99. The `latency-samples` metric records sample count; report it and repeats with results.

For a focused profile, select one full subbenchmark and run with `-cpuprofile` and `-memprofile`. Go's benchmark CPU profile also records fixture setup and calibration; inspect the public query call subtree before attributing its costs. Use allocation samples for causal discovery, not exact peak-RSS claims. Generated executables/corpora must be removed after profiling; retain raw text/profile evidence without archives.

No CUDA/Vulkan, persistent encrypted/shared/isolated or production-sized memory result is claimed by this harness. Exact rescoring/reranking and genuine batch comparisons remain separate planned work. Advance a production candidate only after matched baseline/candidate evidence establishes a useful gain and correctness.
