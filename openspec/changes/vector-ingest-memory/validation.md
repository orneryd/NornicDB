# Memory used by a Qdrant-compatible collection

For the full PR and fresh release control, see [the combined results](#indexed-comparison).

## Scope

Compared NornicDB v1.5.5 (also the v1.5.6 release head at d6ff8296c)
with upstream Qdrant 1.20.4 (f3b7a4fb) and the local fix. This is a
reproduction of memory pressure on a similar workload. The original server
configuration, embedding model, chunking, tenant count and query trace were
unavailable. These results do not establish a production capacity limit.

## Method

- Apple M2 Max, 32 GiB. Serial fresh Linux ARM64 Docker containers, each
  limited to 4 CPUs and 6 GiB. Same container filesystem and external gRPC
  client. The Mac also ran other development jobs. Timings are indicative.
- Qdrant used the official Linux musl binary with default collection settings
  and telemetry off. NornicDB used Go 1.27.4, CGO disabled, build tags
  `noui,nolocalllm`, GOMAXPROCS=4, a fresh persistent store, no local model,
  no automatic link prediction or decay. The gRPC port was exposed only on
  loopback for the isolated, unauthenticated test. No graph queries.
- Use the [EnterpriseRAG-Bench v1.0.0 archives](https://github.com/onyx-dot-app/EnterpriseRAG-Bench/releases/tag/v1.0.0).
  Interleave entries in archive order from slice 0001 of Confluence, GitHub,
  Gmail and Slack, 5,000 each. Payload fields are source, doc (path before
  the double underscore) and text (first 2,048 Unicode characters).
- Insert IDs 1 through 20,000 into one cosine collection in batches of 125,
  with wait enabled. Generate each 768-dimensional vector with Go math/rand
  seeded by the ID, drawing NormFloat64 values converted to float32, then
  L2 normalize. This gives 58.6 MiB of raw vector values. The vectors are
  synthetic. This measures memory and self-retrieval, not semantic recall.
- Count exactly after ingest, wait eight seconds, count again, then issue
  150 top-10 queries with payloads using vectors for ID 1 + (199j mod 20000),
  j from 0 through 149. Follow with eight exact counts and eight successive
  scrolls of 20 points with payloads and no vectors. Validate counts, page
  sizes, offsets and payload presence. Each run returned all 150 expected
  top-1 IDs. This read sequence was selected to exercise common client calls.
- Sample PID 1 from /proc every 100 ms. Read VmHWM for peak and VmRSS after
  20 seconds of idle time, before requesting any forced GC. Collect Go CPU
  profiles during ingest. Use heap profiles collected after idle with gc=1
  for sampled live heap and cumulative allocation by call path. Go heap
  numbers exclude file mappings and cannot be compared directly to RSS.

## Initial load and reads

NornicDB served these queries with CPU exact search during HNSW construction.
Idle here means the client stopped sending requests. The server was still
indexing. Each line represents one fresh process, with memory in MiB.

| Server | Peak RSS | RSS after 20 s | Live Go heap | 8 counts, ms | 8 pages, ms | Query p95, ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Qdrant A | 798 | 330 | — | 19.4 | 17.5 | 3.8 |
| Qdrant B | 778 | 322 | — | 19.4 | 13.6 | 5.9 |
| Release A | 1,547 | 1,547 | 624 | 3,064 | 2,321 | 47.3 |
| Release B | 1,495 | 1,495 | 589 | 3,232 | 2,452 | 44.0 |
| Fixed A | 1,267 | 1,157 | 510 | 6.8 | 11.2 | 41.2 |
| Fixed B | 1,283 | 1,118 | 480 | 7.0 | 11.5 | 42.7 |
| Release, BM25 off | 1,055 | 1,055 | 357 | 3,091 | 2,489 | 46.4 |
| Fixed, BM25 off | 1,078 | 900 | 288 | 5.0 | 11.4 | 44.1 |

The mean 20-second RSS ratio fell from 4.66× to 3.49× Qdrant. Default peak
fell 16% and 20-second RSS fell 25%. The single pair with BM25 disabled had a
23 MiB higher peak and a 155 MiB lower 20-second RSS after the change.
Disabling BM25 explicitly with `NORNICDB_SEARCH_BM25_ENABLED=false` trades
away lexical retrieval. The fix leaves it enabled by default.

### Allocation and retention evidence

- Ten exact counts and eight scrolls accounted for 2,906 and 2,890 MiB
  of sampled cumulative allocation before, 8.5 and 3.5 MiB after. These
  totals cover all calls, including the two counts surrounding load.
  Counting materialized the population, and scrolling sorted it for every
  page. The fix reads the scoped count only when supported and visible.
  Other counts and filter selectors scan authorized fields. Page selection
  retains bounded candidates and merges pending writes even when an ordered
  disk scan stops early. Deep offsets and filters can still require a long
  scan. Remote backends may still materialize their internal read.
- The stripped decoder previously reconstructed inline named vectors just
  to discard them. It now validates their canonical representation without
  allocating slices. Other encodings still use the normal reader.
- The 150 query calls accounted for 141–142 MiB before and 46–47 MiB
  after. Exact search created fresh 2,048-entry descriptor arrays per
  chunk. Workers now clear and return them to a process-wide pool capped
  at 16 arrays. On macOS, four workers and 30 iterations of
  `BenchmarkVectorIndexSearch` (50,000 × 1,024, top 200) gave
  2,081,302 and 2,081,288 B/op before, 33,203 and 33,284 B/op after.
  Paired order was original, fixed, fixed, original. Times were 8.41,
  5.97, 6.32 and 6.54 ms/op respectively. Setup and background load vary.
- A shared BM25 vocabulary term could keep the entire originating field
  alive after deletion. New vocabulary keys own their spelling. In the
  first fixed profile about 99 MiB still belonged directly to per-field
  term frequencies used for access-aware scoring, 42 MiB to postings,
  83 MiB to Badger skiplist arenas and 58 MiB to the vector index. These
  are distinct flat samples. Allocation profiles are estimates. Resident
  memory also includes allocator slack, code and mapped files.

## After background index construction

On separate fresh processes repeat the same load, queries, counts and pages.
Wait for NornicDB to log HNSW creation with 20,000 vectors (fast preset,
M=16, efConstruction=100, efSearch=50), then wait five more seconds.
Give Qdrant 130 seconds after its first reads. Repeat the query and scan
phases, then sample after another 20 seconds. NornicDB ran in alternating
order, fixed then release, release then fixed. Peak covers the entire process
through that measurement. The two NornicDB pairs and single Qdrant control
are a small sample and timings include host contention.

| Server | Peak RSS MiB | Idle RSS MiB | Live Go MiB | 8 counts, ms | 8 pages, ms | Query p95, ms | Self-match at 1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Qdrant | 796 | 321 | — | 15.1 | 8.3 | 5.46 | 150/150 |
| Release A | 1,578 | 1,578 | 656 | 2,312 | 2,278 | 2.73 | 150/150 |
| Release B | 1,593 | 1,534 | 621 | 2,741 | 2,673 | 5.63 | 149/150 |
| Fixed A | 1,107 | 1,085 | 496 | 8.5 | 12.8 | 3.02 | 149/150 |
| Fixed B | 1,213 | 1,030 | 508 | 16.1 | 12.4 | 2.67 | 147/150 |

Mean idle RSS fell from 1,556 to 1,057 MiB (32%), peak RSS from 1,585 to
1,160 MiB (27%) and sampled live heap from 639 to 502 MiB (21%). The
Qdrant control used 321 MiB idle. The difference in memory is reduced
but remains material. HNSW construction accounted for about 20 MiB of
retained heap in fixed A. The large gap between heap and RSS also includes
about 151 MiB of resident file pages and runtime-managed memory.

The approximate runs missed one self-match on the original build and four
on the fixed build. In pair B a final forced-exact pass on both stores
returned all 150 expected first hits. The exact control ran after the
memory measurements. Both builds use the same HNSW construction and
search algorithms. In `hnswOrderedVectorIndexPairs`, 473 lexical seeds
were prioritized and the other vectors followed Go map iteration order.
These graphs were built independently. The sample cannot establish
approximate recall parity or attribute the difference to the patch.

## First fix verification

All three affected packages passed on macOS with Go 1.27.4. The local
checkout lacked the native llama library, so these checks used the
headless build tags. The package run recorded 5,395 passing top-level
tests and 22 top-level skips, including device-dependent tests, optional
fixtures, retired paths and subprocess helpers. Focused race checks also
passed. The full release verifier was outside this check. The local
duplicate service returned an analysis error, so no automated duplicate
verdict is available.

```sh
GOMAXPROCS=4 GOMEMLIMIT=3GiB go test -tags 'noui,nolocalllm' -count=1 -timeout=35m -p 1 ./pkg/qdrantgrpc ./pkg/search ./pkg/storage -v
GOMAXPROCS=4 GOMEMLIMIT=3GiB go test -tags 'noui,nolocalllm' -race -count=1 -timeout=20m -p 1 ./pkg/storage ./pkg/qdrantgrpc ./pkg/search -run '^Test(StrippedScan|OrderedPrefix|QueryNodeScan|PointScan|QdrantGRPCFineGrainedPointOperationsAreScoped|PointsService_Scroll|CollectionStore_PointCount|VectorIndexSearchExactTopK|VectorScanChunk|TermKeyDoes)'
```

## Shared index and read-cache changes

The earlier tables label the scan and vector-buffer changes at `8f3678302`
as "Fixed". The following comparison includes the additional changes in
this PR. The branch base remained `d6ff8296c`. The reconstructed text
fixture had the same SHA-256 as the first comparison
(`6ac8e4411242a9e0bb58229f48673c9b5c91c11b01d1ce6c004ff58c9a12e792`).

### Why memory stayed high after fixing scans

- **Full-text index.** With lexical search enabled, a profile of the first
  fix attributed 103.5 MiB of live heap directly to `fieldTermFrequencies`.
  One distinct spelling took a 24-byte Go entry in addition to its text.
  Fields with 8–65,535 terms and at most 65,535 spelling bytes can now use
  one spelling string plus four bytes per term for the end offset and
  frequency. Small fields and oversized inputs still work. Restricted
  searches look up individual terms directly. Checkpoints still contain
  the same MessagePack arrays. The field itself remains 48 bytes on arm64.
- **Two cache admissions.** With BM25 off, the first fix retained about
  44 MiB under `cacheStoreCommittedNode` in one sample. Named vectors
  were copied into the read cache on bulk creation. Suppressing only that
  fill moved about 37 MiB to the search refresh call stack in an intermediate
  server run with BM25 on. The refresh legitimately needs to read the
  current committed value, which may have changed since the request.
  It now reuses hits without admitting misses during bulk upsert. The first
  ordinary read can still populate the cache. That lookup can cost an
  additional storage read. Full and partial cache invalidation still runs.
- **Comparability.** Lexical search stays enabled by default. Qdrant was
  given dense vectors and payloads without a separate text index. The
  lexical-off control is closer to a dense-only application. Neither server
  ran graph traversals. Memory includes their different runtimes, indexes,
  storage buffers, allocator slack and mapped file pages. Go allocation
  totals are not a measure of simultaneous RAM use.

### Indexed comparison

All runs used the method above. Times include load from other development
processes on the Mac. The initial fix ran first, followed by the combined
fix, the initial fix again and the combined fix again, with other controls
between some runs. Each server ran alone. Load time covers the client
loop including vector generation and inserts. Peak and idle are measured
before diagnostic GC or the last forced-exact control.

| Server | Peak RSS MiB | Idle RSS MiB | Live Go MiB | Load s | Indexed query p95 ms | Indexed top-1 | Exact top-1 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Qdrant 1.20.4 | 789.3 | 335.2 | — | 2.01 | 11.92 | 150/150 | 150/150 |
| Release v1.5.5 | 1587.2 | 1587.2 | 614.2 | 6.80 | 3.124 | 149/150 | 150/150 |
| First fix A | 1269.7 | 1059.8 | 496.7 | 6.57 | 2.784 | 150/150 | 150/150 |
| First fix B | 1314.8 | 1092.2 | 509.1 | 7.08 | 7.237 | 150/150 | 150/150 |
| Combined A | 1023.1 | 842.8 | 404.6 | 8.93 | 3.43 | 150/150 | 150/150 |
| Combined B | 1043.0 | 808.8 | 388.7 | 7.58 | 2.702 | 149/150 | 150/150 |
| First fix, dense only | 826.0 | 650.2 | 296.1 | 4.25 | 2.795 | 150/150 | 150/150 |
| Combined, dense only | 889.8 | 560.7 | 253.1 | 4.83 | 2.905 | 150/150 | 150/150 |
| Combined, dense only, GC 50 | 565.5 | 486.0 | 250.6 | 4.65 | 2.736 | 149/150 | 150/150 |
| Combined, GC 50 | 724.4 | 724.4 | 412.1 | 7.24 | 2.977 | 150/150 | 150/150 |

The additional changes cut mean idle RSS from 1,076 to 826 MiB (23%),
peak from 1,292 to 1,033 MiB (20%) and live heap from 503 to 397 MiB
(21%) relative to the first fix. Against the two earlier release runs
above, that is 47% less idle RSS and 35% less peak RSS. Idle memory is
still 2.46 times the fresh Qdrant control with lexical search enabled.

The sampled live allocations under `fieldTermFrequencies` including
callees fell from 123 and 116 MiB to 46 and 41 MiB. In the final profiles
the 11 and 6 MiB under `copyNodeWithChunks` came from point queries.
Neither profile showed retained copies on the import refresh path.
The first corrected sample still included 83 MiB of Badger skiplist
arenas, 70 MiB of exact vector index allocations, 43 MiB of posting
allocations and 15 MiB of quantized HNSW values. About 150 MiB of the
idle RSS was file-backed. Heap and RSS samples occur at different times
and cannot be added together.

The approximate top-1 result varied by one query across the two fixed
processes. All forced-exact checks passed. The workload tests self-matches,
not answer quality on real document embeddings. It does not measure
long-running updates, many isolated tenants or the original 16 GB host.

The fresh release control used 1,587 MiB at both peak and idle. Compared
with that process the combined mean is 48% lower at idle and 35% lower
at peak. The dense-only control dropped from 650 to 561 MiB idle relative
to the initial fix. Its peak increased from 826 to 890 MiB. Those two
dense-only runs are single samples. Turning off BM25 is appropriate only
when lexical retrieval is unnecessary.

Sampling through the indexed reads showed 3,079 MiB cumulative allocation
under Count and 2,395 MiB under Scroll on the release. Scroll fell to
9–10 MiB across the two final runs. Count fell below the sampling
resolution. Upsert moved in the opposite direction, from 1,686 MiB to
2,027–2,048 MiB cumulative allocation. Demand admission trades some
additional reads and decoding during refresh for a smaller resident set.
Neither number represents a single allocation or a peak. The authorized
committed-state lookup remains in place to handle racing writes.

Four interleaved runs per build of `BenchmarkLiveBM25FieldSharing` on
macOS arm64 (GOMAXPROCS=4, 300 ms per case, CPU profiling enabled) showed
the following medians against the first fix. The additional small
allocation per compact field holds the offsets and their shared text.
The timing differences are too small here to claim a speedup.

| Fields changed | Before B/op | Combined B/op | Before µs/op | Combined µs/op |
| --- | ---: | ---: | ---: | ---: |
| One | 248,972 | 241,741 | 534 | 537 |
| Seven | 319,766 | 265,203 | 832 | 843 |
| Fresh document | 331,741 | 269,291 | 868 | 882 |

Across the entire sequence through idle, sampled cumulative allocations
fell from 9.99 GiB on the release to 5.15 GiB in both final processes.
This includes startup and background work and is distinct from resident
memory.

### Optional operator settings

The rows marked GC 50 use `NORNICDB_GC_PERCENT=50` to trade more frequent
Go collections for reduced headroom between collections. All other rows
use the normal GC setting. The dense-only rows also set
`NORNICDB_SEARCH_BM25_ENABLED=false`. Neither default was changed. Compare
these single runs on the target hardware with the application's write
rate, latency requirements and real payloads before adopting the settings.

### Ingest tradeoff

After the package suites finished, four fresh containers repeated the
load without waiting for HNSW. Order was first fix, combined, combined,
first fix. The client validated counts and scrolls after every load.
Peak is VmHWM at the end of the load. A four-second CPU profile ran
during each load. These runs isolate import costs from subsequent search.

| Build | Load s | Points/s | Import peak MiB |
| --- | ---: | ---: | ---: |
| First fix A | 6.567 | 3,046 | 1,151 |
| Combined A | 7.164 | 2,792 | 914 |
| Combined B | 7.063 | 2,831 | 911 |
| First fix B | 6.540 | 3,058 | 1,105 |

Mean load time increased by 0.56 s (8.6%) and import peak dropped
215 MiB (19%). This comparison isolates the two shared changes together,
so it cannot assign the entire time difference to one feature.

### Integrated verification

The three headless packages passed with 5,402 top-level passes and
22 top-level skips. The skips were optional hardware, environment or
fixture checks, retired paths and subprocess helpers. Focused race
checks passed (152 top-level tests). An additional test for compact term
reuse and checkpoint write errors passed separately both normally and
under the race detector. A focused coverage run executed all 47
statements in `fulltext_compact.go`. This is file coverage only.

A superseded trial failed the BM25 field size assertion. The final field
restores the original size and passes the unchanged assertion. Superseded
package runs stopped before completion were excluded. All production
changes were present in the completed runs. The two full package
commands were run separately on the same checkout. The native llama
library was excluded via build tags. Full release verification and
CI duplicate analysis remain separate. The local duplicate service
returned an analysis error without a verdict.

```sh
GOMAXPROCS=4 GOMEMLIMIT=3GiB go test -tags 'noui,nolocalllm' -count=1 -timeout=35m -p 1 ./pkg/qdrantgrpc ./pkg/search -v
GOMAXPROCS=4 GOMEMLIMIT=3GiB go test -tags 'noui,nolocalllm' -count=1 -timeout=35m -p 1 ./pkg/storage -v
GOMAXPROCS=4 GOMEMLIMIT=3GiB go test -tags 'noui,nolocalllm' -race -count=1 -timeout=20m -p 1 ./pkg/storage ./pkg/qdrantgrpc ./pkg/search -run '^Test(BulkNamedVector|NodeCache|WrittenNodeCached|StrippedScan|OrderedPrefix|QueryNodeScan|PointScan|PointWritersRefreshSearch|PointsService_Upsert|QdrantGRPCFineGrainedPointOperationsAreScoped|PointsService_Scroll|CollectionStore_PointCount|VectorIndexSearchExactTopK|VectorScanChunk|TermKeyDoes|BM25|Fulltext|Verified|LiveFulltext|Visible)' -v
```
