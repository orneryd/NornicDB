# Memory used by a Qdrant-compatible collection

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

## Verification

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
