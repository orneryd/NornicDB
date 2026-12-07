# HNSW deletions and concurrent updates

The public-path concurrency control and deletion benchmarks pass in this cohort. No production change or production commit-memory bound is established here.

| State | Live nodes | Graph slots | Tombstones | µs/query | B/query | Recall@10 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Original graph | 5,000 | 5,000 | 0 | 131.165 | 23,516 | 0.9250 |
| 25% deleted | 3,750 | 5,000 | 1,250 | 350.765 | 31,004 | 1.0000 |
| 50% deleted | 2,500 | 5,000 | 2,500 | 436.860 | 44,584 | 1.0 |
| Same survivors, explicit rebuild | 2,500 | 2,500 | 0 | 113.632 | 23,517 | 0.9375 |

Each state returns ten live, unique, finite, ordered results. Both before/after graph-slot counts match within each timed sample; no automatic rebuild occurred during measurement. The explicit final rebuild uses the canonical Service.BuildIndexes owner outside timing. The same survivors therefore have lower measured cost after rebuilding, but lower ANN recall too: this is not an equivalent-quality speedup. Different deletion states hold different populations and are not code before/after comparisons.

Configuration: release06ff26bc7 plus the additive filtered-HNSW harness, Apple M2 Max, Go1.27.4/native ARM64, CPU-built fast HNSW, 128 dimensions, 16 seeded queries, requested ef100, top10, floor-1, cache/BM25/persistence/clustering off. Production maintenance remains enabled; actual graph counts and rebuild observations are reported. FSEvents remains active, so timings are exploratory and no P99 or quiet-host acceptance is claimed. Query type/eligibility controls are not FGAC security qualification.

The four-reader/one-writer test completes100 updates over ten fixed IDs. A barrier requires every reader to finish a query between the first and remaining writes, avoiding a pass made entirely of post-write reads. Normal and race runs each recorded448 reads,1,000 storage rows,1,000 vector-store entries and1,000 live graph vectors. The graph had1,100 allocated slots and100 tombstones afterward; unchanged live cardinality is not flat-heap proof. Post-write queries verify latest vectors with a population-wide requested beam before any rebuild, avoiding a claim that narrow-beam ANN is exhaustive. The final benchmark invocation reran the concurrency test successfully after adding before/after state counters.

The parent reused the canonical corpus/service/oracle fixture and strengthened reader/writer synchronization after DeepSeek job444d36d849034d62a116dc71c918d147 prepared the isolated harness. Normal test passed in0.882s and focused race in4.414s; no failures/skips. No fake graph swap or rebuild precedes latest-vector verification. These100 updates are not S28/S63 production-scale durability or memory qualification.

Profile tops for both50%-deleted and rebuilt graphs are retained alongside raw runs. Neighbor relaxation and cancellation checks are prominent on the deleted graph. The next experiment batches probe scheduling across adjacency lists while preserving a maximum32-neighbor polling interval and the same synchronous readContext.Err owner. No cancellation bypass or runtime optimization is accepted by this baseline report. Full package/release checks for this additive harness remain pending until an implementation PR is prepared.

Follow-up: [probe-batching comparison](../v155-hnsw-probe-batching/comparison.md) rejected the scheduling prototype after longer matched-topology controls showed no above-noise benefit. Production code is unchanged.
