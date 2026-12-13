# Relationship equality lookups

For a fixed, one-hop pattern with one relationship type, declare a RANGE
index on the relationship properties used for equality. A uniqueness
constraint or relationship key also supplies a suitable index.

```cypher
CREATE INDEX rel_src FOR ()-[r:REL]-() ON (r.source_id);
UNWIND $values AS id
MATCH (a)-[r:REL]->(b)
WHERE r.source_id = id
RETURN a, r, b;
```

A non-unique value returns every matching relationship. Parallel edges
remain distinct. Traversal groups candidates by their starting endpoint
in the direction of the walk, so it reads each start once. An undirected
self-loop contributes one step. Labels, direction, visibility, inline
properties and residual predicates still decide which paths qualify.

An outer row can supply a mandatory equality without moving its filter
ahead of the join. When the planner can replace UNWIND with a set lookup,
a standalone `r.source_id IN $values` reads the postings for the values
and deduplicates by relationship identity. If a transaction cannot prove
the postings describe its snapshot, the entire lookup falls back to its
normal snapshot read. It never combines a partial index answer with a scan.

## Bound relationship MERGE

A single-row MERGE with known endpoints can narrow its current committed
read using a retained equality index. It still checks the exact directed
pair, type and all identity properties. Transaction-owned writes and
deletes are applied by the existing pair reader before MERGE selects
ON CREATE or ON MATCH.

A cold index or a value with more than eight postings uses the pair
index. For two to eight postings a bounded key-only probe checks whether
the pair contains more relationships than the posting list. If it does
not, the pair index already offers the smaller read. Multi-row MERGE
retains its per-pair identity cache.

Temporal views, variable-length patterns, disjunctions, incomplete keys,
unsupported values and storage views without the lookup capability
retain their regular access paths. Restricted views are never unwrapped
to obtain an index.

## Qualification on the v1.5.5 branch

Tests ran on an Apple M2 Max with Go 1.27.4, darwin/arm64,
`GOMAXPROCS=4` and the `noui,nolocalllm` tags. The performance cases ran
serially while other packages were under test. Timings illustrate this
machine's behavior. The stronger evidence is the number of candidates
and the exact rows returned.

With 128 unrelated relationships and two matches on different pairs,
both parsers reported 134 database hits before the change and four
after it for inline and WHERE equality. Two UNWIND inputs went from
268 hits to four for unique values and six for mixed values. Two
parallel edges retained both rows with two endpoint reads. For one
bound pair with 129 parallel links the MERGE predicate saw one candidate
for a selective key. The same lookup without a declaration saw 129.

This separate count workload used an in-memory database with a declared
relationship RANGE index, different endpoints on every link and 50
distinct lookup values. All 16 cells returned exactly 50 or 150 matches.
The numbers below are total milliseconds for 50 lookups, one sample per
cell, with CPU profiling enabled. The default parser ran the workload.

| Query form | 2K unique | 20K unique | 2K three links per key | 20K three links per key |
| --- | ---: | ---: | ---: | ---: |
| Inline | 5.54 | 11.27 | 4.38 | 8.68 |
| WHERE | 4.79 | 6.09 | 4.28 | 5.98 |
| UNWIND inline | 1.47 | 1.20 | 2.01 | 1.94 |
| UNWIND WHERE | 1.25 | 0.78 | 1.47 | 1.65 |

The CPU profile of the intermediate implementation still showed
`relationshipTypeSeedNodes` below `executeUnwindCorrelationRewrite`.
At 20K relationships, the count query with UNWIND and WHERE took 480 ms
for unique keys and 684 ms for three links per key before the set lookup
started using postings.

## Restart and retained heap

Run the disk-backed control with the following command.

```sh
GOMAXPROCS=4 go test -tags noui,nolocalllm ./pkg/cypher -run '^$' \
  -bench '^BenchmarkRelationshipIndexRestart$' -benchtime=50x -benchmem -count=3
```

Each case creates 2,048 unrelated relationships on the same directed
pair and one or three matches, optionally declares an ordinary index,
closes the store, and reopens it with the result cache disabled. The
first lookup includes rebuilding derived postings if required. The
explicit case starts its transaction before measuring the first lookup.
The table gives medians of three separately seeded samples of 50 warm
reads. Heap is the process live-heap difference after garbage collection
before the first read and after warmup, including caches and the open
transaction. It does not measure total allocation or peak RSS. An earlier
single calibration run freed more than 7 MiB during the measurement.
The three reported samples retained 707 to 713 KiB in that cell.

| Matches | Transaction | Declared | Declaration ms | Cold ms | Warm ms/op | KiB/op | Live heap change KiB |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Auto | No | — | 10.13 | 2.023 | 3,146 | 2,753 |
| 1 | Auto | Yes | 4.22 | 5.08 | 0.084 | 18.7 | 708 |
| 1 | Explicit | No | — | 19.49 | 19.366 | 14,454 | 547 |
| 1 | Explicit | Yes | 3.92 | 5.23 | 0.074 | 18.7 | 721 |
| 3 | Auto | No | — | 10.34 | 1.952 | 3,150 | 2,753 |
| 3 | Auto | Yes | 4.08 | 5.73 | 0.096 | 27.8 | 707 |
| 3 | Explicit | No | — | 20.55 | 18.909 | 14,473 | 544 |
| 3 | Explicit | Yes | 4.10 | 5.25 | 0.093 | 27.8 | 721 |

The indexed explicit transaction retained about 175–177 KiB more while
allocating over 14 MiB less per warm lookup. These measurements cover
a snapshot that remains current. Separate correctness tests check
pending changes and snapshots behind peer updates, deletes and recreates.
