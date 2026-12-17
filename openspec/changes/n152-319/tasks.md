# N152-319 — Typed adjacency on high-degree nodes

- [x] Reproduce the growth and profile the public Cypher route.
- [x] Bound retained committed IDs and preserve overlay and historical visibility.
- [x] Run the ten focused storage controls under the race detector.
- [x] Start package verification and report its outcome on the PR separately.

## What changed

A repeated single-type traversal can reuse the matching IDs from an earlier
committed read. Full reads still resolve bodies and apply visibility. Header
reads perform point reads of the adjacency values for small postings, keeping
the sequential scan for large postings. The existing write-behind merge
still handles pending state. Mutations advance the adjacency generation.
The durable read floor prevents stale fills, and a header reader cannot use
a posting populated by a later snapshot.

The additional cache charges keys and IDs against one sixteenth of the node
read cache budget and also obeys the adjacency entry cap. It shares the
existing relationship eviction helper. No persistent keys change. This
improves repeat reads. The first read after invalidation still scans a
directional prefix, and multi-type requests retain the original algorithm.

## Measurements

Apple M2 Max, Go 1.27.4, macOS arm64, three Go workers. Other package checks
were active. The release base advanced between the original reproduction
(a9ac4314e) and the candidate (dcabe2225 plus this patch). The entry's
storage and traversal functions were unchanged by those intervening commits.

The original test fixture is `pkg/cypher/zz_closeout_l2_e38_7_test.go` on
`origin/scratch/v152-closeout-L2-report-entries`. Run the fixture with a
Go overlay and `-tags noui,nolocalllm,closeout_l2_e38_7 -run '^TestL2_e38_7_'`.
It measures median time and bytes across five executions after warmup.
These timings preceded the additional bound-endpoint cache admission guard.
The measured directional reads have no bound far endpoint.

| 256 to 2,048 incoming LINK edges, zero CORRECTS | Before | After |
| --- | --- | --- |
| Default parser, cost per row growth across three trials | 5.67–7.38× | 0.60–0.90× |
| Default parser, 2,048-row optional query | 593–713 ms | 27–35 ms |
| Default parser, 2,048-row allocation | 17.27–17.28 MB | 15.36 MB |
| ANTLR, cost per row growth | 5.33× | 0.88× |
| Direct header call, 2,048 unrelated edges | 347.8 µs, 1,234 B | 0.34 µs, 304 B |
| Direct full call, 2,048 unrelated edges | 97.6 µs, 18,440 B | 0.25 µs, 8 B |

Both parsers satisfy the 3× bound. The no-optional controls also passed.
CPU profiling attributed 53% of baseline samples to the header reader.
In the separate Plane storage fixture with one MEMBER_OF result, warm
header reads took 1.15 and 1.05 µs with zero and 10,000 unrelated edges.
A cold header read at 10,000 still took 1.325 ms. The larger deployment
and full Bolt workload have not been qualified by these measurements.

## Safety controls

The regression suite covers create, delete and recreate, relationship type
changes, buffered updates, a historical reader, cache ownership, the byte
limit, and stale fills. A transaction with a bound far endpoint initially
populated a partial posting in the candidate. The new regression read
only one of two relationships after that fill. Only an unbounded
directional read can now populate the cache. A bound read may reuse a
complete posting and still checks its endpoint.
