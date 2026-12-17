# N152-319 — Typed adjacency on high-degree nodes

- [x] Reproduce the growth and profile the public Cypher route.
- [x] Bound retained committed IDs and preserve overlay and historical visibility.
- [x] Run the focused storage controls under the race detector.

The package result is reported separately on the PR.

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
The public timings preceded the additional bound-endpoint admission
guard and the review follow-up below. These directional reads have no
bound far endpoint and no unrelated writes after warmup.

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

## Review follow-up

The first candidate dropped every warm typed result after a write to an
unrelated node and ignored small complete direction lists. Both behaviors
failed the review regressions. Invalidation now retires the affected
endpoint buckets and their byte charges under the existing lock. The
global generation still fences in-flight fills. Each node can retain at
most eight type and direction combinations, keeping lookup and eviction
work bounded. The byte budget includes spare list capacity.

On a typed full read with no typed entry, a cached complete list of at most
64 IDs can feed the existing type and visibility checks. Larger complete
lists use the selective read path to avoid fetching every unrelated body.
A typed posting cannot satisfy an untyped read because it omits other
types. Saving an additional complete list on every typed traversal would
retain IDs in proportion to total degree, including for empty results.

Both failing cases passed on the revised code. The Plane storage fixture
returned one MEMBER_OF edge with zero and 10,000 unrelated edges. Warm
headers took 1.17 and 1.12 µs per read respectively, and warm full reads
took 0.26 µs in both cases. The first cold header read at 10,000 still
took 1.193 ms. These measurements use the same setup as the earlier
storage fixture above.

### Saturation and endpoint changes

A repeated nine-type cycle got zero hits after warmup because admitting
the ninth type discarded all eight earlier postings. A full node now
declines the new posting. The first eight stay hot until affected writes
or budget eviction. A new hot type at capacity will continue to use
the ordinary scan until space becomes available.

A write from A to B also evicted A's incoming and B's outgoing postings.
Durable publication already supplies separate start and end facts for
both images of an edge move. Each fact now retires only the start's
outgoing and the end's incoming lists. A self-loop retires both lists.
The regression checks exercise creation, movement, and self-loop
deletion through the storage API. Both review regressions passed after
this correction. The cycle now gets eight hits per nine lookups.
