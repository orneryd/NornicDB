# N152-338

- [x] Compare 20 applied entity commits with a bare WAL read at open.
- [x] Use durable logical receipts before materializing applied changes.
- [x] Verify namespace isolation, missing receipts, malformed frames and current WAL compatibility.

## Reproduction

The original `pkg/storage/zz_closeout_l2_e34_test.go` fixture from
`origin/scratch/v152-closeout-L2-report-entries` ran through a Go overlay
on macOS arm64, with GOMAXPROCS=3 and the tags
`noui,nolocalllm,closeout_l2_e34`. It writes 20 accepted transactions
with 500 nodes each, reopens the store, and measures five recovery passes
against a bare read of the same journal. The allocation bound is twice
the bare read. All 10,000 nodes were present and no record needed replay.

On a9ac4314e recovery allocated 16,273,704 bytes per pass (median), compared
with 2,143,096 for a bare read, 7.59 times as much. Checking the durable
receipt using the local writer's header first reduced that to 4,295,272
bytes, still above the bound of 4,285,872 in that run. The remaining
second copy occurred during tail repair, which previously allocated a
separate payload buffer for every frame.

With receipt checks and frame reuse together on dcabe2225, the same fixture
measured 2,483,464 bytes vs 2,142,952 bytes per bare read. That is 1.16
times the bare read and 84.7% less recovery allocation than the baseline.
Elapsed medians were 23.74 ms before and 5.53 ms after. Host load varied,
so these timings only describe the runs measured here. All 51 focused tests
passed including the original reproducer, frame corruption, spanned writes,
encrypted recovery, capture decisions and mixed namespace replay.

## Recovery contract

A local, checksummed current-format record can use its namespace and
logical transaction ID to look up the physical receipt. An already
applied record still undergoes frame and MessagePack structural checks
but skips semantic materialization. Missing receipts require full decoding
before application. Foreign, historical, compact, managed-reference and
schema-bearing records keep the full decoder. Repair uses a scan-local
scratch frame. The existing spanned record assembler owns its pieces.

A focused race run passed 23 tests. One control submitted an otherwise
well-framed record containing a node outside its transaction namespace.
Foreign import rejected that record with and without a receipt for the
declared transaction. Local recovery without a receipt rejected it too.
The test ran via an overlay and is included as
`TestRecoveryValidFrameInvalidBody`.
