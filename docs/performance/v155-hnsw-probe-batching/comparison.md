# HNSW cancellation-probe batching: rejected

No runtime change is proposed. This follow-up to the churn baseline tested carrying the existing 32-neighbor cancellation budget across short adjacency lists. It retained synchronous readContext.Err, traversal order, pop probes and a maximum 32 examined entries between neighbor probes. The synthetic 65-edge chain reduced probes from 65 to 3; this is reduced work, not a reproduced functional defect.

## Matched measurement

Fresh parallel HNSW builds did not have reliably identical topology/recall. The initial public Service.Search runs (`paired-*`) are exploratory and do not establish an adoption comparison. The retained `BenchmarkV155FrozenHNSWProbe` instead uses canonical Save/LoadHNSWIndex to load the same four graph snapshots in both arms, with the same seeded 5,000-row, 128-dimensional coordinate corpus and 16 queries. Warmup asserts ten unique live results and measures recall against the independent float64 oracle. Graph and exact result digests matched across all four short-series arms. Snapshots and executables are generated fixtures and are not retained.

The three modes measure caller context, a real service-owned read context, and the context-free construction kernel. These are kernel controls, not complete Service.Search latency or per-query admission measurements. Explicit saved graph files are mandatory when a directory is supplied; no silently rebuilt fallback is allowed.

| Longer owner-context control | Baseline median | Candidate median | Change |
|---|---:|---:|---:|
| 50% deleted, 5,000 slots / 2,500 live | 348.729 us | 348.326 us | -0.12% |
| Rebuilt, 2,500 slots / 2,500 live | 90.983 us | 92.349 us | +1.50% |

The four 3-second arms ran baseline/candidate/candidate/baseline serially. Initial 1-second arms showed small gains and a rebuilt-context slowdown, but the longer controls did not reproduce an above-noise benefit. Allocations supplied no material compensating gain. Reject the additional scheduling state and keep the production implementation unchanged. Host background activity limits timing conclusions; no quiet-host or tail-latency qualification is claimed.

## Verification and reproduction

Expanded budget controls passed (0.796 s), including short/long lists, invalid or visited entries and cancellation before the 33rd further examined entry. Earlier focused controls passed (0.982 s). Baseline deliberately fails the synthetic reduced-probe assertion. No full package, race or release qualification of this rejected implementation was performed after its performance gate failed.

Source baseline: release 06ff26bc7e6417839baa604df4c0682ae7f953e5 plus the additive online/churn harness on this branch (churn integrated as c87fb46d0). Private prototype commit 28f281e7ff2bae068d7721034a7b51f3f0ee4aa8 is retained as a zero-context patch and test source here; it is not a shipped change. The fixed-graph harness reuses the existing churn fixture, canonical corpus, coordinate owner, persistence and oracle rather than duplicating them. Local duplicate analysis was omitted per operator instruction; no clean duplicate verdict is claimed.

Commands: build baseline and candidate search test executables with the baseline source overlay versus the retained patch. Prepare once with NORNIC_V155_PREPARE_FROZEN=1 and NORNIC_V155_FROZEN_GRAPH_DIR pointing to a task-owned directory. Run BenchmarkV155FrozenHNSWProbe with -test.run=^$ -test.benchmem -test.benchtime=1s in CBBC order; then restrict the benchmark to (deleted50|rebuilt50)/owner with -test.benchtime=3s in BCCB order. Raw outputs and digests are adjacent. No GOMAXPROCS=1 comparison was executed.
