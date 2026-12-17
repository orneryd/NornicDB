# N152-340

- [x] Reproduce shared value update scaling on a disk-backed store.
- [x] Avoid repeated posting scans while preserving order and repair.
- [x] Verify growth, refile, deletion and rebuild.

## Evidence

On Apple M2 Max, macOS arm64, with GOMAXPROCS=3, the Plane fixture
`pkg/storage/zz_closeout_l2_e38_6_test.go` from
`origin/scratch/v152-closeout-L2-report-entries` ran using a Go overlay
and the tags `noui,nolocalllm,closeout_l2_e38_6`. Three rounds per store
measured 2,000 synchronous updates against the same updates without the
index. The bound is 1.5 times the unindexed cost.

| Median | a9ac4314e | With membership lookup |
| --- | ---: | ---: |
| 2,000 nodes sharing a key | 0.96× | 1.05× |
| 64,000 nodes sharing a key | 2.80× | 1.05× |
| Last vs first 2,000 direct replacements in the 64,000-node posting | 40.0× | 1.1× |

Host load varied, so the ratios compare controls within each build.
The CPU profile attributed 8.73 s to appendUnique on the baseline.
In three 2,000-iteration runs of BenchmarkSharedPostingReplace, median
replacement time for 64,000 members fell from 103,049 to 118 ns with
zero median bytes allocated per warm operation. At eight members the
medians were 121 and 113 ns.

The slice remains the source of lookup order. Large postings also retain
a set of member IDs. BenchmarkSharedPostingPromotion measured 3.33 MiB of
one-time allocation to index a cloned posting of 64,000 IDs. Small postings
use the original slice search. Shrinking below half the promotion threshold
discards the set, and rebuilding the index discards all sets.
