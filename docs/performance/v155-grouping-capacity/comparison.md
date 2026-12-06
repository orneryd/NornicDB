# Grouping-capacity experiment — rejected candidate

The compact-record candidate is **rejected**. It saves about 24% allocated bytes on the 4096-unique-vector case but increases allocation by 22% in the bounded/pruned case and 14% for the small hidden-member case. No candidate production code is included in the active PR. The accepted exact-query borrowing fix in #2095 remains unchanged.

## Hypothesis and implementation tested

The previous candidate-rescoring profile attributed 69% sampled allocation to `groupCandidatesByNode`. That function attribution includes stage-node growth, map growth, extra members and resolver inputs; it is not all attributable to one slice. The candidate grew compact records containing node identity, upper bound, first-candidate index and extra entries, then allocated the full scoring-node array once. It retained the small initial map/storage hint rather than reserving space for the whole candidate pool.

Grouping order, prune predicate, duplicate handling, upper-bound maximum, member resolution and cancellation polls were unchanged. First candidate values were copied from original input indices before membership/bound completion. Both baseline and candidate passed public pipeline checks for identity, scores, stable repeated results, detached returned values and pre-cancellation. The candidate nevertheless failed the allocation controls.

## Method and limits

Baseline source: `b9c723d0159ff4b3e2a627e624405208a08f3adb` (pre-rebase #2095). The later release/PR rebase adds only main's UI retry files; the measured Go owners are unchanged. Apple M2 Max, 32 GiB, Go 1.27.4 darwin/arm64. Two serial 400 ms observations per source and configuration; baseline then candidate, not alternating. Timing is exploratory and affected by continuing host activity; allocation regressions are the rejection gate. No peak-live/RSS conclusion is inferred from B/op, and no additional expensive qualification was run after rejection.

All calls go through `VectorSearchPipeline.Search`, CPU memory index, 128 dimensions, k=10. Fixed unit query and deterministic unit vectors give explicit expected scores. Each warmup checks the expected best vector identity per node, order, count and score. Unique and duplicate workloads report no finite score bound; the pruned and hidden-member cases use the existing zero-error-bound generator with actual candidate scores. Hidden-member resolution names a better indexed member omitted from the surfaced pool, exercising bound widening and expansion. The pruned case has only ten survivors at threshold .5. Other cases use threshold -1. Sizes below mean indexed vectors; the hidden case surfaces one of eight members per node.

| Case | µs/call baseline → candidate | Time change | B/call baseline → candidate | Bytes change | allocations/call baseline → candidate |
| --- | --- | --- | --- | --- | --- |
| pool=32/unique | 6.16 → 6.17 | +0.2% | 14,488 → 13,656 | -5.7% | 17 → 18 |
| pool=32/duplicate8 | 3.75 → 3.88 | +3.5% | 3,784 → 3,624 | -4.2% | 24 → 25 |
| pool=32/duplicateAll | 3.95 → 3.95 | +0.1% | 5,720 → 5,256 | -8.1% | 17 → 18 |
| pool=32/pruned | 1.70 → 1.96 | +15.0% | 2,616 → 3,192 | +22.0% | 9 → 10 |
| pool=32/hidden | 2.28 → 2.55 | +11.9% | 1,616 → 1,840 | +13.9% | 8 → 9 |
| pool=4096/unique | 788.23 → 745.95 | -5.4% | 2,745,290 → 2,082,314 | -24.1% | 75 → 75 |
| pool=4096/duplicate8 | 636.19 → 507.88 | -20.2% | 434,588 → 418,776 | -3.6% | 2081 → 2082 |
| pool=4096/duplicateAll | 457.57 → 449.34 | -1.8% | 574,960 → 574,496 | -0.1% | 40 → 41 |
| pool=4096/pruned | 27.39 → 28.30 | +3.3% | 2,616 → 3,192 | +22.0% | 9 → 10 |
| pool=4096/hidden | 335.99 → 330.05 | -1.8% | 318,096 → 302,288 | -5.0% | 68 → 69 |

The candidate adds a second allocation when the original full scoring array was already appropriately sized, as in the pruned case. For large unique populations, reduced growth-copy volume wins; the same mechanism does not deliver that win uniformly. A stack-seed variant or exact-count pass would introduce different tradeoffs and has not been implemented or accepted. Do not claim this experiment exhausts all grouping designs.

## Reproduce

At the pinned baseline, copy the [harness](grouping_capacity_experiment_test.go.txt) into `pkg/search/grouping_capacity_experiment_test.go` and run:

```sh
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^TestGroupingCapacityExperimentContracts$' -count=1 -timeout=15m
go test -p 1 -tags noui,nolocalllm ./pkg/search -run '^$' -bench '^BenchmarkGroupingCapacityExperiment$' -benchmem -benchtime=400ms -count=2 -timeout=20m
```

Apply the zero-context [rejected patch](rejected-candidate.patch) with `git apply --unidiff-zero`, then rerun the same commands. Baseline contracts passed in 0.732 s; candidate contracts in 0.853 s. Both complete benchmark matrices passed. [Baseline raw samples](baseline.txt), [candidate raw samples](candidate.txt). The patch is retained solely as reproducible experiment evidence.

DeepSeek job `a5767602e2584bbc90953eceab45a9bd` completed a read-only review and highlighted small correctly-sized cases and peak-live co-residency as tradeoffs. Graph retrieval was incomplete; parent verified the actual diff and public-path results. No duplicate-check result, full package/race/release verification or peak-memory qualification is claimed for this rejected candidate.
