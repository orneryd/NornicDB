# Chained aggregation: collecting versus yielding experiment

Decision: retain the current production route. This isolated adapter reduces allocated bytes on the measured graphs, but the dense latency regression does not qualify it as a production optimization. No runtime source changed.

This is a traversal-to-aggregate seam comparison, **not an end-to-end public-query improvement**. Both arms use the same existing `traverseChainedGraphYield` owner (the collecting wrapper calls it with a nil consumer), `buildPathContext`, `pathContextValues`, and `pipelineApplyReturnSource` for `RETURN count(p)`. The collecting arm keeps the final `[]PathResult` before producing rows; the yielding arm sends admitted final paths directly to the same binding/aggregate owners. Planning, seed lookup and fixture setup are outside timing in both arms. The actual public fallback also materializes and normalizes row results; this experiment does not model every cost of that route or establish that every possible streaming implementation will regress.

## Matched comparison

Apple M2 Max, Darwin arm64, Go1.27.4, `noui,nolocalllm`, canonical in-memory Badger plus namespace wrapper, cache off. One start,16 middles,256 leaves with512-byte payloads:256 sparse or4,096 dense paths. Exact physical IDs, edge order, indexes and payloads come from the shared public expansion fixture. No persisted corpus or archive created.

Four serial two-second arms in YCCY order (yield,collect,collect,yield). Each arm covers sparse then dense. Every aggregate checks exact count before, during and after timing. Medians of two observations per consumer:

| Shape | Collect latency | Yield latency | Change | Collect bytes/op | Yield bytes/op | Change |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sparse256 paths |461.837us |470.813us |+1.94% |1,017,334 |923,859 |-9.19% |
| Dense4,096 paths |6.964ms |8.021ms |+15.17% |16,445,531 |14,213,922 |-13.57% |

Dense collect samples6.856–7.072ms; yield7.899–8.142ms. Allocations/op160,654 versus160,552.5. Sparse timing ranges overlap. A separate serial five-second CPU/allocation profile per consumer measured dense collect7.057ms versus yield7.682ms (+8.86%); profiled timings are corroboration only, not additional unprofiled acceptance samples.

macOS FSEvents, indexing and media analysis were active. These are exploratory mean measurements, not quiet-host tail-latency or live-heap bounds. Bytes/op denotes total allocation, not resident or peak memory. The recorded slower dense observations justify withholding this adapter from production; they do not identify a universal performance law.

## Correctness and ownership

`TestV155ChainAggregateSeam` verifies both consumers on both shapes: exact aggregate count; every retained path's node and relationship count; directed edge endpoints; complete leaf payload; exact sparse middle-to-leaf association; no duplicate path identity. The yielding consumer produces the full retained output before validation, so later callbacks cannot silently replace earlier path bindings. The existing public ten-cell expansion benchmark also passes one-iteration smoke after fixture extraction, including ordered results and full path bodies.

Normal focused package invocation passed1.415s, and the built executable's independent focused controls passed. Fresh focused race passed5.623s: one top-level test/two shape subtests, zero failures or skips ([receipt](race-verification.json)). These checks establish the finite experimental population only. No full Cypher package, repository or release verifier was run for this test-only adapter.

## Profiles and interpretation

[Collect CPU](collect-cpu-top.txt), [yield CPU](yield-cpu-top.txt), [collect allocation](collect-alloc-top.txt), [yield allocation](yield-alloc-top.txt). Both consumers still build ordinary path bindings/maps and retain the aggregate's first binding. The yielding owner avoids final-path slice retention but still allocates full admitted path values. CPU samples include substantial runtime allocation, map work, scheduling and garbage collection; this short host-noisy profile does not isolate one proven cause of the latency gap. Total profile bytes include fixture/setup and different operation counts, and must not be compared as per-query memory.

DeepSeek read-only job `8f49918d0433442d86f90865f8468cf5` identified the existing pipeline chain decline and aggregate consumer. Parent inspection confirmed the chain callback and canonical binding/aggregation owners. Graph retrieval was incomplete; this is not a clean duplicate-check result. The fixture was factored into one shared testing helper instead of duplicated.

## Reproduction and remaining scope

Build the test-only executable with `go test -c -tags noui,nolocalllm -o /tmp/v155-chain-aggregate-seam.test ./pkg/cypher`. Run `-test.run=^TestV155ChainAggregateSeam$`; run the public fixture with `-test.run=^$ -test.bench=^BenchmarkV155ExpansionMatrix$ -test.benchtime=1x -test.benchmem`. For each paired arm run `-test.run=^$ -test.bench=^BenchmarkV155ChainAggregateSeam$/(sparse|dense)/<collect-or-yield>$ -test.benchtime=2s -test.benchmem` with `-test.timeout=30m`. The profiles use dense only and5s, with separate CPU/memory files per consumer. Shell-quote benchmark patterns.

[All paired samples](paired-summary.json), [source hashes](sources.json), [public smoke](public-fixture-smoke.txt). Raw text and focused controls are retained alongside this report. Generated executable and transient graphs are deleted after evidence preservation; no archives are kept.

A public planner integration would still need complete existing admission, seeding, predicates, temporal visibility, cancellation, bound variables, projection ownership and result-schema qualification. This seam result does not authorize bypassing those contracts or removing protective ownership copies. Next plan work should use the public workload profiles to choose an improvement that can outperform the existing route; no COUNT-only alternate walker is proposed.
