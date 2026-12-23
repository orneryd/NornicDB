# N152-320 — Filter one-hop relationships before loading endpoints

- [x] Reproduce the far-node reads and profile the public Cypher route.
- [x] Use the existing mandatory equality analysis while preserving residual predicates and null extension.
- [x] Verify access checks and numeric comparisons on the public path.

The Cypher package result is reported separately on the PR.

## Read contract

The type seed and fixed one-hop expansion use the same stable relationship
equality constraints. Candidate edges that fail those constraints are
discarded before loading the far node. This uses the existing
`relationshipWhereEqualityValues` and `edgeMatchesProps` owners. The
original WHERE still runs on all surviving paths. OR alternatives,
historical views, variable lengths and chained patterns are outside the new
pruning path. No index or data layout changes are required.

## Measurements

Apple M2 Max, macOS arm64, Go 1.27.4, three Go workers. The release head
advanced between the original reproduction (a9ac4314e) and this patch
(dcabe2225 plus changes). The traversal source was unchanged between bases.
Other tests ran on this machine, so the public PROFILE read counts are the
primary evidence.

The Plane fixture `TestRCBTraversalFarNodeLoads` in
`origin/scratch/v152-rootcause-b:pkg/cypher/rcb_lane_b_cost_test.go`
creates 4,001 relationships on one hub. One edge matches. It runs each
statement five times and takes a median, then collects PROFILE. The fixture
and its metadata helper ran via an overlay with tags `noui,nolocalllm`.
Only the public single-hub workload is covered here.

| Measure | Before | After |
| --- | --- | --- |
| WHERE endpoint reads, excluding one indexed hub read | 4,001 | 1 |
| WHERE returned count | 1 | 1 |
| Inline property endpoint reads | 1 | 1 |
| Default parser, three repeated WHERE medians | 7.61–15.16 ms | 0.65–3.30 ms |
| ANTLR, WHERE median | 10.25 ms | 0.64 ms |

The baseline CPU profile attributed 18% of all samples to endpoint loading.
Across two runs of the full five-form fixture, sampled allocation attributed
to the same function fell from 138.08 to 68.20 MB. This includes unfiltered
controls that still read every endpoint. Individual inline timings varied
with host load. The ten-hub server test has not been measured here.

The permanent public regression test exercises reversed equality, integer
and float comparisons in both directions, an OR alternative that needs a
far-node property, and OPTIONAL null extension. A separate restricted
reader test compares a hidden relationship property with the residual
`coalesce` form. Both return zero, while the unrestricted control returns
60 matching endpoints. Both tests passed on the updated source with
`go test -tags noui,nolocalllm ./pkg/cypher -c` and the resulting test
binary run from the package directory with
`-test.run '^TestTraversalRelationshipFilter' -test.v`.
