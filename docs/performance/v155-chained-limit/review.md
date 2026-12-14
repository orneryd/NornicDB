# Bounded owner review

DeepSeek reviewer job7ec2cf3714c0479e9477f42db20a2824 completed in 220.545 s. It read traversal.go,pipeline_traversal_match.go and two existing limit test files at release06ff26bc7e6417839baa604df4c0682ae7f953e5. It did not edit or run tests; graph lookup failed DNS/transport, so its caller coverage was limited.

The reviewer found no established wrong-result case at the final admitted-path callback, but flagged three unverified conditions. Parent resolution:

1. WITH DISTINCT or aggregate row dropping: compilePipelineRowWith in pipeline_row_stream.go explicitly rejects DISTINCT and aggregate projections before pipelineMatchHint can push its early cap. The proposed code does not alter this gate. The reviewer could not read that owner; this is resolved by direct source inspection rather than treating its unverified lead as a defect.
2. Residual/correlated filters: pipelineApplySeededTraversalMatch clears earlyLimit when the physical predicate differs or the pattern joins an outer binding; the narrow re-admission check remains unchanged. Added public later-WHERE,later-WITH and bound-interior controls pass, along with existing bound-selection/order controls.
3. Other collectors: repository-wide writes of TraversalLimit remain the established empty-WHERE early-limit gate and its per-start copy. The other direct chain consumers in match_multi parse matches with the zero default; they retain full enumeration. No new cap is imposed on them.

Reversal preserves complete-path admission and the empty-WHERE cap gate. Repeated-node,relationship-reuse and prefix checks stay in extendChainedGraph before the consumer is called. The collector uses append without preallocating the caller's requested limit; a huge LIMIT does not reserve a huge slice in advance.

Scope limit: the unseeded route still materializes its first segment before extension. This PR does not claim fully streaming traversal for every unbound query. The measured seeded finite-chain workload is the performance claim. Existing callback consumers and the new collecting callback retain independent complete path slices; no mutable storage borrowing was added.

Focused public controls pass 1.794 s. Focused race controls pass 6.483 s (six top-level tests,no failures/skips). The race source precedes only a benchmark-fixture ID determinism change; production and unit-test source are unchanged. The full affected package subsequently passed896.431s at e279912a0 with7,029top-level passes,44top-level skips andzero failures; the complete skip inventory is adjacent. No full release/FGAC/server-transport certification is claimed.
