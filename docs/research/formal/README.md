# Lean proofs for NornicDB research

These proofs describe selected parts of the [decay paper](../papers/persistence-semantics-nornicdb/paper.md) and [parser scaling study](../../performance/benchmarks/parser-scaling/report.md). They were mapped to release commit `a0a40d6ee`.

## Decay

[`Decay.lean`](NornicProofs/Decay.lean) models the forward and inverse exponential curves used by [the scorer](../../../pkg/knowledgepolicy/scorer.go). It proves strict monotonicity in opposite directions and a score of ½ at one half-life for both curves.

`floor_cutoff_iff` proves the candidate suppression condition with neutral promotion and no visibility exemption. The score is below the threshold exactly when age is strictly greater than the exact cutoff and the floor is strictly below the threshold. At equality the entity remains visible. `integer_age_cutoff_iff` proves that an integer comparison preserves the real comparison whenever the exact cutoff lies in `[cutoff, cutoff + 1)`.

The [Go binding builder](../../../pkg/knowledgepolicy/binding_builder.go) computes a truncated float64 cutoff. The scorer evaluates the full formula. To use the candidate cutoff in production, establish the interval condition for the actual conversion or use a checked error band and evaluate the full formula near its boundaries. At ages of 2⁵³ nanoseconds and above, float64 can map consecutive integer ages to the same value. A real-arithmetic proof cannot guarantee matching Go decisions there.

## Parser scaling

[`ParserScaling.lean`](NornicProofs/ParserScaling.lean) models the delimiter scan in [native syntax validation](../../../pkg/cypher/executor_query_routing.go) over the [generated arithmetic chains](../../../pkg/cypher/parser_scaling_report_test.go). The model retains the byte width of each decimal term. The earlier cost model counts each loop visit and up to three additional inspections per plus for lookahead.

`arith_chain_input_scan_bound` proves that every modeled input costs at most twice its byte length. The current loop carries a pending plus across whitespace. `scanPlus_malformed_iff` proves the same rejection decision as lookahead on classified bytes, and `arith_chain_single_visit` proves exactly one visit per input byte for the modeled arithmetic chains. The bound covers the delimiter loop on that family. Comment preprocessing, quote and dot readers, and other validation passes have separate costs. The report's allocation counts, byte use, elapsed time, and comparison with ANTLR remain benchmark measurements.

A [comparison with FalkorDB, LadybugDB, and Neo4j](parser-comparison.md) covers source-level cost models and timings on a shared corpus.

## Commit notification payloads

[NotificationProjection.lean](NornicProofs/NotificationProjection.lean) accounts for property and vector bytes requested by consumers. An identity-only subscriber adds zero entity payload bytes. A projected body costs at most the full body, and excluded properties take precedence over included ones. The stale-delta theorem states the prerequisite for applying a patch to an installed generation. These bounds describe logical payloads. Use Go allocation profiles for physical copies, queue retention, and storage reads, and sample RSS separately.

## Full-text field frequency reuse

[FieldFrequencyReuse.lean](NornicProofs/FieldFrequencyReuse.lean) checks a lockstep comparison against the list of entries a fresh writer would store. The inputs are the analyzed runs for one field. A reuse decision must separately validate the field identity, unsaturated length and source provenance. The model gives an exact count of entries that need fresh allocation when some fields can share immutable entries. It also illustrates why term strings borrowed from different past documents can keep multiple entire text buffers alive. Go tests and heap profiles must establish ownership and actual byte savings.

## Ownership of a serialized WAL prefix

[WALPrefixReuse.lean](NornicProofs/WALPrefixReuse.lean) shows when overwriting an already-consumed prefix leaves every future source byte intact. The complete aligned frame must fit in the consumed **data** bytes, and the writer must have finished consuming the preceding part. Payload length alone can undercount the frame. Applying this result to the WAL requires establishing exclusive ownership of the recovery-envelope buffer, separation from the transaction payload and matching I/O error behavior.

## Observable serializer output

A registered MessagePack map encoder can inspect the transaction writer and read earlier bytes. Any representation that supports reading each earlier byte must distinguish any two different prefixes of the same length. This leaves room to eliminate buffer-growth copies while preserving that observation. The theorem models byte reads. Go tests separately exercise the concrete writer type and callback behavior. [Serializer model](NornicProofs/ObservablePrefix.lean)

## Reproduce

Install Elan and run from this directory. The toolchain and transitive dependencies are pinned by `lean-toolchain` and `lake-manifest.json`.

```sh
lake exe cache get Mathlib.Analysis.SpecialFunctions.Log.Basic Mathlib.Tactic.FieldSimp Mathlib.Tactic.Linarith Mathlib.Tactic.NormNum Mathlib.Tactic.Positivity Mathlib.Tactic.Ring
lake build
```
