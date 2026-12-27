# Recurrent evidence conditioning

The existing loop hook can add a bounded activation vector to a recurrent
pass. Its `Knowledge` input is a mean of token embeddings. This loses token
order: `Primary red Backup blue` and `Primary blue Backup red` use the same
token multiset if the tokenizer segments the two values identically. A
global scalar or a projection of that mean alone cannot recover the binding.

## First experiment: does a bound field reach the decoder?

Use the published two-loop SAGA checkpoint and freeze all weights. Given a
synthetic two-slot record and the requested slot, inject that slot's value
only at the last prompt token, before the second recurrent pass. The test
marks this boundary token eligible for the existing hook. This deliberately
supplies the field selection; it does not test parsing a question, retrieval,
or autonomous hooking. It changes no production configuration.

Fit one scalar on two fitting value pairs: either a `Knowledge` multiplier
of `0`, `0.25`, `1`, or `4`, or a `Delta` normalized to L2 norm `0`, `1`,
`4`, or `16`. Select by the mean difference between the logits of the
requested value and the other value. Evaluate once on three disjoint value pairs, in
both slot positions and both assignments. Count strict positive margins and
count pairs only if the preference follows the swap in both directions.
Compare no hook, pooled record text at unit weight, the selected slot at the
fitted weight or norm, and the distractor at the same weight or norm. This is a forced-choice
readout of native logits, not a free-generation accuracy score. There is no
training against a scientific verdict, a BEAM rubric, or an answer benchmark.

```sh
CGO_ENABLED=1 go test -c -tags 'noui nolocalllm' -o evidence.test ./plugins/heimdall/saga
SAGA_EVIDENCE_PILOT=/path/to/published/weights SAGA_METAL=1 \
  ./evidence.test -test.run '^TestEvidenceSlotPilot$' -test.v
```

On the Radeon host, run the same test binary under the native Vulkan loader
and render group with `SAGA_VULKAN=1` instead of `SAGA_METAL=1`.

### Pilot result

Radeon VII/Vulkan and Louise/Metal used matching published sidecars. Every
held-out arm got 6/12 individual preferences correct and 0/6 swapped pairs
correct. The fitted `Knowledge` weight was 4 on Vulkan and 0 on Metal.
Both selected an L2 norm of 1 for `Delta`. The held-out mean margin at
that norm was +0.00869 on Vulkan and +0.01945 on Metal, versus the negative
of each value when injecting the wrong record. The shift did not change
which value the model preferred. Scalar calibration was therefore not
enough to demonstrate binding, even with the requested field supplied.

## Next experiment: learn field binding without memorizing facts

Keep the authorized lookup in Heimdall. Pass typed observations to the
adapter separately from the user prompt, preserving field names, values,
units, and validity where applicable. Use the question representation to
weight field/value pairs before pooling. Project the selected representation
into the existing bounded `LoopDecision.Delta`, once per requested lookup.
Do not cache retrieved data across requests or write private facts into model
parameters.

Before fitting, validate the provenance, split integrity, typing, and
counterfactual pairs of every example. Use synthetic database lookup traces
and checked proof steps for supervision. Hold out complete entity, field,
and question families. Use frozen, no-hook, one-loop, and one-expert controls,
as well as prompt-only and wrong-record controls. Re-run the same question
after swapping values, updating a fact through the database, and denying the
read. Report retrieval and field selection separately from free-generation
correctness. Keep BEIR/SciFact and BEAM for evaluation only.
