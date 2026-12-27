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

## Second experiment: selecting a field and copying a single token

`TestFieldBindingPilot` tests a different intervention at the decoder. The
model sees a short record with two named fields, a question, and `Color:`.
The selector receives only the question and field names. A four-parameter
logistic regression uses a constant, presence of the field word, whether it
immediately follows `not`, and whether it ends the question. It is trained
on eight synthetic lookup traces with `primary` and `backup`. A field is
selected only if its score is at least 0.9 and the other field is below 0.9.
This is a narrow lexical task, including explicit negation. A rule using the
same cues could solve these examples.

Fit a single positive logit bias from the largest training gap to the
requested value plus one, capped at 32. At test time the selected field's
value supplies the token ID, with no expected answer passed to the hook.
The prompt-only and wrong-field controls use the same vocabulary logits.
The held-out set uses `east` and `west`, a different question template,
and three new color pairs. Every pair appears in both orders and with
both requested fields. Values must round-trip as one token. The test
checks the predicted token against greedy decoding through the native bias
hook. Each one-loop or one-expert run reuses the two-loop calibration.

Run as above with `-test.run '^TestFieldBindingPilot$'`. The ordinary
`TestBindingSelector` test also checks missing, ambiguous, negated, and
partial field names. This pilot does not call a live database, use Graph-RAG,
install a production adapter, or change any checkpoint. Supplying a token
from the record directly to the output layer tests controlled copying;
it does not establish that the recurrent layers learned the binding.

The first run used native logits and the same `applyBias` as the decoder.
On the 12 held-out rows, prompt-only top-token accuracy was 3/12 on Vulkan
and 4/12 on Metal. Both selected the intended field on 12/12, and yielded
12/12 with the bias, 6/6 correct swapped pairs, and 0/12 when biasing the
other field. One-loop and one-expert controls also reached 12/12. This
isolates the gain to copying after selection, with no evidence of an
advantage from recurrent depth or additional experts on this task.
In a second run, native greedy hook output matched the offline readout for
all 36 examples per device across the three configurations. The calibrated
bias was 2.49670 on Vulkan and 2.54337 on Metal. These scores are specific
to the template and single-token vocabulary tested here.

## Third experiment: multi-token copying and two-fact composition

`TestRecordCompositionPilot` reuses the synthetic field selector. For
dates, quantities with units, and site names, it uses the real `Quote`
hook to copy the selected value exactly. It reads the value from the
selected field and supplies no preformatted answer template. The hook
must round-trip every token in the copied span. There are four requests
per value type, with both fields queried before and after a value swap.
This is an in-memory record control; it does not test database permissions.

Separately, a frozen SAGA receives two short facts and a question. Paired
cases change which site opens first, change a quantity in a two-operand
sum, or switch the first leg of a two-hop relationship. There is no copy
hook, token bias, tool dispatch, or computed answer in the prompt. The
no-facts and first-fact-only controls retain the same question. Count an
answer only when its entire text, with outer whitespace and a trailing
period removed, matches the expected result case-insensitively. Count a
counterfactual pair only if both variants are correct.

Use the same native test binary and hardware setup with
`-test.run '^TestRecordCompositionPilot$'`. These synthetic templates
test a narrow capability and do not use SciFact or BEAM as supervision.

On Radeon VII/Vulkan and Louise/Metal, the lookup hook returned all 12
values verbatim. Unaided generation got 0/6 answers and 0/3 counterfactual
pairs correct on each device even when both facts were supplied. The
one-fact and no-facts controls also scored 0/6 on both devices. Exact
copying therefore did not establish composition on these templates.

For a tool-based composition control, train selection of an operation and
its operand references separately from result generation. Compare the
selected plan against a deterministic reference: calendar comparison for
dates, checked arithmetic for quantities, and a two-hop join for
relationships. Evaluate operand and plan correctness before answer
formatting. Run the same plan against swapped, absent, or unauthorized
records without substituting values from the question.

## Next experiment: learn contextual binding without memorizing facts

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
