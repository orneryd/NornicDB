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

## Fourth experiment: operation selection and checked execution

`TestSAGAPlanExecutionPilot` fits a four-way cosine nearest-centroid head
(`unknown`, `earlier`, `sum`, `follow`) on 12 pooled question features from
the frozen native model. Training labels name only the operation. The
head sees no records or answer values. A fixed 0.01 top-two margin rejects
low-separation predictions; it is not a calibrated confidence estimate.
An independent exact-name control binds operand references to two held-out
fixture keys. This does not test learned entity linking.

The fixture uses NornicDB's Cypher executor over namespaced memory storage.
A typed plan selects from fixed read-only statements. It cannot specify
Cypher, a database name, arithmetic input, or an answer value. One fixed
query resolves both operands or the entire two-hop path. Go compares
strict ISO dates; the pinned in-process Lean library adds two bounded
integers read from the graph. The experiment checks operation, operands,
answer or abstention, and an independently supplied oracle plan.

The fixture checks read authorization before and after querying using a
test resolver. `TestPlanFixtureGuards` covers denial before I/O, revocation
before arithmetic, missing and duplicate references, ill-typed data, and
ambiguous graph paths. This is a policy fixture, not an HTTP RBAC test or a
deployed tool. The pilot also changes graph records and reruns the same
plans without retraining. Unrelated held-out prompts probe false execution.

Run as above with `-test.run '^(TestSAGAPlanExecutionPilot|TestPlanFixtureGuards)$'`
and set `SAGA_ARITHMETIC_LIBRARY` to the shared library built from the
[pinned Lean arithmetic toolchain](arithmetic/README.md). The guard test
alone uses a recording stub for the arithmetic handoff.

On Radeon VII/Vulkan, the raw head ranked the correct operation first on
8/8 questions, but every margin fell below 0.01, so it answered 0/6 supported
requests. An exploratory follow-up used the same holdout, normalized
each question vector, and subtracted the mean of the 12 training vectors.
At the same threshold this got 7/8 plans and 5/6 supported answers right,
with no reads for the two unsupported requests. Both heads bound 8/8
operand sets by exact name. The centered head mislabeled one sum question
as a two-hop traversal; its two operands did not satisfy that operation's
arity, so the executor refused it instead of answering.

The centered head got 5/6 after the database-only update; the oracle plan
got 6/6 before and after. Holding the fitted two-loop head fixed, the
one-loop and one-expert controls each got 5/6 before the update. These
results show that the executor can compose verified data for the supplied
plans. They do not establish a calibrated selector or a benefit from depth.
Use a fresh split for the next tuning comparison.

## Fifth experiment: calibrating when to read

`TestSAGAPlanCalibration` keeps the same frozen model and centered head,
fitted to the same 12 synthetic operation labels. It adds 12 calibration
questions about `maple yard` and `quartz yard` (six supported, six
unsupported) and 14 test questions about `north dock` and `south dock`
(six supported, eight unsupported). No test question was used to select
the margin threshold. The other inputs to the executor are exact operand
references and fixed operation-arity checks, as in the preceding pilot.

Select the threshold from a fixed grid by requiring zero wrong reads on
calibration, then maximizing correct admissions. Break ties toward the
larger threshold. An all-abstain fallback is available. Wrong reads count
an admitted operation or operand set that disagrees with the expected
plan, even if execution could produce a plausible result. Calibration
does not query the graph or use answer values.

On Radeon VII/Vulkan, the chosen threshold was **0.60**, admitting one
of six supported calibration questions and none of the unsupported
ones. On the fresh test set:

| Arm | Correct supported answers | Supported abstentions | Wrong reads | Unsupported reads |
| --- | ---: | ---: | ---: | ---: |
| Prior fixed threshold (0.01) | 2/6 | 4/6 | 2 | 2/8 |
| Calibrated threshold (0.60) | 1/6 | 5/6 | 0 | 0/8 |

The fixed threshold treated a date comparison with an unresolved operand
and an out-of-scope route question as valid two-hop plans. Both returned
unrequested results. The reference plans were correct on all six
supported questions. Run with `-test.run '^TestSAGAPlanCalibration$'`
under the same pinned Lean and Radeon setup. These are small synthetic
splits: zero observed wrong reads is not a safety guarantee, and the
calibrated selector does not have sufficient coverage for live use.

## Sixth experiment: paired operation labels and explicit operand resolution

`TestSAGAPlanContrast` compares the original centered head with the same
fitter given nine supported/unsupported pairs. The added pairs vary one
important constraint (such as crate counts versus price, two versus three
hops, and affirmative versus negated sums). Train, calibration, and test
prompts are checked for overlap. Both heads use the same six calibration
pairs plus one missing-operand request and each selects its own cutoff.
The sealed test has six supported/unsupported pairs plus three additional
unsupported requests, with new entities and phrasings.

Both arms receive an explicit list of intended operand names from the
fixture. They must resolve the whole list to distinct known keys before
classification. A missing or duplicate key cannot be dropped to make a
different operation fit. This tests rejecting unresolved, supplied
references; it does not test extracting a complete list from prose.

On Radeon VII, both arms selected the reject-all cutoff on calibration.
Neither answered any of the six supported test requests or made a wrong
read. The checked executor answered all six using reference plans. The
augmented head still ranked the wrong operation first on some
unsupported requests, so this does not demonstrate that pair training
improved the coverage/error tradeoff. Run with `-test.run
'^(TestSAGAPlanContrast|TestPilotOperandResolution)$'` and the same
Lean and native GPU setup.

## Rank-weighted consultation probe

`TestRRFConsultationPilot` tests request-local weights calculated directly
from ranked tokens. Supply six held-out claims and ten unique evidence
sentences per claim. The fixture used here takes the first ten
`sentence_seeds` from the sealed SciFact `rrf_hybrid` HTTP run, before
guided packet ranking. None of the labels is used to construct a delta
or a prompt. No retrieval mechanism runs in the native probe itself.
All six original top-ten packets contain a complete annotated rationale.
Five retain a full rationale after the per-passage token cap. The
`complete` field in the harness log refers to the original packet.

Average at most the first 64 token embeddings per passage. At the last
prompt token, inject one bounded `LoopDecision.Delta` before the second
recurrent pass. Compare no injection, equal weighting, a reciprocal rank
discount `1/(60+rank)`, and the same discount with ranks reversed. Normalize
all injected deltas to L2 norm 1. The saved ranks do not contain the fused
score, so this discount is not the original multi-list RRF calculation.
Compare the two first-token logits for `Yes` and `No`, and independently
check whether the correct token was the unrestricted greedy choice. This
is a balanced six-claim diagnostic, not end-to-end SciFact scoring.

On Radeon VII/Vulkan and Louise/Metal all four arms scored 3/6 in both
the forced-choice and greedy first-token readouts: every prediction was
`No`. The mean correct-minus-other logit margin changed slightly but the
rank-discount arm did not beat both the no-injection and reversed-rank
controls on either backend. This rules out a gain in this small probe
from this particular rank-weighted mean, not from all token-level
consultation mechanisms.

Run with `-test.run '^TestRRFConsultationPilot$'`, `SAGA_RRF_PILOT` set to the
sealed fixture JSON, and the same checkpoint and backend settings. The
fixture schema is in `rrf_consult_test.go`; no Lean library is used.

## Question-selected span probe

`TestRRFSpanSelectionPilot` replaces pooling across the whole packet
with a single selected record. Each synthetic packet has ten ranked
records. The question's subject, field, and approval status are supplied
as typed fields to the selector; it rejects zero or multiple eligible
records. The pilot does not infer those fields or statuses from prose.
Unlike the previous probe, these are stipulated ranks, not search-engine
results.

There are three subjects and two assignments per subject. Each pair swaps
`approved` and `not approved` between the same two destination candidates
at ranks 1 and 8. The packet retains the same vocabulary and value
positions. Distractors include other subjects, other fields, and proposed
or expired values. This isolates whether a read follows the approval
relation rather than a convenient rank or a frequent token.

Hold the model and question fixed across five arms: no evidence, an L2-1
rank-weighted packet delta, an L2-1 selected-record delta, the selected
record as text in the prompt, and exact `Quote` of the selected fixture
value. Both deltas inject only at the final prompt token before
the second recurrent pass. For non-quote arms, compare the first-token
preference between the two candidates, require both directions for a
successful swap, and separately score the complete greedy answer. The
quote arm measures exact copying only; it does not measure learned
reasoning. The selector's inputs are held constant across arms.

Run with `-test.run '^(TestConsultSpanSelection|TestRRFSpanSelectionPilot)$'`
and the same published checkpoint and GPU flags. No external evidence
fixture or Lean library is needed.

Both Radeon VII/Vulkan and Louise/Metal produced the same counts:

| Arm | Correct candidate preference | Both sides of swap | Exact answer |
| --- | ---: | ---: | ---: |
| No evidence | 3/6 | 0/3 | 0/6 |
| Rank-weighted packet delta | 3/6 | 0/3 | 0/6 |
| Selected-record delta | 3/6 | 0/3 | 0/6 |
| Selected-record text | 6/6 | 3/3 | 0/6 |
| Exact quote | — | — | 6/6 |

The typed selector found the right span in all six cases. As text, it
made the correct candidate's first token outrank the other candidate's
first token after every swap. That comparison does not constrain the
actual decoder. The greedy output mentioned the correct site in the
three East cases as part of a sentence, but in none of the West cases.
Neither delta changed the candidate preference compared with no evidence.

## Prose shortlist and conflict verification

`TestRRFProseEvidence` creates eight synthetic sets of operations notes
in NornicDB memory storage. It retrieves the top ten with the real BM25
and vector fusion service (`rrf_hybrid`, fallback disabled), using
deterministic two-dimensional fixture vectors. This tests the ranker's
window and the parser, not a production corpus or an embedding model.
The parser extracts a subject, destination and explicit status from a
closed prose grammar. A relevant note outside that grammar, no approval,
two distinct approvals, or denial/revocation of the approved value
causes abstention. Duplicate reports of one approval do not conflict.

The test then verifies the shortlisted value against the complete
Alder Yard decision set. A fixture manifest supplies its exact IDs; code
reloads those records from storage independently of retrieval. The
quote arm requires the shortlist source to be confirmed by that set.
The manifest is an experimental control for completeness. A larger
search result window alone does not supply it, and the fixture does
not implement live Heimdall authorization or concurrent revision reads.
The opt-in [live destination lookup](APPROVAL.md) uses native Bifrost
routing and an exact authorized read of the published revision instead of
a fixture manifest.

In the lower-ranked revocation case, the top ten looked unanimous. The
revocation appeared at rank 14 in the deeper RRF run, and the exact
scope check withheld the quote. Across all cases, the top-ten-only
selector would have accepted three valid values and one stale value.
Scope verification preserves the three valid values and abstains on
all five remaining cases. The native decode hook returned all three
confirmed values verbatim on Radeon VII/Vulkan and Louise/Metal; it was
not invoked in the five abstention cases.

Run `TestRRFProseEvidence` without model files. For the native copy check,
use the usual published checkpoint and GPU flags with
`-test.run '^TestRRFProseQuotePilot$'`. No Lean library or external
embedding service is required.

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
