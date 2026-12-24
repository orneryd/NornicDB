# Transaction causal-closure evidence (work in progress)

Requested base: 193dbbac8d83adaa9c673f05a11441dbce71d4d6.
The December24 maintainer report reproduces N152-425 and N152-1039 after #2502,
and independently verifies N152-1062 fixed. This task preserves that correction.
No release-readiness or completed-PR claim is made while any acceptance gap remains.

## Fail-first scope

- DeepSeek `2cd8ac18045345aa81b3a9745a93cf10` added13 exact public-path cases;
  all13 committed stale results on the release base. The parent independently
  reran them against the actual release source in a detached baseline checkout
  and reproduced every failure. Three no-write/read-only/literal controls pass.
- DeepSeek `cbd6247abc0c42f98551e2f9ca4a1e08` added anonymous admissions,
  negative decisions, CALL aliases, selected/unselected path-member and read-only
  controls. Parent refined inner-local cases to use an unchanged outer entity,
  preventing an outer pattern guard from masking missing inner observations.
  Path controls use bare endpoints, avoiding mutable label/property criteria
  on members the scalar expression does not consume.
- The parent's dynamic path-index/head() controls both pass on the release base.
  They prevent introducing a new false-conflict regression for supported syntax.
- Original source provenance, native snapshot isolation and implicit no-op guard
  tests remain part of the final integration gate; related old passes alone do
  not qualify changed source.

## Large-label profiling

Apple M2 Max, Go1.27.4 darwin/arm64; GOMEMLIMIT4GiB, GOMAXPROCS3.
Serial profiled workloads:200,000 Things,40,000 Others,8,000 Load creates after
BEGIN, then40,000 Other updates in2,000-node batches and300 keyed statements.
Every run verifies the complete300 target count; setup is outside measurements.

| Source/workload | Statement time | Cumulative allocation | Allocations |
| --- | ---: | ---: | ---: |
| Release193dbbac8, read |68,313ms|58,133,836,504B|492,661,062|
| Release193dbbac8, MATCH/SET |78,357ms|58,265,850,408B|492,339,665|
| First keyed-delta candidate c9b2e597c, read |411ms|381,622,880B|3,123,592|

These are scoped initial comparison measurements, not RSS measurements, a final
performance claim or integrated qualification. The read CPU profile attributes
13.17s cumulative sampled time to repairNodeIndexBatchLocked plus substantial
runtime allocation/GC and projected Badger reads. The profile excludes setup.
Concurrent host activity is a timing limitation; deterministic work counts and
final repeat comparisons remain required.

## Why the first storage candidate is not accepted yet

DeepSeek `b45b3d7714104db3abe7c04b25505856` produced8ac7f54e3:
keyed repair reduced54,000 candidate visits to300 in its overflowing-cache test,
kept projected data within16MiB and passed relabel/delete/prefix/overlap controls.
Its full storage run used the default10m timeout and timed out in
TestWriteBehind_MemoryComesDownAfterBurst; that is incomplete, not a package pass.

The parent's next regression exposes continued unrelated writes plus ordinary
cache-floor coarsening:1,200 candidate visits for20 keys where at most120 are
allowed. Ordinary node-cache coarsening must not destroy the semantic knowledge
that a queried label was untouched. DeepSeek
`fb1b82e05dbb4e2a967b5c642ecd829c` owns that upstream publication-proof correction.
Numeric/float/list equality, exact large integers and string isolation pass the
parent's independent keyed-repair test; those results do not waive live churn.

## Why the first source candidate is not accepted yet

The initial prototype closed11/13 forms; native path-map support closed the
relationship path case. COUNT predicate provenance was attached to a reused
probe and lost when a new admitted row was built. Transfer must preserve the
probe optimization and immutable observations without allocating a row for every
rejected candidate.

The parent rejected the next literal-only path scanner. Worker
`10e334030295494e8e6155e141e637a1` was superseded/cancelled at1,318.659s with its
partial changes retained in1223550d6; no cancelled output is claimed verified.
The approved correction reports consumed native entities at existing canonical
value/property/index evaluation, including dynamic indices and head(), rather
than parsing another list of query spellings. Worker
`f24cecea12d64441a17c29cffcdb0e1c` owns this correction.

Parent resource gates exposed two further prototype regressions:
- COUNT over300 source identities succeeds despite a32KiB transaction-memory
  cap; the capture's retained observations must obey that existing contract.
- Prefix+expression key concatenation copies the56KiB literal every time:
 65,600B/op,3allocs/op and55.999–57.817us/op over three500-iteration profiled
  samples. Ordinary provenance lookup must not duplicate retained literal text.

## Final gates still pending

Complete semantic sources and publication-proof corrections, all family tests,
focused races, full affected packages with adequate40m timeouts, current lexical
and storage/capture inventories, serial performance controls, independent source
review and actual CI duplicate dispositions. Full combined release verification
follows integration as authorized; no partial gate is substituted for a pass.

## Ordinary workload baseline and live CI

At release base193dbbac8, four500-iteration profiled runs of
BenchmarkSetCreateRoutes and BenchmarkMutationSourceReadOnlyGroups pass.
Read-only4096-row groups allocate6,368,479–6,368,545B/op and45,013allocs;
latency3.763–4.072ms. Route details are in
/private/tmp/n156-causal-controls-base.log with CPU profile alongside it.
Final integrated candidate comparison remains pending.

The live release PR2222 remains193dbbac8 and its required release-verification
check reportsSUCCESS (run51452470890). This is base CI evidence, not qualification
of this unpushed correction or proof the new report cases are fixed.

The verify-list preview selected localization/UI/llama/build/tests/allocations/
conformance/differential and skipped docs at this provisional source. It ran
harness self-tests but no selected product suites; this is a plan, not a pass.

Independent ownership review: memoryAccount.close returns unspent credit only;
spent source observations remain charged to the scope. A second accounting owner
is not needed to compensate for close(). Actual budget refusal still needs testing.
A new boundary test also requires semantic-label retirement to remain bounded
across many namespaces, rather than moving evicted entries into unbounded
per-namespace tombstones while an older reader remains open.

## Independent source-family qualification and remaining alias correction

On the source worker candidate after removing the literal-only path scanner,
the parent's fresh focused run passes65 test/subtest entries (13top-level tests),
including all13 reported forms, the original report forms, negative subqueries,
CALL discard/alias cases, selective dynamic path access,32KiB capture refusal,
clean retry and acknowledged-counter accounting. Log:
/private/tmp/n156-causal-parent-family-candidate.log (1.476s package time).
These are candidate results, not final integrated qualification.

The separate target-image controls pass on both base and candidate: refreshing
a SET target cannot authorize an older node/edge receiver retained in a path.
Logs n156-causal-path-image-baseline.log and n156-causal-path-image-candidate.log.

A further ordinary WITH alias boundary still fails on that candidate:
WITH nodes(p) AS members WITH head(members).copy (and relationship-list
subscript) falsely conflicts if an unconsumed member changed. The selected-source
stale-result case passes. Log n156-causal-path-alias-first.log. Runtime capture
must follow actual receiver/value consumption across aliases; enabling it only
for expression text containing nodes/relationships is incomplete. This factual
failure and its tests were handed back to the active source worker.

The public namespace-retention regression also fails first:256 retained
label/namespace entries against the configured80-entry combined bound while
an old transaction remains open. Log n156-index-label-retention-public-first.log.
The storage worker is correcting both bounded unknown markers and reuse before
the global changed-ID collection (not merely before body projection).

The alias-list baseline confirms the scope: the selected-source stale value
commits incorrectly, while both unconsumed-member controls pass. The initial
candidate reverses that into correct stale rejection but false conflicts for
those controls. Both halves must pass together. Logs:
n156-causal-path-alias-baseline.log and n156-causal-path-alias-first.log.

The parent stopped the superseded broad Cypher package run (verified source
worktree, goPID77054/testPID77084, TERM) after this proven regression. That run
is cancelled/incomplete, not timed out or passed. The active DeepSeek job
continues correcting the same owner before a fresh full affected-package run.

The first semantic-label storage proposal passed the complete storage package
in801.653s before the parent's namespace-retention/scope-collection corrections.
That old pass is preserved at worker log
/Users/timothysweet/.codex/nornic-local-workers-v2/logs/workspace-1798073850756865000.log;
it is not the final source pass. The worker is rerunning after the corrections.
The parent's fresh three-control run now passes: continuous unrelated writes
produce0candidate/0projected reads, a relevant keyed delta reuses its original
identity scope across unrelated generations and revokes on a relevant change,
and per-tenant unknown markers remain within the configured bound. Log:
/private/tmp/n156-index-label-owner-parent-controls.log (1.385s).

The source proposal's typed expression lookup removes the literal duplication:
64B/op,2allocs vs65,600B/op,3allocs in the prototype. This is allocation evidence
from a100-iteration worker microbenchmark during other test activity, not a
latency qualification. Final serial controls remain pending.

Source job f24cecea12d64441a17c29cffcdb0e1c was superseded/cancelled after
its proposal and the new alias failures were preserved inb26adc13d. Its command
runner reported a600s execution boundary and began alphabetic full-package
batches, despite the known ordinary alias regressions. The parent stopped its
remaining task-owned orphan test and assigned the exact failing correction to
DeepSeek f009328fa9514ec29259ed4c5b8a8e8d. Full suites will run asynchronously
under parent tools with adequate Go timeouts after the correction; neither the
cancelled package run nor its partial batches are passes.

## Parent rejection of an unsafe container-lineage optimization

DeepSeek proposal3ee3abd78393dede6d843226ad48e6e8ad2f820a passes the original
forms and native-member alias controls, but a new public construction-decision
regression fails by committing[[7]] after DecisionControl.allowed becamefalse.
Selecting a member discarded the scalar/control read that constructed its list.
Log n156-container-decision-first.log. This is a real stale commit, not a
hypothetical hardening request. DeepSeek ca98a922e139425a8a0542c0baf82bca now owns
the same canonical correction: separate required computed/body dependencies
from selectable native member references per binding/returned column. Retaining
whole-container lineage or making all observations row gates is not accepted,
because the earlier unconsumed-member and discarded CALL controls must pass.

The parent also profiled avoidable vector boxing introduced by the container
inspection helper. At8192 float32 coordinates it allocates196,608B and8,193
objects/op;128 coordinates use3,328B/129objects. The allocation profile attributes
87.4percent to convert.List.Values/At. This is diagnostic allocation evidence
under concurrent package-test load; its latency is not qualified. The worker is
reusing the borrowed canonical ReadList owner and checking native-element type
eligibility before enumeration. Profiles/logs: n156-scalar-container-before.*.

A separate index-delta review reproduced loss of an unnamed-label repair:
ReconcileNodeIndexCandidates(... label="" ...) must apply no label restriction,
but the new bucket builder demanded a node actually carry an empty label. Log
n156-index-unlabelled-first.log. The parent corrected that condition after the
failing regression, retaining the global generation owner for this contract.
The final focused storage run and integrated package verification remain pending.

## Integrated review corrections

DeepSeek ca98a922e139425a8a0542c0baf82bca completed the required-versus-selectable
source distinction in 5ca740e5283b7bcf91d3771ed0172a7f3c1508d9. Required scalar,
body and construction decisions survive narrowing a native entity container.
Unused native member origins remain discardable. The parent consolidated both
gate merges through pipelineMergeGateSourceSets and strengthened the prior-WITH
scalar regression so selecting the changed control cannot mask lost provenance.
The parent CASE/COLLECT and aliased receiver repetition passed (1.291s); legacy
ID-only public prepared deletion and pinned label restoration passed (1.156s).
Logs: n156-construction-aggregate-parent.log, n156-legacy-delete-label-public.log.

DeepSeek 4bb5f892ffe446a19b78c3bd39d09ea9 completed 28d2f1d05f431be43069e7c2844b5ca05fda38e1.
The parent integrated only its storage diff relative to 28e03446c, preserving
independent source and census changes. NaN must never become an equal lookup
through a formatted composite hash: the shared reflexiveIndexKey now gates
constraint lock and delta-map eligibility, falling back to existing equality
owners. Three NaN paths failed first and passed afterward. An unrelated own
pending write no longer allocates a full incoming posting copy and dedup map;
its no-overlap path borrows the original posting. Actual overlaps retain the
existing candidate-union contract, followed by canonical MergePendingPropertyMatches
or MergePendingCompositeMatches. Worker focused storage passed in 2.757s.

The independent producer review traced node before/after labels through native,
staged, accepted entity and write-behind paths. The parent additionally traced
ID-only PrepareEntityChanges through DeleteGraphNode's actual-before-image
loader and verified this public path. Unknown physical scopes retain the
fail-closed global floor. No arbitrary label omission was proven in a supported
producer. Cached membership backing capacity is not mutated within its visible
length; no behavior change was justified by that review observation.

Duplicate ownership review: admission and expression observations reuse the
compiled pattern/expression factories and existing transaction source guard.
Reflexivity is shared with unique-lock keys; both gate merge variants share
one owner. Pending index reconciliation still uses the existing final own-view
filter, rather than introducing a second final-match contract. CI duplicate
review remains pending; local duplicate execution is omitted per maintainer
instruction. Final integrated package, race, census and performance results
are recorded separately and are not implied by worker completion.

## Final serial performance measurements

Mac Apple M2 Max, darwin/arm64, Go 1.27.4, GOMAXPROCS=3, GOMEMLIMIT=4GiB,
-tags noui,nolocalllm. All benchmark runs were serial, without package checks
running simultaneously. These are local harness results, not the reporter's
hardware or production latency claims. Cumulative allocated bytes are not RSS.

The 200,000-Thing/40,000-Other/8,000-Load harness pins BEGIN before the peer
writes; only the 300-key statement is timed/profiled. Each form owns a fresh
store. All forms verified exactly 300 matches. One sample per form:

| Statement | Release 193dbbac8 | Integrated candidate | Candidate allocation |
| --- | ---: | ---: | ---: |
| MATCH read | 68,313.4 ms | 7.65 ms | 5,127,832 B |
| MATCH SET | 78,357.6 ms | 21.72 ms | 13,200,912 B |
| MERGE SET | Not measured on baseline | 22.49 ms | 13,627,680 B |

Logs n156-final-large-label.log, n156-large-label-baseline-read.log,
n156-large-label-baseline-set.log; query-only profiles n156-final-keyed-*.cpu.
The deterministic live-churn and changed-label scope tests additionally
check bounded work while writes continue between seeks, independent of timing.

Ordinary public Execute controls, 500 iterations and four samples per form,
medians (logs n156-causal-controls-base.log and n156-causal-controls-final.log;
CPU profiles use the corresponding .cpu paths):

| Control | Base ns/op | Candidate ns/op | Base B/op | Candidate B/op |
| --- | ---: | ---: | ---: | ---: |
| BenchmarkSetCreateRoutes/create_set-3 | 112746 | 95134 | 30648 | 31324 |
| BenchmarkSetCreateRoutes/create_ref-3 | 84908 | 80971 | 30954 | 31301 |
| BenchmarkSetCreateRoutes/create_async-3 | 123196 | 131861 | 33152 | 33144 |
| BenchmarkSetCreateRoutes/create_async_rel-3 | 177737 | 181690 | 54666 | 54659 |
| BenchmarkSetCreateRoutes/create_async_multi-3 | 171850 | 178294 | 53130 | 53140 |
| BenchmarkSetCreateRoutes/match_set_multi-3 | 88303 | 85386 | 47297 | 50984 |
| BenchmarkSetCreateRoutes/match_set_map-3 | 93944 | 92725 | 48250 | 51300 |
| BenchmarkSetCreateRoutes/merge_set-3 | 82536 | 79561 | 34880 | 35217 |
| BenchmarkSetCreateRoutes/match_create_set-3 | 103825 | 98404 | 38932 | 39888 |
| BenchmarkMutationSourceReadOnlyGroups-3 | 3876052 | 3988903 | 6368528 | 6368520 |

The 500-iteration async-create median was initially 7% slower with no
allocation change. A fresh serial baseline/candidate repeat at 2,000 iterations,
five samples, measured medians 108,073 -> 109,933 ns/op (+1.7%), 32,897 B/op
and 492 allocations in both. This does not establish a throughput regression
beyond run variability. Both logs n156-async-create-{base-repeat,final-isolated}.log.
Read-only aggregate allocations remained 45,013/op and approximately 6,368 KB/op.
Writing MATCH predicates necessarily retain the previously missing dependency
metadata (roughly 3-4 KB/op in these tiny controls); latency was lower in these
samples. These results do not claim zero overhead for correctness.

Final vector-classification controls at widths 128 and 8,192 use 0 B and
0 allocations; the long-literal source lookup uses 64 B and 2 allocations,
removing the prototype's 65,600-B literal copy. Log n156-async-create-final-repeat.log.
A combined benchmark regexp did not select create_async in that run; the
separate final-isolated run above supplies that evidence.

## Parent integrated verification progress

The generated storage census and ordered-write check passed (37.116s) after
the final P1/P2 integration and exact publication-owner consolidation. The
strict full storage-census suite subsequently completed successfully; capture
census and lexical checks follow in the same runner. Affected-package go vet
passed with no diagnostics. Focused race packages completed storage (12.609s)
and Cypher (12.027s); real Bolt/HTTP checks remain in that runner. These
partial package completions do not count the remaining runner as a pass.

CPU inspection of the release large-label read profile attributes 13.18 sampled
seconds cumulatively to ReconcileNodeIndexCandidates, 13.17 to its repeated
repairNodeIndexBatchLocked and 12.53 to getCommittedNodeProjectedLocked.
The full 68.44-second profile is dominated by runtime synchronization/GC
associated with approximately 58.1 GB cumulative allocations; these numbers
are sampled CPU accounting, not additional wall time. The narrow correction
avoids those repeated projected repair reads, as the deterministic hooks prove.

The final focused race runner exited 0 across all four packages: storage
12.609s, Cypher 12.027s, Bolt 2.912s and HTTP/server 12.381s. This includes
the existing N152-1062 counter wait schedules; complete non-race packages
remain independently pending. Log n156-final-focused-race.log.

## Complete-suite rejection: current target admission

The complete suites found adjacent regressions not covered by the first focused
regex: TestN152586PeerCreatedTargetWhereWriteMatchesInlineWrite/renamed_with_before_set
and TestNOR213WritersOfOneEntityWaitOnEveryWriteForm (REMOVE). Full Bolt found
the same current-target family in locked relabel counts, relabel/relationship
commit ordering, unowned absence-guard behavior and endpoint-wait relationship
MERGE. These runs are failures, not passes; no PR was opened. Source correction
returned to DeepSeek b6d8340c9f054c9bb25a25cdfc91dc03 in the isolated source
worktree aligned with integrated source. The parent added all four Bolt failures
to its factual handoff and owns their independent acceptance. Blanket promotion
of an old observation merely because its entity later became locked is rejected.

Capture census correctly rejected the stale rollback static-closure record
(0e09117bb82dc7690b79ff52f7bf5c523de3ec73c9f581206474b13edddecb79). The parent
is auditing exact baseline/candidate closure members with the existing digest
owner, not waiving the assertion or copying an unexplained fingerprint.

## Audited rollback proof refresh

The same sourceDigests.closure owner on pinned release 193dbbac8 and the exact
parent storage proposal computes c4d6adfe... -> 0e09117b... . Unique symbol
maps contain 322 -> 326 names: four new in-memory label retention helpers,
no removed names, and only issueDurableCacheScope/pruneIndexScopeLocked changed
among existing members. All 13 source pins match. The parent reviewed those
six bodies: same durable-cache lock and active-reader cut, no new context or
I/O/write admission, no compensation caller or completion changes. Both
restore routes still pass a nil journal. The capture proof record now records
this exact review and updated closure only, preserving positive and stale-body,
helper and added-caller rejection tests. Audit logs n156-closure-{base,candidate}-audit.log;
source maps n156-closure-{base,candidate}.json. Final proof tests must be rerun.

## Completed first integrated package run (superseded source)

Storage passed 941.584s; nornicdb passed 521.416s. Cypher failed in 1106.947s
with three current-admission regressions; Bolt failed in 708.406s with four
related native-current-read families. Server failed in 1273.975s with one
search fixture initial-build race. The combined command failed; neither it
nor the first capture-census command is a passing qualification.

DeepSeek b6d8340c9f054c9bb25a25cdfc91dc03 completed 76b3ac5c8 in 1075.934s,
fixing direct target aliases, row-scalar pattern rechecks and REMOVE through
the shared lock/admission owners. The parent integrated its four scoped files
and independently verified that the original three Cypher regressions pass.
The broader acceptance command still failed the four Bolt families and a new
parent one-to-many alias test; the proposal was not accepted as complete.

The one-to-many alias failure depended on projection order: the planner used
the last surviving alias for the first target's predicate. The parent's
per-target mapping correction passed both projection orders and a chained
alias case (1.204s together with four changed-admission refusal controls).
The same parent review consolidated mapped binding checks through the existing
pipelineGuardBindingsHeld owner rather than retaining a second loop.

The parent delegated the remaining native read-origin correction to DeepSeek
1e8498ed3d624ee8b20aeae1ca6bf4ff. Native held-node/relationship other-end reads
already intentionally follow a current view, but query admission currently
labels their fresh images as snapshot observations. The correction must carry
actual per-image immutable query provenance from the native delivery owner;
later ID-global lock state must never certify an older detached image.

Server fixture evidence: TestSearchCompositeAlias first failed with a legitimate
503 while its independent explicit BuildIndexes raced the managed initial build.
An unmodified isolated 20-repeat run passed, confirming suite-only timing rather
than proving the original race gone. A first wait-only fixture trial failed
because it did not initiate the managed build; an EnsureSearchIndexes-only
trial correctly exposed a one-document initial snapshot and still failed the
two-result assertion. Both trials were rejected. The final fixture completes
the DB-managed initial build before seeding, then performs the populated explicit
build. All 20 final repeats passed in 13.583s with exact result/access assertions.
No production readiness behavior or assertion was relaxed. Logs retain each
trial and final n156-search-alias-initial-then-populated.log.

The reviewed rollback proof passed TestInstalledRollbackPhaseRecord plus all
five source/helper/new-caller mutation controls in 218.354s, in the isolated
audit checkout carrying the same storage implementation and proof record.
Final integrated capture suites remain required.

Lexical review replaces two deleted scope-restriction helpers with the shared
property-read walker and admitted REMOVE consumer. A manifest editing trial
incorrectly keyed records only by path/function and collapsed two distinct
init declarations. Strict currentness rejected the missing row; both original
init records were restored byte-for-byte. No census assertion was weakened.

## Native read origin and statement admission completion

DeepSeek job `1e8498ed3d624ee8b20aeae1ca6bf4ff` stopped after 1575.589 seconds: provider HTTP 402 insufficient balance. Its proposal was not accepted as complete. Parent integrated image-origin metadata after preserving the public NodeRuntimeMetadata layout, removing the speculative predicate-text fallback, and preventing ordinary unlocked write-behind reads from bypassing snapshot-source guards.

The parent replaced premature admission registration with statement-owned finalization of exact immutable gate observations. Actual mutation value reads still register immediately; only the same admission observation accepted by the existing refreshed-target guard can be certified current. CREATE/MERGE preserve the admissions of existing bound entities. MERGE action locks reuse SET's target/admission owner. A projection that shadows an earlier scalar no longer reuses the new value as proof of its original predicate.

Before statement finalization, the remaining unowned relationship absence wait and five relationship MERGE variants failed. With finalization, all four adjacent Bolt families passed (10.177s). Expanded Cypher source families including the original 13 cases and alias/REMOVE controls passed (1.999s). Final integrated package and expanded race checks remain pending.

## Independent frozen-value review and correction

After DeepSeek returned HTTP402, the authorized Codex fallback reviewer identified a mixed-decision case not covered by the original thirteen: a predicate read the refreshed target plus an old scalar from that same node. The parent confirmed the stale constant write through public Execute. A separate deterministic Bolt schedule confirmed that reading a source through a write-locked adjacent anchor does not protect its property body: both durable and write-behind modes wrongly committed a scalar captured before an unrelated target-lock wait. The before logs are `n156-frozen-scalar-before.log` and `n156-linked-native-source-before.log`.

The shared correction distinguishes selectable current-read authority, actual per-image write ownership, and detached scalar/control dependencies. The private flags never enter stored bodies; cache admission and decode do not inherit them. A later lock cannot promote an earlier detached image. WITH/LET, aggregate, CALL and UNWIND value retention share one metadata-freezing owner; required reads use write-owned delivery proof, and all three source certification owners preserve frozen snapshot dependencies. No new source lock is taken and no payload/vector is materialized to classify its metadata.

The reviewer committed82f8af594d57e3b1f448234483d3ef44edee7cec (integrated as ee3a66c32), verified complete focused mutation-source families normally (1.678s) and with the race detector (5.232s), and independently inspected canonical reuse. Parent integrated the native correction as48a02d296. Native focused checks passed1.451s and races3.053s. Public Bolt current-view/count/absence/MERGE plus new linked/unlinked source-wait cases passed18.011s. The source changed after these focused runs only to complete the native between-edge delivery proof; final package/race checks will establish applicability.

The package verifier of superseded5fea2097b was explicitly stopped after discovering these extra cases. NornicDB's package had completed654.701s on that earlier source; remaining packages/races are canceled, not passes. Logs and exact process/command cancellation record are preserved at `/private/tmp/n156-superseded-verification-cancellation.json`. No PR was opened on the superseded implementation.

## Final native artifact and performance review

Regenerated storage census/ordered owners passed32.910s on the protected-origin source. Independent compiled rollback audit passed32.777s, with the same326 unique members, identical13 explicit pins and unchanged compensation callers. Only Node.setRuntimeState changed (private metadata interning key includes actual write-owned protection). Reviewed closure is7a5ecb9bf78267df3ddc87043c39e760e71bbeca522b5c39b8f516314b96656a. Enforcement assertions and mutation-rejection controls remain intact.

Serial2,000-iteration/five-sample small-route CPU profiles located repeated negative provenance lookups in context.value. A narrow cache in the existing statementExecutionContext resolves the immutable inherited mutation-source slot once, preserves child-context overrides, and returns an actual nil for absent state. Aggregating WITH reads its constant tracking flag once per invocation rather than per group. These changes preserve read-only allocation count45,013/op and reduce the measured read-only overhead; final report records medians and actual remaining latency difference instead of claiming zero cost.

The final one-iteration200k-label/40k-peer-change/8k-load benchmark independently reads back count and sum after each timed/profiled query: exactly300 matches, zero total increments for read, and300 increments for both MATCH SET and MERGE SET. The readback is outside timing and CPU capture. Results: read7.620916ms/5,241,536B; MATCH SET23.355791ms/13,977,880B; MERGE SET23.444041ms/14,307,752B. Release-base timed read68,313.436ms and MATCH SET78,357.645ms with about58GB cumulative allocation each. No baseline MERGE sample is claimed. Primary query profiles `/private/tmp/n156-verified-keyed-{read,match_set,merge_set}.cpu`; raw sample log `n156-verified-large-label.log`.

## Mutation factory delivery and native container precision

An additional same-contract check reproduced false conflicts for direct CREATE consumption of both a map and a list carrying native entity origins. The property factory evaluated on private planning rows, but both CREATE adapters recorded the original input row, losing the factory's actual-read observations. This is the shared delivery cause, rather than a list/map query exception.

Scoped Codex fallback correction67099b2424d5c1304259aa4a66c6e69eaf9313da reuses one local observation-scope owner for expression evaluation and CREATE planning, delivers only that local consumed-read union with the returned planning row, and has both adapters record that row. Parent/sibling observations stay separate; existing frozen scalar/control lineage remains required. Native map eligibility is constant-time, scalar parameter-map inputs retain their fast path, and native member selection is observed only when a map actually returns a native value. Template and dynamic/general planning paths are covered.

Fail-first log `n156-map-selection-before.log`; corrected direct map/list controls1.172s; final broader normal source/frozen/container/CREATE family checks4.664s and matching race13.558s. Factory-owner tests assert actual selected sources, absence of unused/parent sources, immutable input/result metadata, enclosing capture lifetime and sibling isolation. No payload traversal, field dependency tree, expression reevaluation or second capture framework was introduced. A final direct-RHS mutation delivery check is pending before source freeze.

## Complete direct mutation-factory delivery

The final factory audit reproduced inline COUNT/EXISTS SET values and whole-native-node map copies that had recorded dependencies before evaluating the actual value. The shared mutation-value scope now delivers consumed observations after evaluation and before persistence. SET, REMOVE, CREATE and MERGE reuse that scope; MERGE actions retain the shared SET owner. Anonymous graph effects use the existing expression-effect classifier, and dynamic labels/types retain their original expression lineage through the parsed label tree. The canonical top-level scanner distinguishes property maps from maps nested inside dynamic label expressions. No new syntax, source locks, payload copies or dependency framework is introduced.

Codex fallback commit70fc9d1143a6e96000c4e4dc0dd456fd9ceb2a20 is integrated as5a976ad27. Fail-first evidence is preserved in n156-direct-write-before.log, n156-direct-write-factories-before.log and n156-token-factory-before.log. The expanded affected-family run passed19.117s and matching race run passed48.913s before integration. Final package checks will qualify their integration with the statement-context optimization. MERGE COUNT/EXISTS subqueries remain forbidden by the existing semantic contract and were not reclassified as supported syntax.

The final factory lexical discovery contains4,781 entries (one additional shared wrapper). Reviewed changes: compilePatternRow and pipelinePatternValueExpressions now include conservative token-name policy candidates because they inspect dynamic label/type grammar; pipelineExpressionReadsRowValue is replaced by pipelineExpressionHasMutationSources, which shares the canonical graph-effect classifier; pipelineBeginMutationValueScope is a shared capture wrapper. Existing duplicate init declarations and all other dispositions are preserved. Strict checks, not discovery output, establish acceptance.

## Integrated benchmark before the final MERGE boundary adjustment

The serial integrated measurement (Apple M2 Max, Go1.27.4, GOMAXPROCS3, GOMEMLIMIT4GiB, noui/nolocalllm) passed the report-shaped200k/40k/8k fixture with independent300-counter readback: read7.027ms/5,154,416B; MATCH SET24.200ms/14,536,752B; MERGE SET23.246ms/14,264,120B. The immutable193dbbac8 baseline was68,313ms and78,358ms for read and MATCH SET respectively; no baseline MERGE comparison is claimed. Logs n156-final-integrated-large-label.log and per-phase CPU profiles retain the complete evidence.

All45 small-write measurements and five read-only controls passed. Some source-tracked writes measured5-10% slower than the earlier release control run; this is being separated from run variance and unnecessary factory work before final freeze. These numbers are cumulative allocations, not RSS or a whole-server memory claim. No acceptance claim relies on an earlier canceled package run.

## Rejecting late MERGE source certification

An independent read-only review of the integrated source found that a MERGE pattern could consume a snapshot property before an ON CREATE/ON MATCH action locked and refreshed that same source pointer. Recording static lineage at the end of the complete MERGE factory incorrectly certified the already-consumed value. The parent independently reproduced an accepted stale copy0 in n156-parent-merge-consumption-before.log (1.134s); the permanent on-create and on-match regressions independently failed in n156-pattern-action-before.log (1.193s). The correction must freeze/deliver pattern-value consumption before actions can refresh its source, through the existing pattern materialization owner, without reevaluating any expression. This failure is part of the same causal unit and blocks readiness until corrected and integrated.

## Avoiding unconsumed standalone provenance

The ordinary-control investigation traced unnecessary work to withPipelineMutationSources: MemoryEngine and standalone nontransactional views were constructing capture/admission metadata even though recordPipelineMutationSources immediately returned for absence of MutationSourceRecorder. Native auto-commit and explicit paths install transactionStorageWrapper before pipeline dispatch (executor.go and transaction.go); its recorder/locker capabilities remain enabled. The builder now declines to create new tracking only when the supplied storage supports neither MutationSourceRecorder nor EntityWriteLocker. It preserves any enclosing/explicit context unchanged, including nested fabric capture; no-argument internal capture remains explicit and enabled. Lock-only adapters conservatively retain the same behavior. The new consumer-capability regression failed before correction (n156-unconsumed-lineage-before.log,1.092s). Integrated package and performance checks are pending.

The complete MERGE boundary correction is commit a3396a1ce66b2a43f0a948a65480eaf88246ebb1. The materializer retains scalar/body/control origins with the existing frozenSnapshot helper using values already in prepared native parameters. It returns a parent-derived context, not a sealed local scope. Node, bound-relationship and whole-path MERGE consumers register consumed metadata before action locks. The former whole-MERGE closure and deferred recorder are removed. Six public branch/action cases, native/native-alias SET current-image controls, frozen scalar rejection and parent-capture lifetime controls passed; expanded normal19.724s and race49.375s, exits0 collected. The parent independently reviewed the actual four-file delta before integration. Full integrated package qualification follows below.

The consumer-capability trial is REJECTED. Inspection of the actual public execution route shows that MemoryEngine is backed by Badger and its writes install transactionStorageWrapper before dispatch, so even its ordinary control workloads require native source validation. The helper-only capability test did not establish a public performance gain. Serial paired controls showed the required provenance costs remained. Remove the additional gate and its helper-only test, retaining explicit/native/enclosing tracking with the existing owner. This avoids adding an unqualified branch solely to improve an internal microcase. Statement context caching and aggregate flag hoisting remain independently qualified.

## Frozen-source serial performance qualification

Runtime source:863df89ae (single consolidated unpublished correction); immutable release baseline:193dbbac8d83adaa9c673f05a11441dbce71d4d6. Apple M2 Max/32GiB, darwin arm64, Go1.27.4, GOMAXPROCS3, GOMEMLIMIT4GiB, noui/nolocalllm. Both control arms ran serially with CPU profiles,2,000 operations and3 samples per workload; values below are medians. All control runs exited0. Logs/profiles n156-frozen-{baseline,candidate}-controls.*.

| Workload | Base microseconds | Candidate microseconds | Latency change | Base B/op | Candidate B/op | Base allocs | Candidate allocs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| create_set | 89.104 | 93.256 | +4.66% | 30482 | 31215 | 398 | 409 |
| create_ref | 79.004 | 84.391 | +6.82% | 30721 | 32961 | 431 | 459 |
| create_async | 109.853 | 110.295 | +0.40% | 32899 | 32987 | 492 | 493 |
| create_async_rel | 154.886 | 158.095 | +2.07% | 54525 | 54618 | 836 | 837 |
| create_async_multi | 149.556 | 153.710 | +2.78% | 52991 | 53091 | 826 | 827 |
| match_set_multi | 78.892 | 87.243 | +10.59% | 47292 | 51971 | 422 | 480 |
| match_set_map | 88.492 | 91.315 | +3.19% | 48285 | 51551 | 424 | 466 |
| merge_set | 77.729 | 78.500 | +0.99% | 34610 | 34979 | 418 | 423 |
| match_create_set | 94.908 | 97.498 | +2.73% | 39010 | 40028 | 497 | 510 |
| BenchmarkMutationSourceReadOnlyGroups | 3734.341 | 3828.190 | +2.51% | 6368382 | 6368380 | 45013 | 45013 |

The largest small-write cost is MATCH SET with multiple assignments:8.351microseconds and4,679B more per operation. Its required actual-value capture/admission provenance replaces the previously incomplete validation; this is disclosed as correctness overhead, not claimed as noise or zero regression. The capability trial did not improve that native path and was removed. Existing WAL, serializer, vector, BM25 and Badger performance tuning is unchanged. Read-only grouped results retain exactly45,013 allocations and essentially identical bytes; observed median latency rises2.51%.

The actual report-shaped benchmark uses a fresh200,000-Thing/40,000-Other/8,000-Load store per form, one300-key statement and independent counter readback outside timing. Read7.321ms/5,471,168B; MATCH SET22.748ms/13,516,368B; MERGE SET22.236ms/14,066,648B. All three verify300 targets; writes additionally verifysum300. The existing immutable baseline measurements were68,313.436ms/58,133,836,504B read and78,357.645ms/58,265,850,408B MATCH SET; no baseline MERGE number is claimed. These are workload-specific cumulative allocations and single large-workload samples, not RSS or production guarantees. n156-frozen-candidate-large.log and n156-frozen-keyed-{read,match_set,merge_set}.cpu preserve evidence.

The final lexical inventory contains4,782 reviewed entries; patternRowPlan.bind is now the additional shared materialization wrapper with public branch/action and captured-value lifetime controls. Generated stored-entity census and ordered-write checks passed24.301s on the final materialization source. No source assertion, approved lifetime caller, thirteen rollback pin or checker policy was weakened. Complete strict suites are the final gate.

## Complete-package malformed-envelope correction

The first frozen-head gate6c282d9ce reproduced TestCreateHelpers_ParsersAndValidators line100: a truncated `(n:Person {name:'x'` returned nil from the property-map validator. The scoped scanner preserved an unmatched opening parenthesis, hiding the malformed map. Original assertions remain unchanged. The shared envelope owner now removes an opening node envelope independently of its closing parenthesis, so the same scoped map scanner/validator sees and rejects incomplete maps; no fallback scanner is added. Public CREATE/MERGE malformed statements already rejected at syntax admission and remain rejected without writes; nested-map dynamic labels remain supported. Scoped worker2d87e67f5e35d88dd9d896a93b328253df491d27 passed focused normal1.345s and race3.490s after fail-first1.211s. Parent reviewed and integrated the two-file correction.

The incomplete6c282d9ce five-package run was explicitly canceled for that known regression; none of its unfinished jobs counts as a package pass. Logs and failure events are retained as n156-gate1-*.jsonl plus n156-gate1-cancellation.json;1.7GiB of only that canceled runner's generated data/binaries was deleted without archives. A fresh gate will qualify the corrected integrated source. The earlier benchmark's well-formed input path has identical prefix/suffix tests, scanner and allocations; only malformed opening-envelope normalization changes. Its measured head remains863df89ae rather than being relabeled as the later head.

## Plane retrieval correction

All three actual items were found in the separate native Intake population:785 entries fetched in40 complete pages of20 (the ordinary project list contains only340 accepted items). Item IDs: N152-425=eca5bec4-0d38-43f4-8e95-d00563b68d25; N152-1039=c393c8b5-419e-4c13-afcc-9f041d8b36de; N152-1062=19f889cd-eb46-4802-9b26-9907b84f4d12. The complete current descriptions match the supplied report and explicitly confirm1062 is already repaired. No duplicate issue was needed. PQL/workspace-global/archive routes are unsupported on this edition; list Intake client-side with bounded page sizes (a100-entry payload exceeds the tool's16MiB line limit). Intake GET/retrieve works, but accepting425/1039 through the advertised update action returned404; readback still shows pending/Triage. No workflow transition is claimed.

## Complete-package current-identity retention correction

The17f6a881b gate completed: storage PASS1018.698s, Cypher PASS1196.107s, HTTP/server PASS1396.690s, nornicdb PASS635.678s, focused races PASS371.083s, strict censuses/lexical PASS884.024s and vet PASS18.023s. Bolt had one failure among26,677 passing cases: TestBoltLockedNodeFollowsPeerCorrection expected the documented conservative Outdated at COMMIT, but received success. It had read correct fresh data through locked adjacency; materializing graph identity/topology into a scalar list incorrectly treated current-read identity authority as own-write protection. This gate is NOT a complete pass. Exact results/logs are retained as n156-gate2-*.

Scoped correction8b6e1f4b6923faf0541020fbd99b30b83a10450e adds a current-only authority bit to the existing source tuple padding. Canonical native row/path/observation producers stamp it, both source-set representations preserve it on merge, and required/scalar/control consumption demotes it before freezing the dependency. Canonical live-image/gate certification clears that restriction only after accepted refresh and never for frozen values. No new source lock, body copy, ID-global lookup or expression reevaluation is added. Architecture-neutral reflect comparison confirms unchanged tuple size. The original Bolt assertion is unchanged. Fail-first n156-bolt-current-image-before.log FAIL0.997s; final focused normal Cypher2.294s/Bolt12.357s and race7.608s/34.619s all exit0. Parent reviewed the actual three-file change and will qualify the integrated final source anew.

## Final authority-complete performance qualification

Measured production source34e1b5108 after the current-only identity correction; immutable baseline193dbbac8. Same serial machine/toolchain/settings,2,000 operations and3 control samples, CPU profiles for both arms. All control and report-shaped workload processes exited0. This supersedes the earlier control table for the final source.

| Workload | Base microseconds | Candidate microseconds | Latency change | Base B/op | Candidate B/op | Base allocs | Candidate allocs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| create_set | 88.435 | 91.873 | +3.89% | 30479 | 31218 | 398 | 409 |
| create_ref | 78.735 | 83.664 | +6.26% | 30720 | 32961 | 432 | 460 |
| create_async | 107.522 | 110.491 | +2.76% | 32901 | 32991 | 492 | 493 |
| create_async_rel | 156.195 | 160.202 | +2.57% | 54529 | 54620 | 836 | 837 |
| create_async_multi | 155.037 | 158.220 | +2.05% | 53006 | 53093 | 826 | 827 |
| match_set_multi | 77.429 | 84.039 | +8.54% | 47292 | 51972 | 422 | 480 |
| match_set_map | 84.400 | 90.271 | +6.96% | 48285 | 51552 | 424 | 466 |
| merge_set | 75.826 | 79.058 | +4.26% | 34608 | 34977 | 418 | 423 |
| match_create_set | 92.937 | 97.148 | +4.53% | 39008 | 40028 | 497 | 510 |
| BenchmarkMutationSourceReadOnlyGroups | 3739.732 | 3824.855 | +2.28% | 6368378 | 6368387 | 45013 | 45013 |

Largest small-write cost: MATCH SET multiple assignments77429→84039ns (+6610ns,+8.54%),47292→51972B (+4680B). This is disclosed actual-value/admission validation overhead. The current-only authority bit retains the same tuple size and introduces no body/vector payload copy. Read-only grouped allocation count stays45,013; bytes are effectively unchanged and median latency rises2.28%. No benchmark assertion or budget is waived by these measurements.

Final report-shaped200k/40k/8k samples with independent300-counter readback: read6.790ms/4,954,976B; MATCH SET23.474ms/14,147,128B; MERGE SET23.387ms/13,726,232B. Baseline read68.313s and MATCH SET78.358s remain the immutable earlier measurements; no baseline MERGE measurement or population-wide RSS claim is made. Logs/profiles: n156-final-proof-{baseline,candidate}-controls.* and n156-final-proof-candidate-large.log plus n156-final-proof-keyed-{read,match_set,merge_set}.cpu.

Authority-complete lexical discovery remains exactly4,782 reviewed entries with identical mechanisms/shared classifications; no manifest change is needed. Census generation plus ordered-write enforcement passed24.709s and produced no artifact change. Final integrated package/race/strict qualification follows on the committed source below.

## Final frozen-head local gate

All eight local groups passed on 247f4a6f788eace21e83dd7d81a0325992eaea70 against immutable 193dbbac8d83adaa9c673f05a11441dbce71d4d6: nornicdb 649.932s, bolt 787.111s, race 288.771s, vet 13.896s, storage 1025.824s, cypher 1142.220s, server 1384.769s, censuses 769.012s. Exact commands, test-event counts and skips are in validation.md. Logs/results remain under /private/tmp/n156-certified-*. No canceled or earlier failing run substitutes for these results. PR #2506 opened optimistically; final evidence supersedes its progress comment. GitHub administrator-gated CI and duplicate advisory remain pending, not passed. Subsequent qualification-only documentation updates leave tested source and verification inputs identical.

## Completed-resource cleanup

Eight completed task worker/baseline/audit checkouts were removed with git worktree remove after all final checks completed and no active consumers remained. Nine identified task benchmark binaries and the completed verifier generated-data directory were deleted without archives. Required original failures, CPU profiles, reports and final check logs are retained. The active PR checkout and unrelated primary-checkout changes remain untouched. Five consolidated worker branch refs were retained because safe branch deletion reports them not merged (the PR consolidates their accepted changes); no force deletion was used. Docker is unavailable at its local socket, so image inspection/cleanup is deferred; this task created no known Docker images. Shared Go cache cleanup was requested only after confirming there were no active Go/test/compiler processes.
