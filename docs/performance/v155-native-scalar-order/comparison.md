# Native scalar ordering and shared exact numeric equality

Current release comparison: integer/string ordered windows are 31.18%/35.04% faster and dense graph ordered top ten is 17.45% faster on this Mac. A refined shared numeric owner also removes duplicated equality logic without the tiny-integer regression of the first reuse proposal. Sparse COUNT's earlier +5.48% shift did not reproduce on the integrated release base: the longer median delta is +0.07%. Final correctness qualification is recorded below; no full release-verifier pass is claimed.

## Actual CI duplicate dispositions

The [CI advisory](https://github.com/orneryd/NornicDB/pull/2101#issuecomment-7474139614) scanned b06ea2fe3 against indexed 069a767e0. Both named candidates were inspected in current source after rebasing onto release b01fbe4f9, which includes merged #2099/#2100.

| Candidate | Disposition | Concrete boundary and verification |
| --- | --- | --- |
| compareCypherIntegers / cypherNumericEquality | Reused | Numeric equality now calls compareCypherNumbersExactly and tests its sign for zero. The one integer comparison owner retains each canonical Number representation once per operand. Exact signed/unsigned rules, named widths, float refusal and handled flags are preserved. Direct and public equality controls plus paired owner/query measurements support the selection. |
| compareValuesForSort / compareForSort | Removed unused alternate | Complete repository symbol search found one definition and 11 calls in a helper test, with no production caller. The old boolean/null-first/formatting helper is not interchangeable with Cypher's three-way/null-last/type-ranked owner. It is deleted, along with its unused fmt import; the 11 assertions now exercise the actual production owner and its established null-last semantics. No runtime caller or sorting policy is redirected to the legacy contract. |

Native int64/string ordering still dispatches to the existing compareInt64/compareStrings leaves after null handling. Mixed and named values retain the general numeric/type owners. Float NaN and signed-zero rules remain unchanged. Sorting is still stable, cancellable and materialized; no heap algorithm, API, storage format, configuration or result-ownership change is introduced.

## Matched current-release comparison

Base `b01fbe4f9454fd0a165bbfb1008c130eeac64d95`; candidate runtime/test head `6ce9cf3b856d22b3fab5b0df1996424e9949b52a`. Apple M2 Max, Darwin arm64, Go1.27.4, `noui,nolocalllm`, Nornic parser, query cache disabled, canonical namespaced in-memory Badger. Baseline overlays the exact release originals of executor_subqueries.go,value_equality.go,value_ordering.go and match.go. Both binaries contain the same input/oracle fixtures. The graph fixture now comes directly from merged #2099, with identical deterministic physical IDs.

Four serial CBBC arms, 1s per cell,cover 13 workloads and 52 measured cells. Every cell validates output before/after timing; scalar windows and equality queries also check every returned value inside timing. Graph oracles assert complete path identities, connectivity, properties, cardinality and ordered top ten.

All times below are µs/op; lower is better. Allocation counts are identical for every cell; allocated-byte differences are below 0.001%. Bytes/op measures allocation traffic,not peak live heap or RSS.

| Workload | Release median µs | Candidate median µs | Change |
| --- | ---: | ---: | ---: |
| Graph sparse/count | 708.190 | 697.462 | -1.51% |
| Graph sparse/full_paths | 740.779 | 739.152 | -0.22% |
| Graph sparse/ordered_top10 | 983.422 | 884.136 | -10.10% |
| Graph dense/count | 9209.301 | 9545.514 | +3.65% |
| Graph dense/full_paths | 10214.141 | 10357.291 | +1.40% |
| Graph dense/ordered_top10 | 15526.257 | 12816.550 | -17.45% |
| Ordered window int64 | 1375.536 | 946.704 | -31.18% |
| Ordered window float | 1522.591 | 1455.667 | -4.40% |
| Ordered window string | 1526.300 | 991.468 | -35.04% |
| Equality query integer | 555.419 | 572.415 | +3.06% |
| Equality query float | 600.835 | 598.308 | -0.42% |
| Equality query mixed | 616.231 | 615.870 | -0.06% |
| Equality query text | 584.393 | 558.080 | -4.50% |

Derived serial throughput for integer windows,string windows and dense ordered graph queries is 727→1056, 655→1009, 64→78 queries/s respectively. These are reciprocals of the measured per-operation means,not a concurrent server load test.

## Longer controls and sparse COUNT investigation

Three complete serial BCCB blocks, 2s per cell,give six observations per arm for each of seven workloads (84 measured cells). This is a separate predeclared longer cohort,not additional repetitions selected only for a favorable result.

| Workload | Release median µs | Candidate median µs | Change |
| --- | ---: | ---: | ---: |
| Graph sparse/count | 694.213 | 694.727 | +0.07% |
| Graph sparse/full_paths | 734.542 | 741.542 | +0.95% |
| Graph dense/count | 9240.426 | 9223.387 | -0.18% |
| Graph dense/full_paths | 10242.822 | 10200.561 | -0.41% |
| Ordered window float | 1523.360 | 1461.027 | -4.09% |
| Equality query integer | 561.882 | 557.404 | -0.80% |
| Equality query text | 561.889 | 566.887 | +0.89% |

The COUNT/full-path and unchanged public equality control medians are within 1%,with overlapping ranges. Float ordering also benefits from reduced work rejecting noninteger pairs in the shared numeric owner; its median is 4.09% lower,with overlapping ranges. Observed ranges:

- ExpansionMatrix/sparse/count: 685.164–718.748 µs baseline; 691.434–747.620 µs candidate.
- ExpansionMatrix/sparse/full_paths: 728.648–742.622 µs baseline; 733.475–777.153 µs candidate.
- ExpansionMatrix/dense/count: 9148.028–10518.713 µs baseline; 9154.292–9459.918 µs candidate.
- ExpansionMatrix/dense/full_paths: 10082.515–11675.351 µs baseline; 10107.674–10307.204 µs candidate.
- OrderDispatchPublic/float: 1505.849–1571.291 µs baseline; 1452.964–1567.184 µs candidate.
- EqualityPublic/integer: 554.531–606.188 µs baseline; 553.387–579.327 µs candidate.
- EqualityPublic/text: 556.889–569.758 µs baseline; 557.672–583.810 µs candidate.

Sparse COUNT is 694.213 versus 694.727µs (+0.07%); the earlier +5.48% control shift on older base 069a767e0 did not reproduce in this current-base cohort. Matched sparse-COUNT CPU/allocation profiles were recorded separately from unprofiled acceptance samples. macOS background work was present. Overlap is not proof of universal equivalence; these mean timings do not establish quiet-host p95/p99, persistentIO, peak-memory, restricted-search or other-platform behavior.

## Why the refined reuse candidate was selected

The first correct reuse proposal simply removed the integer equality switch and called the existing exact owner. It preserved every oracle and reduced noninteger work,but its integer-owner medians rose 12.93–29.03%. That cost was investigated before selecting an implementation. The shared integer comparator previously called signed and unsigned readers separately,decoding each input twice. Retaining the canonical Number value reads each operand once without changing its conversion or comparison policy.

Two separate matched four-arm cohorts each cover 15 typed-owner cases plus 4 public-query cases (76 measured cells per cohort). Each column below reports its own matched baseline→candidate pair; the baselines are not pooled across cohorts. Times are ns/op. All owner cases allocate 0 bytes/0 objects.

| Owner case | Direct reuse, own baseline→candidate | One-read reuse, own baseline→candidate |
| --- | ---: | ---: |
| signed_equal | 9.219 → 11.225 (+21.76%) | 9.191 → 6.485 (-29.45%) |
| unsigned_equal | 9.402 → 11.295 (+20.13%) | 9.308 → 6.486 (-30.32%) |
| mixed_integer_equal | 12.420 → 16.025 (+29.03%) | 12.365 → 8.875 (-28.22%) |
| named_signed | 14.485 → 16.935 (+16.91%) | 14.115 → 9.117 (-35.41%) |
| integer_float_boundary | 40.400 → 27.095 (-32.93%) | 37.985 → 21.315 (-43.89%) |
| float_equal | 41.225 → 29.430 (-28.61%) | 40.355 → 23.075 (-42.82%) |
| text | 51.725 → 35.325 (-31.71%) | 53.030 → 26.235 (-50.53%) |

Every refined owner median improves 28.22–50.53%. Its four public-query medians range -0.88% to+1.48%; the integrated release comparison and longer controls above qualify the actual final source. Public int64 equality already has an unchanged fast path,so that case is a control; mixed/float queries and typed-owner cases exercise the consolidation. CPU profiles include baseline/direct/refined integer cases and paired public float queries; profiled timings are not pooled into unprofiled samples.

## Correctness and review

TestV155NumericEqualityReuseContract checks both equality and handled flags in both operand directions,including signed limits,adjacent integers above 2^53,maximum unsigned values,mixed sign,named integers,int/float precision,NaN,infinity,signed zero,text and null. TestV155EqualityPublicControls verifies all 512 expected rows for each integer,float,mixed and text parameter workload. Parameters/variables avoid literal constant folding. Existing ordering controls cover nulls,ties,Unicode,empty/prefix/NUL strings and numeric/date/duration-looking text.

Two bounded DeepSeek reviews completed 111.549s/99.838s without establishing a semantic blocker in their approved scope. Parent independently inspected the comparison leaves,Number accessors,public equality/CDC consumers and the complete retired-helper caller population,closing the reported source-access gaps. Parent also distinguishes numeric from integer recognition: floats pass ReadNumber's numeric check and are still rejected by the signed/unsigned guard. Graph retrieval was incomplete and supplies no clean graph verdict. Local duplicate execution remains omitted by maintainer instruction; CI findings are dispositioned by actual source change and evidence,not wrapper success.

## Verification and reproduction

Checked runtime/test head `6ce9cf3b856d22b3fab5b0df1996424e9949b52a` against immutable release base `b01fbe4f9454fd0a165bbfb1008c130eeac64d95`:

- Focused: 34 top-level passes,no skips/failures,3.074s.
- Focused race: 34 passes,no skips/failures,19.347s.
- Fresh complete Cypher package: 7,035 top-level passes,44 top-level plus 11 nested skips (55 skip events),zero failures,894.316s.
- Fresh complete converter package: 66 passes,no skips/failures,1.811s.
- Focused statement coverage: 100% each for cypherNumericEquality and compareCypherIntegers. This is changed-function coverage,not whole-package coverage.
- `make verify-list BASE=origin/release/v1.5.5` preview completed for the actual base. Full release verification was not run; focused/affected-package policy applies to this PR.

The PR verification comment records exact commands,all 55 skip names/reasons and documentation-check results. Later publication edits change only this report,task notes and generated docs inventory; their runtime/test inputs are compared with the checked head before pushing. Full integrated release verification remains later.

The committed equality-owner/public-query fixtures,existing expansion matrix and native ordering window fixture reproduce these comparisons. Build matched binaries before running serially; use `-run '^$' -benchmem -benchtime=1s -count=1` for the short matrix and 2s with three BCCB blocks for longer controls. Only this pertinent report is included in the PR. Raw timings,profiles,overlays and verification logs remain local evidence; generated executables and test data are removed after use without archives.

Historical qualification: earlier native-only prototypes on 06ff26bc7/069a767e0 established targeted gains and exposed the noisy control that prompted this follow-up. The initial full package run at cb87cf258 failed only NumericInputOwnership; source/consumer review registered the concrete native-pair specialization in the existing exact-hash inventory without changing the guard. Corrected 410d19329 passed the complete old-base Cypher/converter checks. Those historical results are not presented as a fresh pass of the current rebased/reused source.
