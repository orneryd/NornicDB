# Native scalar ordering dispatch

- [x] Profile public ordered graph queries before editing. Reuse existing typed compareInt64/compareStrings owners in native and general routes; use standard string comparison and remove the later redundant string branch.
- [x] Compare integer-only and native integer/string variants with identical public oracles. The refinement passes21 short-matrix cells in4 serial arms plus7 balanced-control cells in12 arms; all outputs pass. Targeted longer median gains32.35% integer,40.68% string,12.72% sparse ordered graph,16.61% dense ordered graph. Non-ordering/float control ranges overlap. No peak-memory or universal latency claim.
- [x] Native-type admission preserves null/mixed/temporal/spatial routes; inspect kind/rank and conversion owners before removing string classification. Unicode,empty/prefix/NUL,mixed-rank,numeric-boundary and tie controls pass baseline/prototype.
- [x] Repeat comparative correctness/timing on current release base069a767e after merged#2098,including updated dependency context.
- [x] Independently review current committed diff and shared-owner reuse; local duplicate execution omitted by instruction,CI analysis retained.
- [x] Fresh focused/race and complete affected Cypher package checks on the final candidate. Full release verification remains later.
- [x] Open a separate draft PR against release/v1.5.5,milestonev1.5.5,with one pertinent comparison report and exact verification record; no raw logs/profiles/data bundles.

The separate ordered-WITH row/scope correction is PR#2100; LIMIT traversal is PR#2099. They have both been rebased and passed their shared package gate. This candidate changes only scalar dispatch in the existing comparator,no sorter,storage format,configuration,API or ownership boundary.

- [x] Preserve first full-package failure:7,029 pass,1 NumericInputOwnership failure,44 skips on cb87cf258. Review and register the concrete native-pair specialization in the existing frozen-contract inventory; retain its hash guard and generic numeric/list ownership. Supplemental shared-owner worker review ended incomplete on provider length stop; parent inspected all changed consumers and did not count it as a pass.
- [x] Fresh guard/focused/race and full Cypher+convert checks after the inventory correction.

- [x] Corrected head410d19329: focused30 and race30 pass/no skips; complete Cypher7,030 pass/44 skips,converter66 pass/no skips,zero failures. Runtime/test Go source unchanged from measured cde55584b.
- [x] Continue draft qualification: resolve sparse-count timing uncertainty and measure equality-owner reuse from the actual CI advisory. Resolved by the current-base comparison and canonical-owner reuse below; full release verification remains later.

## 7 December — integrated release and CI duplicate dispositions

- [x] Rebase onto b01fbe4f9454fd0a165bbfb1008c130eeac64d95 after #2099/#2100 merged; preserve historical measurements as such.
- [x] Inspect both actual CI candidates at b06ea2fe3/indexed069a767e0 and current source. Numeric equality now calls the existing exact numeric owner. Retire compareForSort after complete symbol search found only its definition and old helper checks; migrate those checks to the real null-last ordering owner.
- [x] Compare direct reuse and one-read shared-owner variants serially with independent truth tables/public-query oracles. Direct reuse slowed integer microcases12.93–29.03%; cached canonical Number representations improve every owner median28.22–50.53%,zero allocations. Four public-query medians range-0.88% to+1.48% in the cached cohort. Raw profiles/results remain local; no raw reports added to the PR.
- [x] DeepSeek read-only equivalence review completed111.549s. Parent closed missing compareInt64/source-consumer checks; graph retrieval incomplete. Distinguish unchanged equality outcomes from reduced work on noninteger pairs.
- [x] Current-base release/candidate public graph/ordering/equality matrix and longer control qualification,all serial.
- [x] Fresh integrated focused/race and complete Cypher+converter checks. Publication records both explicit CI dispositions and exact verification evidence on #2101.

- [x] Final current-base qualification at6ce9cf3b8: focused34/race34 pass without skips; Cypher7,035 top-level passes,44 top-level+11 nested skips,zero failures; converter66 pass/no skips. Both changed numeric functions have100% focused statement coverage. The136-cell integrated short/long cohort passes every oracle; sparse COUNT+0.07%,other count/full-path/equality controls within1%. Documentation outcomes and publication references are recorded in the PR verification comment.
- [ ] Full integrated release verification and the existing post-experiment production memory/recovery addendum remain separate release gates.
