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
- [ ] Continue draft qualification: resolve sparse-count timing uncertainty and measure equality-owner reuse from the actual CI advisory. Neither is dismissed or represented as complete; full release verification remains later.
