# N152-1030 — Pattern comprehension inside APOC list sorting

- [x] Reproduce both operand orders on the release branch with both parsers.
- [x] Admit the outer list concatenation without admitting a top-level relationship pattern.
- [x] Verify sorted rows, the empty-match case, ordinary concatenation, and the existing `WITH` form.
- [x] Check that a bound nested bare relationship pattern remains a SyntaxError both directly and inside `apoc.coll.sort`, under Nornic and ANTLR. The bound-pair control succeeds.
- [x] Reproduce the adjacent admission regression on the rebased branch: nested bare patterns and `(n){.a}` incorrectly passed `expressionTextAccepted`; public invalid-input controls still rejected them.
- [x] Verify the corrected guard rejects bare nested patterns and map projections while admitting nested valid pattern comprehensions, quoted/commented text, and nested valid comprehensions in the focused test.
- [x] Check one known-type SyntaxError and one stored-value TypeError composed inside `apoc.coll.sort` on the public path under both parsers; the existing evaluator returns the established error classes.
- [x] Run focused parser and public Cypher regression checks with the race detector.
- [x] Rerun the two-parser public regression on the rebased worktree from release `8912972758c9`; both parser subprocesses and the negative controls passed.
- [x] Rerun public and direct admission regressions on committed head `cd72b4a79` against `47918666689c`; both parsers and the direct lexical controls passed.
- [x] Rerun focused race on committed head `cd72b4a79`; both parsers and direct admission controls passed.
- [x] Verify committed head `cd72b4a79` with the complete affected `pkg/cypher` inventory: 7,219 passed, 44 test-declared skips, and all 12 isolated NOR79 cells passed with no unaccounted top-level test.
- [x] Compare admission costs with five matched 300 ms M2 Max benchmarks and CPU profiles: ordinary input moved +3.4% within overlapping run ranges, valid comprehension −4.5%, and invalid nested bare pattern −69.8%; allocations did not increase.
- [x] Review the CI duplicate-check comment on head `cd72b4a79`: no findings
  against release base `479186666`, with the shared expression owner retained.
  No inline review threads or submitted reviews were present.

The original focused baseline failed with `could not evaluate expression` for
both `apoc.coll.sort` operand orders. The repair retains the existing expression
owner and exempts only recognized pattern-comprehension heads from the pattern
token exclusion; bare nested patterns remain excluded.
The package inventory ran in 19 guarded fresh-process groups plus 12 separate
NOR79 cells because combining the latter in one process exceeded the 12 GiB
RSS guard on an unrelated draft. The PR verification comment records the
manifest and local evidence paths; the guarded incomplete run is not a pass.
