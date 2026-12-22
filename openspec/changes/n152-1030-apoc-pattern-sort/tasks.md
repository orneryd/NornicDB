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
- [x] Rerun public and direct admission regressions on the corrected source against `47918666689c`; focused test passed. Final committed-head rerun remains pending.
- [ ] Rerun focused race on the final corrected head.
- [ ] Verify the rebased PR head with the affected Cypher package check.
- [ ] Review the duplicate-check result and current PR head checks before readiness.

The original focused baseline failed with `could not evaluate expression` for
both `apoc.coll.sort` operand orders. The repair retains the existing expression
owner and exempts only recognized pattern-comprehension heads from the pattern
token exclusion; bare nested patterns remain excluded.
