# N152-1030 — Pattern comprehension inside APOC list sorting

- [x] Reproduce both operand orders on the release branch with both parsers.
- [x] Admit the outer list concatenation without admitting a top-level relationship pattern.
- [x] Verify sorted rows, the empty-match case, ordinary concatenation, and the existing `WITH` form.
- [x] Check that a bound nested bare relationship pattern remains a SyntaxError both directly and inside `apoc.coll.sort`, under Nornic and ANTLR. The bound-pair control succeeds.
- [x] Run focused parser and public Cypher regression checks with the race detector.
- [x] Rerun the two-parser public regression on the rebased worktree from release `8912972758c9`; both parser subprocesses and the negative controls passed.
- [ ] Rerun the public regression after the later release-base advance to `47918666689c`.
- [ ] Rerun focused race on the final committed head.
- [ ] Verify the rebased PR head with the affected Cypher package check.
- [ ] Review the duplicate-check result and current PR head checks before readiness.

The focused baseline failed with `could not evaluate expression` for both
`apoc.coll.sort` operand orders. The fix retains the existing expression owner
and scans relationship tokens only at the outer expression level.
