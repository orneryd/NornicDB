# N152-1030 — Pattern comprehension inside APOC list sorting

- [x] Reproduce both operand orders on the release branch with both parsers.
- [x] Admit the outer list concatenation without admitting a top-level relationship pattern.
- [x] Verify sorted rows, the empty-match case, ordinary concatenation, and the existing `WITH` form.
- [x] Run focused parser and public Cypher regression checks with the race detector.
- [ ] Verify the rebased PR head with the affected Cypher package check.
- [ ] Review the duplicate-check result and current PR head checks before readiness.

The focused baseline failed with `could not evaluate expression` for both
`apoc.coll.sort` operand orders. The fix retains the existing expression owner
and scans relationship tokens only at the outer expression level.
