# Rollback compensation proof record

- [x] Reproduce both stale-record release CI failures.
- [x] Compare all reachable changes against e6fa86e5 and verify thirteen source pins and both callers remain unchanged.
- [x] Verify nil-journal compensation bypasses the changed WAL branch and cache/oracle changes preserve its lifetime.
- [x] Complete focused positive/mutation controls and the full capture census package (623.135 s).
- [x] Publish the initial release repair and review its exact-head duplicate result (no Go functions).
- [x] Reproduce the two additional release CI inventory failures.
- [x] Review eight added WAL decoder/repair wrappers and four changed shared-reach flags against #2494; retain every previous member and obligation.
- [x] Review both Open recovery call sites and the common registered-handle cleanup owner; update only the one-to-two call count.
- [x] Complete independent lexical package and all 59 fixture-package tests after the metadata corrections.
- [x] Push the expanded inventory repair; independent focused installed-record/nil-context checks passed (399.004 s).
- [ ] Inspect the final bookkeeping head's exact-head duplicate result.
- [ ] Complete combined release verification after integration.

The lexical delta is 4,756 → 4,764 (eight additions, no removals),
not a reduction. Existing scanner and fixture assertions are unchanged. The
new recovery call in db.Open registers the rebuilt handle before later fallible
work, and Open retains its deferred db.Close error cleanup.
