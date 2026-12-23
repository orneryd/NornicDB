# Rollback compensation proof record

- [x] Reproduce both stale-record release CI failures.
- [x] Compare all reachable changes against e6fa86e5 and verify thirteen source pins and both callers remain unchanged.
- [x] Verify nil-journal compensation bypasses the changed WAL branch and cache/oracle changes preserve its lifetime.
- [x] Complete focused positive/mutation controls and the full capture census package (623.135 s).
- [ ] Publish the release repair and review the exact-head duplicate result.
