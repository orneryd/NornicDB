# N152-651 relationship equality index

- [x] Route auto-commit managed views through the existing relationship equality lookup (#2442).
- [x] Let unrelated writes and retained-index lookups proceed during a cold build (N152-839).
- [x] Maintain retained indexes for acknowledged write-behind commits and decay-filtered views (N152-911).
- [x] Prevent older buffered replay from replacing newer acknowledged relationship membership.
- [x] Stop the 17th definition from evicting one of the retained 16 (N152-840).
- [x] Rebuild declared relationship indexes before serving queries after restart, including standalone RANGE declarations (N152-839).
- [x] Bound retention to 16 active definitions, keep the complete-scan fallback beyond the bound, and free a dropped definition's slot without evicting survivors (N152-840).
- [x] Qualify transaction lookup under write-behind and decay with pinned snapshot semantics (N152-911).
- [ ] Finish full storage package, duplicate review, and combined release verification.
