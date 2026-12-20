# N152-651 relationship equality index

- [x] Route auto-commit managed views through the existing relationship equality lookup (#2442).
- [x] Let unrelated writes and retained-index lookups proceed during a cold build (N152-839).
- [x] Maintain retained indexes for acknowledged write-behind commits and decay-filtered views (N152-911).
- [x] Prevent older buffered replay from replacing newer acknowledged relationship membership.
- [x] Stop the 17th definition from evicting one of the retained 16 (N152-840).
- [ ] Eliminate the first-write cold scan of a populated relationship type after restart (N152-839).
- [ ] Choose and qualify a memory-safe retention policy for more than 16 active definitions (N152-840).
- [ ] Qualify transaction lookup under write-behind and decay with pinned snapshot semantics (N152-911).
- [ ] Finish full storage package, duplicate review, and combined release verification.
