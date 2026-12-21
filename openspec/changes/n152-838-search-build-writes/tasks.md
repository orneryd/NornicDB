# N152-838 family

- [x] Reproduce a write event scheduling a second build while a rebuild runs (N152-952).
- [x] Reproduce one waiting goroutine per write event (N152-763).
- [x] Deduplicate the build task and let the coalesced refresh wait for an external rebuild.
- [ ] Resolve writes that still wait on the search build for unknown dimensions, budgets, or non-snapshot engines (N152-838).
- [ ] Resolve shutdown refresh work that rebuilds an index the stop discards (N152-909).
- [x] Run affected package, race, and public-path checks for the two implemented subcases.
