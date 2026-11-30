# N152-307 point seeks during index replacement

- [x] Reproduce the planning-to-lookup boundary on release head `355f005bb`: a committed match disappears after DROP.
- [x] Distinguish a usable index with zero hits from a lookup without a usable index, and reuse the request graph's property scan in the second case.
- [x] Verify the former failure and normal indexed reads with focused Cypher and storage checks.
- [ ] Complete both affected package suites.
- [ ] Open a PR against `release/v1.5.3` with the test and duplicate analysis status.
