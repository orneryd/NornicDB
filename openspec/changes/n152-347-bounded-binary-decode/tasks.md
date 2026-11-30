# N152-347 stored binary payload bounds

- [x] Reproduce the oversized read request with a small, truncated binary value fixture.
- [x] Validate that the declared payload fits in the remaining stored bytes before allocation, using the existing property decoder's bounds check.
- [x] Pass focused codec and projected node tests.
- [ ] Finish the full storage package suite and PR checks.
