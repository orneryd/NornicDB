# NOR-42 — Check indexed relationship MERGE across store restarts

- [x] Inspect the shared declared relationship equality and current-read owners.
- [x] Check first-write MERGE with and without an index after reopen on both parsers.
- [x] Reopen again to check persisted WHERE results, absence and retained index declaration.
- [ ] Verify the integrated release after merge.
