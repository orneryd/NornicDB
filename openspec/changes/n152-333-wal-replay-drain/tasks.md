# Write-behind ordering during WAL replay

- [x] Reproduce a later physical WAL write losing to a preceding rotated generation.
- [x] Use the existing write-behind drain at the physical replay boundary.
- [x] Verify replayed body, derived counts, and write-behind-off recovery.
- [ ] Complete storage package checks.
- [ ] Qualify historical images independently of missing journal data.
