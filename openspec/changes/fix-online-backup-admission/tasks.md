## N152-1057 · Keep reads and writes available during native backup

- [x] Reproduce the admission stall on release commit `93b9a7461` with native backup output paused mid-stream. After a WAL-backed commit queued for the engine lock, the next read exceeded its five-second deadline.
- [x] Use the existing Badger engine work lifetime to keep the handle open during backup. Managed Badger continues to own the read timestamp. Both path and streaming backups use this owner and retain the existing write-behind flush.
- [x] Verify that a WAL-backed commit and a later read finish while the destination is paused. During that pause restore must leave the source unchanged and Close must wait for backup. The resulting archive restores the original record and excludes the later commit. The focused run completed the scenario in 0.17 seconds.
- [x] Pass focused storage race checks. Backup and restore tests pass in the embedded DB, catalog, and HTTP server packages, including projected databases and encrypted archives.
- [ ] Complete the storage package run.
- [ ] Obtain review of the completed change.
