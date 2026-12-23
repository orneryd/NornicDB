# Encrypted recovery source contract

- [x] Reproduce the obsolete snapshot-only failure expectation.
- [x] Verify full-journal and snapshot-plus-journal recovery preserve data, payload and schema across reopen.
- [x] Verify unavailable sources, wrong keys and tampered journals fail closed without moving the original store.
- [x] Complete the database package (624.580 s) and independent recovery race checks (59.833 s).
- [ ] Publish the release CI fix and review its duplicate findings.
