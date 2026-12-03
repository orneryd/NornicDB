# N152-598: one-step encrypted legacy WAL upgrade

- [x] Pull the live Plane item and reproduce the reported plaintext-frame rejection.
- [x] Scope plaintext validation to authorized V4 upgrades.
- [x] Verify wrong key and corrupt WAL fail without changing source bytes.
- [x] Verify converted WAL requires a key and retained data survives restart.
- [x] Run the full storage suite with an explicit 40-minute timeout (717.678 s) and full NornicDB package with a 20-minute timeout (550.991 s).
- [x] Exercise source stores from v1.5.0, v1.5.1, and v1.5.2-hotfix, encrypted and plain, clean and killed.
- [x] Verify encrypted snapshot conversion in clean and killed stores, plus backup/restore and restart, across all three source tags (18 cases).
- [ ] Open PR against release/v1.5.4, link Plane, and record exact skips.
