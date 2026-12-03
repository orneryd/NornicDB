# N152-598: one-step encrypted legacy WAL upgrade

- [x] Pull the live Plane item and reproduce the reported plaintext-frame rejection.
- [x] Scope plaintext validation to authorized V4 upgrades.
- [x] Verify wrong key and corrupt WAL fail without changing source bytes.
- [x] Verify converted WAL requires a key and retained data survives restart.
- [x] Run NornicDB package and focused storage encryption checks; full storage suite hit its default 10-minute timeout in an existing oversized WAL test.
- [ ] Exercise v1.5.0, v1.5.1, and v1.5.2-hotfix source stores, clean and killed.
- [ ] Verify snapshot conversion and backup/recovery on historical fixtures.
- [ ] Open PR against release/v1.5.4, link Plane, and record exact skips.
