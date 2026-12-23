# N145-31

- [x] Reproduce on release/v1.5.6 at 6085a82b8. The disabled WAL fixture leaked process state into the next test. Other toggles in the same file changed state globally or reset unrelated flags.
- [x] Run TestWAL_FeatureFlagIntegration and TestWAL_Append with the disabled fixture followed by journal and embedding controls.
- [ ] Verify the combined release after integration.
