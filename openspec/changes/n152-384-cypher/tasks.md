# N152-384

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. The test assumed the first execution would finish within one second. A delayed first sample made a correct uncached result look stale. Compare elapsed timestamps across identical requests to test freshness directly.
- [x] Run TestExecutionDeterminismFabricEmbeddedDeadline in cold processes and with a 1.1-second delay before execution.
- [ ] Confirm package and review results before integration.
