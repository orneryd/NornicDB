# N145-19

- [x] Reproduce on release/v1.5.6 at 6085a82b8. An early test exit registered hook cleanup ahead of service shutdown in execution order. A paused worker saw the hook retired before it joined in four of four controlled exits.
- [x] Run TestHNSWBackgroundBuildCancelledByOwner with the race detector and a local overlay that exits after parking the worker before installation.
- [ ] Verify the combined release after integration.
