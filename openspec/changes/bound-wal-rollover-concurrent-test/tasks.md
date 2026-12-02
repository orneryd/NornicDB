# Bound concurrent WAL rollover test background work

- [x] Reproduce the isolated timeout on the release base and PR #2069 head.
- [x] Keep all existing rollover, sequence, checkpoint, and snapshot assertions.
- [x] Stop each background loop after its required overlapping call completes.
- [x] Run the isolated four-case test after the change.
- [x] Run the full storage package: 740.580 seconds with a 15-minute timeout.
- [ ] Open the release fix PR, link it from #2069, and check CI.
