# N152-396

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. The file and environment loaders discarded negative values and silently kept the default. Embedded validation also accepted a negative size.
- [x] Run TestQueryCacheSizeValidation for YAML, environment, embedded settings, zero and positive overrides.
- [ ] Confirm package and review results before integration.
