# N152-348 stored node metadata bounds

- [x] Reproduce a large allocation from a truncated metadata map with a bounded fixture.
- [x] Check length-prefixed map capacity against the stored bytes before allocating. Keep generic value decoding and small maps compatible.
- [x] Pass focused allocation, stored payload compatibility and embedding metadata checks.
- [ ] Complete storage package and CI checks.
