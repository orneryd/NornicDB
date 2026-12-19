# N151-51

- [x] Reproduce on release/v1.5.6 at 6085a82b8. A concurrent flush can finish persistence while another flusher is still dispatching the callback. A nonblocking read failed twice with delivery held back.
- [x] Run TestBufferedFlushPreservesQueryViewAndCacheRevision with two flushes and hold the first listener until the second flush returns.
- [ ] Verify the combined release after integration.
