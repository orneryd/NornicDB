# N152-381

- [x] Reproduce on release/v1.5.6 at 6085a82b8. The census treated the node pointer as a context and tried to mutate a deleted field. The queue passes context directly to node admission.
- [x] Run WORKCENSUS_CAPABILITY_ACTUAL=1 go test ./internal/workcensus -run TestGuardedInlineField.
- [ ] Verify the combined release after integration.
