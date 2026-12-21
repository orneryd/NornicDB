# N152-200 / N152-597 — Bound open vector update retention

- [x] Reproduce the 258-node, four-statement update against the v1.5.6 release head.
- [x] Profile retained live bytes while the transaction is open.
- [x] Reuse the write target's private first decode and retain a digest instead of encoded chunk bytes.
- [x] Keep count-only captures private and preserve detached public and full-observer images.
- [x] Compare serial release-head and changed-head workloads on this machine.
- [ ] Complete focused ownership, recovery, race, and package checks.
- [ ] Review the CI duplicate result and report release verification separately.

## Measured result

On Mac14,6 with 32 GiB RAM and Go 1.27.4, the same 258-node workload kept
6,058 unchanged 2,048-dimensional vectors (47.3 MiB raw). Each run used a
fresh server, default WAL, full-text and vector search, and the same property
shape. No other benchmark was active during the serial comparison.

| Measure | Release head, two runs | Changed head, two runs |
| --- | ---: | ---: |
| Heap retained while transaction is open | 225–226 MiB | 115–116 MiB |
| Commit allocation | 194–195 MiB | 194–196 MiB |
| Commit time | 1,274–1,431 ms | 1,274–1,747 ms |
| Sampled process peak RSS | 1,900 MiB | 1,813 MiB |
| Vector readback | 6,058 updates verified | 6,058 updates verified |

The changed-head live-heap profile attributes 47 MiB to one decoded vector
image. The remaining 64 MiB is largely nonvector property lists, node-frame
bytes, and strings. The prior encoded chunk copies and separate memo vector
copy no longer appear. This addresses retained vector duplication; it does
not claim to eliminate other payload or WAL framing costs.

The commit allocation profile still attributes 59 MiB to the semantic
transaction encoder reservation and 54 MiB to the WAL envelope. Those are
separate copies of the encoded transaction's property payload, and their
recovery and registered-encoder contracts need independent qualification
before changing them. The test harness's earlier two-times-raw-vector budget
still fails for commit allocation; that failure is reported rather than waived.

The lab harness printed zero for macOS RSS, so a separate 100 ms process
sampler measured the 258-node run. On two smaller serial controls the sampled
peak was 825 versus 822 MiB at 86 nodes and 1,387 versus 1,323 MiB at 172
nodes. The 172-node run included variable background compaction allocation;
these process peaks establish only this matched single-client fixture. Both
the release and changed heads still fail the harness's old commit-allocation
assertion, and the concurrent full-size case remains unmeasured here.
