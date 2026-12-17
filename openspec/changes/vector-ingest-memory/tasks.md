# Vector ingest memory on the v1.5.5 release

- [x] Confirm the release and upstream benchmark inputs.
- [x] Compare identical Qdrant gRPC traffic and isolate live heap, transient allocations and mapped memory.
- [x] Reproduce unnecessary retention with an automated regression.
- [x] Correct the owner while preserving result, visibility and durability semantics.
- [x] Repeat the paired controls and affected package checks.

## Shared indexing and cache follow-up

- [x] Profile retained memory with lexical indexing enabled and disabled.
- [x] Reproduce the per-term descriptor overhead and eager named-vector copies.
- [x] Check restricted fields, checkpoint compatibility, detached cache hits and durable reads.
- [x] Compare both fixes in the same server and run the affected packages and race checks.
- [x] Record the remaining gap and prepare one release PR for review.
