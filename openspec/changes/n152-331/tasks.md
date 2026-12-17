## Large node embedding metadata

- [x] Verify named-vector Qdrant and CSV imports on the release branch.
- [x] Reproduce synthetic chunk metadata on an oversized document without chunks.
- [x] Keep chunk-free bodies inline without claiming any separate chunks.
- [x] Compare transaction, direct and reopened reads, including explicit metadata.

- [x] Use one chunk-detachment implementation for V1 and tokenized writes. Preserve caller metadata and match replay sizing.
