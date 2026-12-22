# N152-118 reranked graph cursors on release/v1.5.6

- [ ] Reproduce every reported fail-first shape on release head `c5a835ed6`. The 101, 260 and 1,000 node queries each stopped at 100 on both parsers; the mixed 130+129 shape remains to be run on the baseline after correcting its fixture. The candidate already passes that shape.
- [x] Reuse the ranked continuation's bounded rerank windows and memo for graph candidates, preserving kind-qualified IDs, mixed result fields, provider failure fallback and caller `maxResults`.
- [x] Prove that every eligible hit is delivered once, no hit is submitted to the reranker twice, a failed later window keeps fused order, and `maxResults` caps the stream. Exact-c5 focused candidate check passed on both parsers.
- [x] Prove that restricted node and relationship properties never reach the reranker, including later cursor windows and a failed scoped edge reread. Both public FGAC controls passed on both parsers.
- [ ] Compare the affected graph paging workload and reranker calls before/after without materially regressing non-paged graph search.
- [ ] Run focused and affected-package checks, duplicate review, and PR-head result reporting against the final release base.
- [ ] Verify the graph cursor guide's distinction between one-page reranking, per-cursor provider windows and the whole-stream `maxResults` cap.
- [ ] Complete combined release verification after merge.

## Duplicate review

The merged graph cursor PR #2311's CI comment identified
`startTextContinuation` as the existing continuation owner and
`chunkSearchOptions`/`searchResultID`/`graphResultKey` as shared owners.
This change extends `startTextContinuation` and its existing
`applyContinuationRerank` memo, uses `graphRerankContent` for the graph
candidate text already used by direct search, and retains the existing
kind-qualified ID helpers. It adds no second graph reranker or cursor
registry. `rerankGraphPool` remains for a single direct graph response: its
bounded TopK result is that request's contract. A cursor needs stable
accepted windows across later pulls, which the existing continuation memo
owns; routing those pulls through `rerankGraphPool` caused this truncation.
Review the final PR-head CI duplicate comment before readiness;
no local checker verdict has been claimed.
