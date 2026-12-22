# N152-118 reranked graph cursors on release/v1.5.6

- [x] Reproduce every reported fail-first shape on release head `c5a835ed6`. The 101, 260 and 1,000 node queries and mixed 130+129 graph query each stopped at 100 on both parsers. The corrected baseline test submitted 400 provider inputs per full query.
- [x] Reuse the ranked continuation's bounded rerank windows and memo for graph candidates, preserving kind-qualified IDs, mixed result fields, provider failure fallback and caller `maxResults`.
- [x] Prove that every eligible hit is delivered once, no hit is submitted to the reranker twice, a failed later window keeps fused order, and `maxResults` caps the stream. Exact-c5 focused candidate check passed on both parsers.
- [x] Prove that restricted node and relationship properties never reach the reranker, including later cursor windows and a failed scoped edge reread. Both public FGAC controls passed on both parsers.
- [x] Compare provider work on the same public paging fixture: the candidate delivered and submitted 101, 260, 1,000 and 259 distinct hits, while the baseline submitted 400 but returned only 100. Direct one-page graph search retains its original `rerankGraphPool` owner; no comparable latency result is claimed because the baseline returns fewer hits.
- [x] Run final integrated focused public and race checks and the complete `pkg/search` package against release base `e6fa86e5c`. Both parsers passed. The optional bounded full `pkg/cypher` inventory stopped after three complete groups: 1,144 passed, seven skipped, 16 groups and split NOR79 unexecuted. CI duplicate review and PR-head result comment remain pending until the PR opens.
- [x] Verify the graph cursor guide's distinction between one-page reranking, per-cursor provider windows and the whole-stream `maxResults` cap. `docs-site` build and 40 tests passed with `VERIFY_BASE=origin/release/v1.5.6`.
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
