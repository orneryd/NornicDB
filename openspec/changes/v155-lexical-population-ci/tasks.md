# Release CI lexical-population review

- [x] Reproduce the release make-test/other failure locally at c3b3e0fb1.
- [x] Run explicit existing discovery and compare every path/function, mechanism and shared flag.
- [x] Audit the only addition: traverseChainedGraphYield from merged #2094; no removals or changed classifications.
- [x] Review existing traversal/prefix owners and public contract tests; add a reviewed shared-source entry without changing the extractor or assertions.
- [x] Affected internal/cyphertext package passed uncached in 4.093 s; four targeted public Cypher cases passed in 1.219 s. Fresh JSON reruns passed in 2.870 s (41 top-level) and 1.224 s (4 top-level), respectively, with no skips or failures.
- [x] Open PR #2096 against release/v1.5.5 with the focused/package gate; exact head/base and skips are in the PR result comment.

Full local discovery reproduces CI exactly: 4561 entries versus 4560 reviewed. Multiset comparison preserves repeated entries as well as keys: exactly one added wrapper, no removals or changed mechanism/shared records. The existing repeated init entry is unchanged; no hardcoded count or extractor rule was modified. This is reviewed test-data maintenance, not a parser/runtime behavior change. No full local release-verifier pass is claimed.
