# Reviewed population delta

Base: `95ba65cefe91dc8dbf89de3a63dbe19dda358ebe`.
Failed run: https://github.com/orneryd/NornicDB/actions/runs/51433165476/job/158931371754

`TestFoundationLexicalPopulation` failed locally before editing. Explicit
`NORNICDB_LEXICAL_POPULATION_DISCOVERY=1` discovery found 4,775 current entries;
the reviewed manifest retained 4,769. The require.Len failure prints the desired
length before the actual manifest length. Every common row has unchanged
mechanisms/shared-source classification. All 4,767 common rows remain byte-for-byte
unchanged. Eight additions and two removals are confined to
`pkg/cypher/pipeline_mutation_sources.go`, changed by merged PR #2502.

| Identity | Reviewed contract and coverage |
| --- | --- |
| Removed `pipelineSetSourceExpressions` | Renamed/generalized to `pipelineMutationSourceExpressions`; no declaration or call remains. Expression binding traversal still belongs to pipelineExpressionEntitySources. Existing entity-valued CASE and virtual-alias regression references are retained on the replacement. |
| Removed `recordPipelineSetSources` | Renamed/generalized to recordPipelineMutationSources; no declaration or call remains. Recording still uses the native MutationSourceRecorder rather than a parallel commit/conflict implementation. |
| Added `pipelineMutationSourceExpressions` | Shared expression-binding collector plus immutable predicate observations; existing deduplication owner retains observation identity. CASE, virtual-alias and controlling-predicate tests cover the result. |
| Added `recordPipelineMutationSources` | Source recording routes the combined observations to the native recorder and deduplicates for the actual transaction owner. Native-owner isolation and inherited alias tests cover it. |
| Added `pipelineAttachPredicateSources` | Resolves predicate references through pipelinePredicateMutationReads and existing binding-source discovery; retains original predicate identity after projection. Controlling-predicate and admission-across-projection tests cover it. |
| Added `pipelinePredicateMutationReads` | Reuses predicate reference collection and canonical subquery/pattern/label readers. Identity-only topology stays with the current topology owner; properties and dynamic types retain body dependencies. Topology-owner and controlling-predicate tests cover it. |
| Added `pipelineClauseWherePredicate` | WHERE discovery reuses pipelineClauseBody and topLevelKeywordIndex. MATCH/WITH controlling-predicate public cases cover it. |
| Added `*StorageExecutor.pipelineControllingPredicateSource` | Streaming row wrapper calls pipelineAttachPredicateSources; it has no separate lexical scan. Public MATCH/WITH and projection-admission cases cover it. |
| Added `*StorageExecutor.pipelinePatternValueExpressions` | Value-expression discovery reads mutationSources from the canonical compiled pattern plan; constants avoid lineage. CREATE/MERGE pattern and alias/aggregate/UNWIND lineage cases cover it. |
| Added `*StorageExecutor.recordPipelineClausePatternSources` | CREATE pattern source recording reuses the compiled-pattern expression reader and the same mutation recorder. Public CREATE pattern and propagated-lineage cases cover it. |

Each new manifest row is classified as shared-source, carries its specific reason
and names existing public regression tests. No source-discovery rule, exact
population equality, minimum declaration requirement, reason/test requirement,
production source or performance-sensitive path changes. This is a reviewed
fixture update, not an automatic count refresh or a weakened gate.

Verification results and independent review acceptance are recorded before PR
readiness. Full combined release verification is left to the release run after
integration, as requested for the focused/package PR phase.

## Independent acceptance

DeepSeek read-only audit `b6dce65d49ca4421ad2aafdd11b97812` completed in
241.8 seconds and independently derived the same eight additions/two removals
and shared-wrapper classifications from the changed source and discovery rules.
It found no lost lexical owner or missing source correction. The parent checked
its proposed delta against the complete explicit discovery: there are no changed
mechanisms or Shared flags among common entries, including transitive callers.

Limits: the worker could not read the whole manifest through its bounded read
tool and did not execute tests or discovery. Some auxiliary callees/test references
came from code graph results; the automatic graph receipt was incomplete because
stale/unverifiable docs were excluded. Those limits were resolved for acceptance
by the parent's full discovery comparison, direct source inspection, existing
regression references and actual test execution, not by assuming graph coverage.

## Verification

- Before: `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -tags noui,nolocalllm ./internal/cyphertext -run '^TestFoundationLexicalPopulation$' -count=1` failed as CI did.
- Discovery: `NORNICDB_LEXICAL_POPULATION_DISCOVERY=1 GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -tags noui,nolocalllm ./internal/cyphertext -run '^TestFoundationLexicalPopulation$' -count=1 -v` passed; complete delta reviewed before editing.
- After: `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -tags noui,nolocalllm ./internal/cyphertext -count=1 -timeout=10m` passed in 2.374s.
- Focused public paths: `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -race -p 1 -tags noui,nolocalllm ./pkg/cypher -run '^(TestEntityValuedCaseAliasRetainsBranchSourceForStaleSet|TestVirtualValueAliasRetainsRealSelectionDependency|TestStaleMutationSource(CreatePatternCoverage|MergePatternCoverage|ControllingPredicateCoverage|CreatePatternLineagePropagation)|TestPredicateRefreshCannotLoseEarlierAdmissionAcrossProjection|TestMutationSourceDeduplicationDoesNotCrossNativeOwners|TestMutationPredicateSourcesRespectTopologyOwner)$' -count=1 -timeout=15m` passed in 3.094s. macOS linker emitted a duplicate-libobjc warning; process exited successfully.
- `git diff --check` passed. `make verify-list BASE=origin/release/v1.5.6` passed as a plan only, including its fixture self-checks; fixture sed warnings were emitted.
- Full make verify, make test, release verification, allocation ratchet, conformance and differential checks were not rerun for this fixture-only PR; the user authorized focused/package checks and combined release verification after integration. No benchmark claim is made: production and benchmark source are unchanged.
- Local duplicate checking was omitted as requested; actual CI advisory status is reported on the PR.

## Publication and cleanup

Opened https://github.com/orneryd/NornicDB/pull/2503 against release/v1.5.6 on
milestone v1.5.6. The full cyphertext package was freshly rerun at committed head
`7df29cb8a6645ccae688abef2673db67d2bb7960` and passed. Subsequent metadata-only
completion edits do not change the tested fixture or any Go source.

Cleanup found no active Go consumers and cleared the shared build cache from
1,492,520 KiB to 436 KiB. No task-created Docker resources or auxiliary worktrees
exist. Preserve the active PR checkout/head and required test/discovery evidence;
no archives were made. CI duplicate/release jobs are not claimed passed before
actual results arrive.
