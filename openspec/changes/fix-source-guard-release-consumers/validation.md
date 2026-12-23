# Local qualification of release consumer repair

**Runtime head:** `c7da4c9283c44675f75ab1b83861995217b1d1c4`. **Release base:** `ef4097d0f705ea450e7c665f7a0f8341f3974cbc`.

All checks are fresh (`-count=1`) on macOS arm64. Final bookkeeping changes only this report and the task checklist, leaving the checked Go inputs unchanged.

## Correction and original evidence

- Original Bolt cases reproduce on the release head. Diagnostic logging identifies an out-of-bounds aggregate provenance array behind the connection EOF.
- `TestMutationSourcesAcrossGrowingAggregateProjections` independently panics before the fix. Growing/shrinking stages now pass; the stale-alias variation still conflicts and rolls back all writes.
- The correction-following Bolt case preserves original fresh-read assertions, checks the exact transient BEGIN conflict, confirms no LINK was stored, retries the unchanged query, and checks the final single LINK.
- Replication explicitly excludes factory-only Virtual origin, while semantic decode, replay and reopen retain durable visibility flags.

## Complete affected packages

```sh
go test -json -p 2 -tags noui,nolocalllm ./pkg/cypher ./pkg/bolt ./pkg/replication -count=1 -timeout=25m
```

| Package | Outcome | Elapsed |
| --- | --- | --- |
| bolt | pass | 596.946 s |
| replication | pass | 117.465 s |
| cypher | pass | 803.765 s |

Focused `-race` controls passed: Cypher 5.156 s, Bolt 25.010 s, replication 2.119 s. The exact selection includes the locked-node relationship consumers, lock-first guards, growing/shrinking aggregates, stale aliases, CASE and parallel provenance accounting, semantic inventory and virtual-origin wire/replay tests.

`go vet -tags noui,nolocalllm ./pkg/cypher ./pkg/bolt ./pkg/replication` passed. The full lexical package passed in 2.751 s. `make verify-list BASE=origin/release/v1.5.6` and diff checks passed; verify-list is a preview, not a full verifier pass.

## Serial performance controls

Apple M2 Max, 32 GiB, Go 1.27.4, GOMAXPROCS=2. Existing unchanged benchmarks, 20 iterations, three independent matched pairs, alternating arm order, CPU profiles in both arms. All package processes completed before measurement; vet started after measurement completed.

| Control | Baseline → fix, ms/op | Baseline → fix, B/op | Latency / allocation |
| --- | --- | --- | --- |
| BenchmarkMutationSourceAggregateLineage | 25.759 → 25.631 | 26,994,298 → 26,849,469 | -0.50% / -0.5365% |
| BenchmarkMutationSourceReadOnlyGroups | 3.938 → 3.991 | 6,369,172 → 6,369,176 | +1.33% / +0.0001% |

Both latency ranges overlap; these observations do not prove a general speedup. Lineage uses 8,192 source rows; the read-only control uses 4,096 groups. The original chained query panicked, so it has no valid latency baseline. The runtime correction adds no source-version registry, node fields or storage exception.

## Limits and skips

Full release verification, UI/native inference, Docker/build, broad conformance/differential and allocation ratchets remain for integration. `noui,nolocalllm` explicitly excludes UI/local-LLM paths. Linux/Windows-specific paths are not a macOS pass.

The JSON package run reported 154 skip events (including nested subtests and helper subprocess entry points), distributed as follows: cypher: 55, bolt: 94, replication: 5. These skips are preserved, not converted into passes.

<details><summary>Reported skipped test names</summary>

```text
cypher: TestApocAlgorithmPageRankIterationChildProcess
cypher: TestNOR282PublicReferenceParity/nornic/util_decode_url_plus
cypher: TestNOR282PublicReferenceParity/antlr/util_decode_url_plus
cypher: TestBoltConcurrentRetractDiagnostic
cypher: TestBoltSharedEdgeContentionDiagnostic
cypher: TestCallScopeOracleSurvey
cypher: TestCallScopeNeo4jOracle/nornic
cypher: TestCallScopeNeo4jOracle/antlr
cypher: TestCallScopeReviewReference
cypher: TestCallScopeRuleMatrix/nornic
cypher: TestCallScopeRuleMatrix/antlr
cypher: TestDemoShortestPath_E2E
cypher: TestDemoShortestPath_LatencyDistribution
cypher: TestDemoShortestPath_LatencyOverTime
cypher: TestLargeScaleShortestPath_HopBuckets
cypher: TestDynamicLabelPublicRemoteFabric
cypher: TestExportExpressionIdentityOracle
cypher: TestFabricRemoteApplyCompletion
cypher: TestFabricRemoteCompletionContextLifetime
cypher: TestFabricRemoteCompletionTransactionCancellation
cypher: TestFabricCallRowsRemote
cypher: TestCompositeKeywordNamesNeo4j
cypher: TestFabricQueryStructureLoadCSVSeparators
cypher: TestFabricQueryStructureProjectionSourceMetadata
cypher: TestFabricQueryStructureGeneratedNames
cypher: TestFabricQueryStructureGeneratedSeparators
cypher: TestFabricRemoteImportContract
cypher: TestFabricRemoteTypedParameters
cypher: TestFabricScopedCallScopeClause
cypher: TestFabricRemoteBodyImports/normalization=on
cypher: TestFabricRemoteBodyImports/normalization=off
cypher: TestFabricRemoteLookupKeyEquality
cypher: TestFabricRemoteParameterPositions
cypher: TestFabricRemoteValueRoundTrip
cypher: TestFabricScopeClauseResolvedBeforeExecution
cypher: TestFastPath_MatchCreateDeleteRel
cypher: TestFastPath_LDBCPattern
cypher: TestSharedFunctionInventoryMatchesPinnedNeo4j
cypher: TestGraphifyPushProfile_WithIndexes
cypher: TestGraphifyPushProfile_WithoutIndexes
cypher: TestGraphifyPushProfile_EdgeShapeHypothesis
cypher: TestJSONIngestionNeo4jReference
cypher: TestPublicToLowerFinalSigmaNeo4jReference
cypher: TestNumericWireRemoteConstituentComposition
cypher: TestParserBenchmarkReports
cypher: TestParserScaling
cypher: TestParserTailLatency
bolt: TestLegacyDateTimeWireSignatureFailurePreservesState/neo4j
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/46/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/46/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/46/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/66/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/66/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/66/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/49/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/49/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/49/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/69/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/69/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/legacy44/69/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/46/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/46/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/46/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/66/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/66/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/66/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/49/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/49/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/49/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/69/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/69/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/utc44/69/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/46/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/46/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/46/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/66/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/66/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/66/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/49/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/49/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/49/map
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/69/scalar
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/69/list
bolt: TestLegacyDateTimeWireSignatureNegotiation/neo4j/bolt50/69/map
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/46/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/46/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/46/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/46/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/66/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/66/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/66/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/66/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/49/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/49/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/49/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/49/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/69/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/69/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/69/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/legacy44/69/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/46/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/46/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/46/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/46/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/66/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/66/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/66/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/66/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/49/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/49/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/49/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/49/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/69/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/69/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/69/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/utc44/69/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/46/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/46/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/46/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/46/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/66/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/66/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/66/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/66/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/49/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/49/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/49/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/49/2f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/69/10
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/69/11
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/69/3f
bolt: TestLegacyDateTimeWireMetadataSignatureNegotiation/neo4j/bolt50/69/2f
bolt: TestLegacyDateTimeGraphPropertiesNeo4j526
bolt: TestLegacyDateTimeWireNeo4j526
bolt: TestLegacyDateTimeRealDriverNeo4j526
bolt: TestLegacyDateTimeWireNamedZoneTransitionsNeo4j526
bolt: TestNOR160RelationshipReadProfile
cypher: TestProcedureDifferentialNeo4j
cypher: TestSharedProcedureMetadataMatchesPinnedNeo4j
cypher: TestSharedTokenProcedureMetadataMatchesPinnedNeo4j
bolt: TestPerformance_RelationshipVsNode
bolt: TestPerformance_CompoundQueryShouldMatchSeparateQueries
bolt: TestPerformance_MinimumThroughput
cypher: TestProfileMatchCreateDelete
bolt: TestNeo4j526TransactionLifecycleOracle
cypher: TestUnwindRangeReportedWorkload/filtered_range_allocation_workload
cypher: TestUnwindRangeReportedWorkload/aggregate_correctness_implicit_and_explicit_transactions
replication: TestAcceptedSettlementCallbackShutdownStandaloneChild
replication: TestAcceptedSettlementCallbackEngineCloseRaftChild
replication: TestRaftDiscardSettlementCallbackShutdownChild
replication: TestRaftRetireDiscardSettlementCallbackShutdownChild
replication: TestRaftDiscardSettlementCallbackControlChild
cypher: TestSolReview1483R3UnquotedNames
cypher: TestCountOptimization/CountAllNodesTiming
```

</details>

No combined release gate is claimed. Earlier diagnostic/fail-first failures are retained as evidence; no failing assertion was waived. DeepSeek drafted the bounded replication change before a worker JSON-parsing failure; the parent reviewed it and independently ran the completed focused and package checks. The source-version design investigation was superseded by the already approved BEGIN contract and introduced no code.
