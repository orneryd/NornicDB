# Skipped checks in the five-package run

Runtime source: `4bde8c6c3`; command and build tags are in [validation.md](validation.md). These are actual Go test skip records, not passes. No new report regression was skipped.

| Package | Test group | Skip records | Recorded reason |
| --- | --- | ---: | --- |
| bolt | `TestLegacyDateTimeGraphPropertiesNeo4j526` | 1 | legacy_datetime_properties_test.go:30: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeRealDriverNeo4j526` | 1 | legacy_datetime_runtime_test.go:157: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeWireMetadataSignatureNegotiation` | 48 | legacy_datetime_negotiation_test.go:108: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeWireNamedZoneTransitionsNeo4j526` | 1 | legacy_datetime_transitions_test.go:11: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeWireNeo4j526` | 1 | legacy_datetime_runtime_test.go:52: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeWireSignatureFailurePreservesState` | 1 | legacy_datetime_failure_state_test.go:25: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestLegacyDateTimeWireSignatureNegotiation` | 36 | legacy_datetime_negotiation_test.go:38: set NORNICDB_NEO4J_REFERENCE_URI to run the Neo4j 5.26 oracle |
| bolt | `TestNOR160RelationshipReadProfile` | 1 | nor160_relationship_read_test.go:111: NOR160 timing/profile harness requires NOR160_FULL=1; correctness is covered by TestNOR160RelationshipReadCorrectness |
| bolt | `TestNeo4j526TransactionLifecycleOracle` | 1 | transaction_lifecycle_neo4j_oracle_test.go:18: set NORNICDB_NEO4J_ORACLE_ADDR to a Neo4j 5.26 Bolt endpoint |
| bolt | `TestPerformance_CompoundQueryShouldMatchSeparateQueries` | 1 | performance_test.go:166: timing assertions require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| bolt | `TestPerformance_MinimumThroughput` | 1 | performance_test.go:232: timing assertions require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| bolt | `TestPerformance_RelationshipVsNode` | 1 | performance_test.go:95: timing assertions require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestApocAlgorithmPageRankIterationChildProcess` | 1 | apoc_algorithm_cancel_test.go:642: isolated pageRank iteration case: run through TestApocAlgorithmPageRankCancelStopsIterationPass |
| cypher | `TestBoltConcurrentRetractDiagnostic` | 1 | bolt_concurrent_retract_diagnostic_test.go:44: set NORNICDB_TEST_BOLT_DIAGNOSTIC=1 for disposable backend |
| cypher | `TestBoltSharedEdgeContentionDiagnostic` | 1 | bolt_shared_edge_contention_diagnostic_test.go:25: set NORNICDB_TEST_BOLT_DIAGNOSTIC=1 for disposable backend |
| cypher | `TestCallScopeNeo4jOracle` | 2 | call_scope_oracle_test.go:117: set NORNICDB_NEO4J_REFERENCE_URI for the live Neo4j 5.26 scope differential |
| cypher | `TestCallScopeOracleSurvey` | 1 | call_scope_oracle_survey_test.go:20: live Neo4j 5.26 scope survey |
| cypher | `TestCallScopeReviewReference` | 1 | call_scope_review_reproductions_test.go:65: requires the pinned Neo4j scope reference |
| cypher | `TestCallScopeRuleMatrix` | 2 | call_scope_rule_matrix_test.go:54: requires the Neo4j scope reference |
| cypher | `TestCompositeKeywordNamesNeo4j` | 1 | fabric_keyword_names_test.go:17: set NORNICDB_NEO4J_REFERENCE_URI for live Neo4j 5.26.30 |
| cypher | `TestCountOptimization` | 1 | streaming_test.go:215: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestDemoShortestPath_E2E` | 1 | demo_shortest_path_bench_test.go:233: set -demobench to run the demo shortestPath harness |
| cypher | `TestDemoShortestPath_LatencyDistribution` | 1 | demo_shortest_path_bench_test.go:319: set -demobench to run the demo latency distribution test |
| cypher | `TestDemoShortestPath_LatencyOverTime` | 1 | demo_shortest_path_bench_test.go:390: set -demobench to run the demo latency-over-time test |
| cypher | `TestDynamicLabelPublicRemoteFabric` | 1 | dynamic_label_public_regression_test.go:136: Neo4j reference not configured |
| cypher | `TestExportExpressionIdentityOracle` | 1 | expression_identity_comments_test.go:45: explicit oracle export |
| cypher | `TestFabricCallRowsRemote` | 1 | fabric_call_rows_test.go:301: requires --ref neo-ref |
| cypher | `TestFabricQueryStructureGeneratedNames` | 1 | fabric_query_structure_test.go:57: generated oracle matrix requires --ref neo-ref (Neo4j 5.26.30) |
| cypher | `TestFabricQueryStructureGeneratedSeparators` | 1 | fabric_query_structure_test.go:222: generated oracle matrix requires --ref neo-ref (Neo4j 5.26.30) |
| cypher | `TestFabricQueryStructureLoadCSVSeparators` | 1 | fabric_query_load_csv_test.go:30: remote LOAD CSV oracle requires --ref neo-ref |
| cypher | `TestFabricQueryStructureProjectionSourceMetadata` | 1 | fabric_query_projection_source_test.go:13: projection source metadata oracle requires --ref neo-ref |
| cypher | `TestFabricRemoteApplyCompletion` | 1 | fabric_call_dispatch_lifecycle_test.go:43: requires --ref neo-ref |
| cypher | `TestFabricRemoteBodyImports` | 2 | fabric_remote_imports_test.go:24: requires --ref neo-ref |
| cypher | `TestFabricRemoteCompletionContextLifetime` | 1 | fabric_call_dispatch_lifecycle_test.go:110: requires --ref neo-ref |
| cypher | `TestFabricRemoteCompletionTransactionCancellation` | 1 | fabric_call_dispatch_lifecycle_test.go:177: requires --ref neo-ref |
| cypher | `TestFabricRemoteImportContract` | 1 | fabric_remote_import_contract_test.go:30: requires --ref neo-ref |
| cypher | `TestFabricRemoteLookupKeyEquality` | 1 | fabric_remote_lookup_key_test.go:25: requires --ref neo-ref |
| cypher | `TestFabricRemoteParameterPositions` | 1 | fabric_remote_parameter_matrix_test.go:63: requires --ref neo-ref |
| cypher | `TestFabricRemoteTypedParameters` | 1 | fabric_remote_import_values_test.go:60: requires --ref neo-ref |
| cypher | `TestFabricRemoteValueRoundTrip` | 1 | fabric_remote_value_roundtrip_test.go:30: requires --ref neo-ref |
| cypher | `TestFabricScopeClauseResolvedBeforeExecution` | 1 | fabric_scope_resolution_test.go:23: requires --ref neo-ref |
| cypher | `TestFabricScopedCallScopeClause` | 1 | fabric_remote_import_values_test.go:181: requires --ref neo-ref |
| cypher | `TestFastPath_LDBCPattern` | 1 | fastpath_test.go:67: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestFastPath_MatchCreateDeleteRel` | 1 | fastpath_test.go:16: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestGraphifyPushProfile_EdgeShapeHypothesis` | 1 | graphify_push_profile_bench_test.go:190: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestGraphifyPushProfile_WithIndexes` | 1 | graphify_push_profile_bench_test.go:149: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestGraphifyPushProfile_WithoutIndexes` | 1 | graphify_push_profile_bench_test.go:159: profiling and timing tests require NORNICDB_RUN_PERFORMANCE_TESTS=1, without -race or -short |
| cypher | `TestJSONIngestionNeo4jReference` | 1 | json_ingestion_reference_test.go:22: requires the TrueNAS Neo4j reference |
| cypher | `TestLargeScaleShortestPath_HopBuckets` | 1 | demo_shortest_path_largescale_test.go:400: set -largescale to run; this seeds 500K nodes (~30-90s). |
| cypher | `TestNOR282PublicReferenceParity` | 2 | apoc_text_nor282_public_test.go:114: expectation is explicitly undecided: [nornic_extension_no_apoc_counterpart plus_decoding_unspecified do_not_assert_before_contract_decision apoc_counterpart_absent_fresh_confirmed] |
| cypher | `TestNumericWireRemoteConstituentComposition` | 1 | numeric_wire_remote_constituent_test.go:17: requires --ref neo-ref |
| cypher | `TestParserBenchmarkReports` | 1 | parser_benchmark_report_test.go:93: benchmark-style parser report; set NORNIC_RUN_PARSER_REPORTS=1 to run |
| cypher | `TestParserScaling` | 1 | parser_scaling_report_test.go:171: asymptotic parser study; set NORNIC_RUN_PARSER_SCALING=1 to run |
| cypher | `TestParserTailLatency` | 1 | parser_scaling_report_test.go:259: asymptotic parser study; set NORNIC_RUN_PARSER_SCALING=1 to run |
| cypher | `TestProcedureDifferentialNeo4j` | 1 | procedure_differential_neo4j_test.go:19: NEO4J_URI/NEO4J_USERNAME/NEO4J_PASSWORD not configured |
| cypher | `TestProfileMatchCreateDelete` | 1 | profile_match_create_test.go:29: set NORNICDB_PROFILE_MATCH_CREATE=1 to run the profile harness |
| cypher | `TestPublicToLowerFinalSigmaNeo4jReference` | 1 | nor187_final_sigma_public_test.go:66: set NORNICDB_NEO4J_REFERENCE_URI to compare the NOR-187 casing contract with the live Neo4j reference |
| cypher | `TestSharedFunctionInventoryMatchesPinnedNeo4j` | 1 | function_catalog_test.go:155: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to compare the shared function inventory |
| cypher | `TestSharedProcedureMetadataMatchesPinnedNeo4j` | 1 | procedure_metadata_localization_test.go:53: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to compare procedure metadata |
| cypher | `TestSharedTokenProcedureMetadataMatchesPinnedNeo4j` | 1 | procedure_metadata_localization_test.go:57: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to compare procedure metadata |
| cypher | `TestSolReview1483R3UnquotedNames` | 1 | sol_review_1483_r3_test.go:113: reviewer oracle probe requires --ref neo-ref |
| cypher | `TestUnwindRangeReportedWorkload` | 2 | range_semantics_test.go:326: large issue #772 workload; range_semantics_test.go:346: large issue #772 aggregate correctness workload |
| nornicdb | `TestHeimdallPluginLifecycle` | 1 | plugin_unified_e2e_test.go:303: Heimdall plugin not built - run 'make plugins' first |
| nornicdb | `TestPluginAutoDetection` | 1 | plugin_unified_e2e_test.go:194: Plugins not built - run 'make plugins' first |
| nornicdb | `TestPluginFunctionsStillWork` | 1 | plugin_unified_e2e_test.go:257: APOC plugin not built - run 'make plugins' first |
| nornicdb | `TestPluginIsolation` | 1 | plugin_unified_e2e_test.go:450: Plugins not built - run 'make plugins' first |
| nornicdb | `TestPluginLoadingSequence` | 1 | plugin_unified_e2e_test.go:372: Plugins not built - run 'make plugins' first |
| nornicdb | `TestReadHistoricalEncryptedUpgradeFixtures` | 1 | historical_upgrade_read_test.go:19: historical fixture root not set |
| nornicdb | `TestUnifiedPluginLoading` | 1 | plugin_unified_e2e_test.go:22: APOC plugin not built - run 'make plugins' first |
| nornicdb | `TestWriteHistoricalEncryptedUpgradeFixture` | 1 | historical_fixture_writer_test.go:19: fixture directory not set |
| server | `TestChunkVectorCarryCost` | 1 | chunk_vector_carry_test.go:603: set HS2_RUN=1 to run |
| server | `TestCommitSpike` | 1 | commit_spike_lab_test.go:64: set CS_RUN=1 to run |
| server | `TestDifferentialRatchetHTTPMatchesPinnedNeo4j` | 1 | http_differential_ratchet_test.go:25: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to run the differential ratchet against the pinned Neo4j |
| server | `TestExistsSubqueryEvaluationOwnerHTTP` | 1 | exists_evaluation_owner_test.go:19: requires live Neo4j reference |
| server | `TestHTTPFixedDifferentialCorpusMatchesPinnedNeo4j` | 1 | http_tx_api_neo4j_test.go:1511: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to run the pinned HTTP differential corpus |
| server | `TestHeapSpikePulses` | 1 | chunk_vector_carry_test.go:61: set HS2_RUN=1 to run |
| server | `TestRemoteHTTPPinnedNeo4j` | 1 | http_tx_api_neo4j_test.go:1287: set pinned reference HTTP URI to validate remote transport |
| server | `TestResidualTrailingTransactionBodies` | 1 | http_tx_api_neo4j_test.go:268: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to compare trailing-body behavior |
| server | `TestResidualTransactionBodyLifecycle` | 1 | http_tx_api_neo4j_test.go:177: set NORNICDB_NEO4J_REFERENCE_HTTP_URI to compare lifecycle with Neo4j |
| server | `TestServerStopR4NativeLoader` | 1 | server_stop_r4_test.go:458: requires Linux CGO plugin loader |
| storage | `TestAcceptedTimeCompatibilityRead` | 1 | accepted_epoch_public_test.go:160: cross-version native backups supplied by the release proof |
| storage | `TestInstalledSnapshotCombinedUpgrade` | 1 | migration_v2_to_v3_test.go:154: requires an offline installed-database snapshot |
| storage | `TestPendingClaimPhysicalWork` | 1 | pending_embedding_work_test.go:20: requires instrumented Badger iterator; run scripts/embedding/pending_work_probe.go |
| storage | `TestRecoveryGenerateOldReaderFixtures` | 1 | recovery_oldreader_fixture_test.go:16: set fixture directory to run the isolated old-reader comparison |
| storage | `TestRemoteEngineHTTPNullParameters` | 1 | remote_http_json_test.go:99: requires --ref neo-ref |
| storage | `TestWALPublicDowngradeFixture` | 1 | wal_downgrade_public_test.go:25: two-binary fixture: run with the remote compatibility driver |
| storage | `TestWALRollOverKillChild` | 1 | wal_rollover_concurrent_appenders_test.go:620: run by TestWALRollOverSurvivesKill |
| storage | `TestWALSubmitEntityCommitSettlementCallbackCloseAppliedChild` | 1 | wal_settlement_callback_close_test.go:270: isolated WAL settlement Close case: run through its parent test |
| storage | `TestWALSubmitEntityCommitSettlementCallbackCloseControlChild` | 1 | wal_settlement_callback_close_test.go:373: isolated WAL settlement Close case: run through its parent test |
| storage | `TestWALSubmitEntityCommitSettlementCallbackCloseFailureChild` | 1 | wal_settlement_callback_close_test.go:298: isolated WAL settlement Close case: run through its parent test |
| storage | `TestWALSubmitEntityCommitSettlementCallbackClosePendingChild` | 1 | wal_settlement_callback_close_test.go:338: isolated WAL settlement Close case: run through its parent test |
