# v1.5.6 lexical population reconciliation

Release CI on `15bf871b7` failed `TestFoundationLexicalPopulation`:
the reviewed file had 4,678 rows and explicit discovery found 4,721.
The current discovery has 43 additions, zero removals and two rows whose
transitive `shared` state changed from false to true. All 43 additions are
`shared-wrapper` with no direct lexical or numeric scanner mechanism; they
are storage callers newly reachable from the shared lexical owner after the
relationship index and schema changes. They do not introduce a second token
parser. Existing data-grammar dispositions remain for the two changed rows.

## Reviewed additions

- `pkg/storage/badger_access_meta.go:*BadgerEngine.WriteAccessMeta` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.DeleteByPrefix` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.Restore` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.RestoreFrom` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.RestoreLegacyFrom` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.deleteByPrefixContext` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.deleteByPrefixHeld` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_backup.go:*BadgerEngine.restoreFrom` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_bulk.go:*BadgerEngine.BulkCreateNodes` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_bulk.go:*BadgerEngine.validateBulkNodeConstraints` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_commit_notifications.go:*BadgerEngine.prepareCommitOperations` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_commit_notifications.go:*BadgerEngine.publishNamespaceReset` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_commit_notifications.go:*BadgerEngine.queueCommitOperations` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_constraint_validation.go:*BadgerEngine.scanForTemporalOverlapInTxn` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_decay_reconcile.go:*BadgerEngine.ReconcileDecaySuppression` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_deindex_enqueue.go:*BadgerEngine.EnqueueDeindexIfSuppressed` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_deindex_work.go:*BadgerEngine.PutDeindexWorkItem` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_embedding_sidecar.go:*BadgerEngine.UpdateNodeEmbeddingSidecar` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_manual_suppression.go:*BadgerEngine.SetManualSuppression` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_manual_suppression.go:*BadgerEngine.endSuppressions` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_manual_suppression.go:*BadgerEngine.forgetManualSuppression` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_namespace_drop.go:*BadgerEngine.recoverNamespaceDrops` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_relationship_unique_index.go:*BadgerEngine.pruneRelationshipUniqueIndexes` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_relationship_unique_index.go:declaredRelationshipEqualityIndexes` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_schema.go:*BadgerEngine.GetSchemaForNamespace` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_schema.go:*BadgerEngine.bindNamespaceSchema` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_schema.go:*BadgerEngine.loadPersistedSchemas` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_schema.go:*BadgerEngine.persistSchemaDefinition` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_schema.go:*BadgerEngine.transitionNamespaceSchema` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_stats.go:*BadgerEngine.Close` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_stats.go:*BadgerEngine.GetSchema` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_stats.go:*BadgerEngine.sealAdmission` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.GetTemporalNodeAsOfInNamespace` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.IsCurrentTemporalNode` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.IsCurrentTemporalNodeInNamespace` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.applyTemporalIndexesForNodeChangeInTxn` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.refreshTemporalCurrentPointers` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_temporal_index.go:*BadgerEngine.temporalListNodeAsOfInNamespace` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_write_behind.go:*BadgerEngine.publishCommitEffects` — transitive shared wrapper, no direct scanner.
- `pkg/storage/badger_write_behind.go:*BadgerEngine.publishCommitOperations` — transitive shared wrapper, no direct scanner.
- `pkg/storage/entity_authority_prototype.go:*BadgerEngine.beginEntityWrite` — transitive shared wrapper, no direct scanner.
- `pkg/storage/entity_delete_authority.go:*BadgerEngine.validateNativeDeletionFootprint` — transitive shared wrapper, no direct scanner.
- `pkg/storage/relationship_property_equality_lookup.go:*BadgerEngine.buildRelationshipPropertyEqualityIndex` — transitive shared wrapper, no direct scanner.

## Changed shared state

- `pkg/storage/badger_decay_reconcile.go:*BadgerEngine.ReconcileDecaySuppressionWithChanges` — credential-field-output remains data grammar; shared route became reachable.
- `pkg/storage/badger_node_deletion.go:*BadgerEngine.executeNodeDeletion` — credential-field-output remains data grammar; shared route became reachable.

## Checks

- [x] Explicit discovery on the release head and 43/0/2 delta review.
- [x] Update only the 43 new structural rows and two changed shared flags.
- [ ] Run the affected `internal/cyphertext` package on the final source.
- [ ] Review CI duplicate candidates and post exact-head verification.
