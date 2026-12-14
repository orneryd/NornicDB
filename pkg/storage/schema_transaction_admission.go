package storage

import "context"

// BeginSchemaTransaction admits an autocommit schema statement before opening
// its snapshot through begin. The caller supplies the live namespace manager
// and its existing transaction opener, preserving wrapper admission; the opener
// receives AutocommitSchemaBegin, so the engine takes its exclusive lifecycle
// admission before that snapshot and its fill reads a population no data commit
// or peer schema publication can change under it. The native transaction owns
// this admission until publication or rollback; callers must roll back any
// transaction they do not commit, including rejected commits. The opener must
// return a new active transaction, as BeginTransaction does. If first-use
// token persistence overlaps begin, the unused transaction is rolled back
// and the opener may be called again before any statement executes.
// Explicit transactions must use their ordinary opener to retain their snapshot
// and their conflict guards.
//
// For example, tx, err := schema.BeginSchemaTransaction(ctx, engine.BeginTransaction)
// opens a schema statement whose peer cannot snapshot an unpublished definition.
func (sm *SchemaManager) BeginSchemaTransaction(ctx context.Context, begin func(context.Context, BeginRequest) (*BadgerTransaction, error)) (*BadgerTransaction, error) {
	if err := sm.schemaMutationMu.LockContext(ctx); err != nil {
		return nil, err
	}
	transferred := false
	defer func() {
		if !transferred {
			sm.schemaMutationMu.Unlock()
		}
	}()
	// Never hold token admission while opening: a keyed MERGE can already
	// hold shared lifecycle admission and still need a new token. Conversely
	// the opener owns lifecycle and possibly WAL admission, so it must not
	// wait for a token persister that may itself need the WAL. Claim only
	// an uncontended, unchanged interval. Discard a raced, unused snapshot
	// before waiting; no statement, fill, or user write is replayed.
	for {
		generation := sm.tokenGeneration.Load()
		tx, err := begin(ctx, AutocommitSchemaBegin)
		if err != nil {
			return nil, err
		}
		if sm.tokenAdmission.TryLock() {
			if sm.tokenGeneration.Load() == generation {
				tx.mu.Lock()
				tx.schemaAdmission = sm
				tx.mu.Unlock()
				transferred = true
				return tx, nil
			}
			sm.tokenAdmission.Unlock()
		}
		if err := tx.Rollback(); err != nil {
			return nil, err
		}
		if err := sm.tokenAdmission.LockContext(ctx); err != nil {
			return nil, err
		}
		sm.tokenAdmission.Unlock()
	}
}
