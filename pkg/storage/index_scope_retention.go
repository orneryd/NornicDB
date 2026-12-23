package storage

// pruneIndexScopeFromOracle drops retained index-repair identities older than
// the oldest open read cut. Callers use it when a transaction begins, advances
// its snapshot, or closes; physical commits also prune from their own writer
// read while the commit holds its managed handle.
func (b *BadgerEngine) pruneIndexScopeFromOracle(db *managedBadgerDB) {
	if b == nil || db == nil {
		return
	}
	state := &b.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	readCut, hasReaders := db.oracle.oldestReadCut()
	state.pruneIndexScopeLocked(readCut, hasReaders)
}
