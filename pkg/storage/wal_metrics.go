package storage

// PendingBytes reports the size of the journal files that no recovery snapshot
// has retired yet: all their records, with the property epochs and what is still
// buffered. It excludes covered segments retained for age or number and Badger's
// independent value log.
func (w *WAL) PendingBytes() (int64, error) {
	if w == nil {
		return 0, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	_, bytes := w.sinceLocked(w.snapshotCut)
	return bytes, nil
}
