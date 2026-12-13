package lifecycle

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// ReaderRegistry tracks active MVCC snapshot readers.
type ReaderRegistry struct {
	mu      sync.RWMutex
	readers map[*storage.SnapshotReaderInfo]struct{}
	seq     atomic.Uint64
}

// NewReaderRegistry creates an empty reader registry.
func NewReaderRegistry() *ReaderRegistry {
	return &ReaderRegistry{readers: make(map[*storage.SnapshotReaderInfo]struct{})}
}

// Register adds a reader and returns its ID and deregistration callback.
func (r *ReaderRegistry) Register(info storage.SnapshotReaderInfo) (string, func()) {
	// ReaderID identifies the caller. A composite uses it in multiple
	// namespaces and a MERGE pins the next snapshot before releasing the
	// previous one. Each registration must own only its own release.
	if info.ReaderID == "" {
		info.ReaderID = fmt.Sprintf("reader-%d", r.seq.Add(1))
	}
	pin := &info
	r.mu.Lock()
	r.readers[pin] = struct{}{}
	r.mu.Unlock()
	return info.ReaderID, func() {
		r.mu.Lock()
		delete(r.readers, pin)
		r.mu.Unlock()
	}
}

// ActiveCount reports the number of active readers.
func (r *ReaderRegistry) ActiveCount() int64 {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return int64(len(r.readers))
}

// OldestReaderVersion returns the smallest active snapshot version across
// all namespaces. Used for global metrics; for prune-floor decisions, prefer
// OldestReaderVersionByNamespace because version sequences are per-database
// and not comparable across namespaces.
func (r *ReaderRegistry) OldestReaderVersion() (storage.MVCCVersion, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var oldest storage.MVCCVersion
	have := false
	for reader := range r.readers {
		if !have || reader.SnapshotVersion.Compare(oldest) < 0 {
			oldest = reader.SnapshotVersion
			have = true
		}
	}
	return oldest, have
}

// OldestReaderVersionsByNamespace returns the smallest active snapshot
// version per namespace. A namespace appears in the result only if it has
// at least one registered reader; callers should treat absence as "no
// active reader in this namespace" (effectively no floor).
//
// Per-database MVCC counters mean a reader's CommitSequence in namespace A
// has no ordering relationship to a head's CommitSequence in namespace B —
// so the prune planner must use this map to compute a per-namespace safe
// floor, not the global oldest reader.
func (r *ReaderRegistry) OldestReaderVersionsByNamespace() map[string]storage.MVCCVersion {
	return storage.OldestSnapshotVersionsByNamespace(r.Snapshot())
}

// OldestReaderAge returns the maximum age of active readers.
func (r *ReaderRegistry) OldestReaderAge() time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	var maxAge time.Duration
	for reader := range r.readers {
		age := now.Sub(reader.StartTime)
		if age > maxAge {
			maxAge = age
		}
	}
	return maxAge
}

// Snapshot returns a copy of active reader metadata.
func (r *ReaderRegistry) Snapshot() []storage.SnapshotReaderInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	readers := make([]storage.SnapshotReaderInfo, 0, len(r.readers))
	for reader := range r.readers {
		readers = append(readers, *reader)
	}
	return readers
}

// ReadersOlderThan returns readers older than the supplied age.
func (r *ReaderRegistry) ReadersOlderThan(age time.Duration) []storage.SnapshotReaderInfo {
	r.mu.RLock()
	defer r.mu.RUnlock()
	now := time.Now()
	readers := make([]storage.SnapshotReaderInfo, 0)
	for reader := range r.readers {
		if now.Sub(reader.StartTime) > age {
			readers = append(readers, *reader)
		}
	}
	return readers
}
