package cypher

import (
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// mutationDomainMemory owns statement-resident metadata allocated by actual
// population readers, including traversal workers. Its lock covers only this
// lease; ordinary operators continue using the same tracker concurrently.
// The canonical addCharged boundary supplies ownership even on a refusal.
type mutationDomainMemory struct {
	mu     sync.Mutex
	memory memoryRetention
	closed bool
}

func (lease *mutationDomainMemory) grow(bytes int64) error {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	if lease.closed {
		return storage.ErrTransactionClosed
	}
	return lease.memory.grow(bytes)
}

func (lease *mutationDomainMemory) give(bytes int64) {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	lease.memory.give(bytes)
}

func (lease *mutationDomainMemory) close() {
	lease.mu.Lock()
	defer lease.mu.Unlock()
	lease.memory.close()
	lease.closed = true
}
