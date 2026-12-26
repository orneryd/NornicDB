package storage

import (
	"context"
	"slices"
	"strings"
	"weak"
)

// PublishedEntityCut identifies one physical version of a committed view.
// It retains no data or active read lease.
type PublishedEntityCut struct {
	oracle  *commitOracle
	version uint64
}

// Valid reports whether the sample identifies a native publication cut.
func (c PublishedEntityCut) Valid() bool { return c.oracle != nil }

// SameCut reports whether two samples identify the same physical version.
func (c PublishedEntityCut) SameCut(other PublishedEntityCut) bool {
	return c.Valid() && c == other
}

// PublishedEntitySnapshot exposes the physical cut of the same committed
// snapshot as its entity readers.
type PublishedEntitySnapshot interface {
	EntityReadSnapshot
	QueryNodeReader
	PublishedCut() PublishedEntityCut
}

// PublishedEntityChanges retains a bounded identity delta for one committed
// view and entity kind. The storage publication owner reports facts before a
// read can see the commit, independently of notification delivery.
type PublishedEntityChanges struct {
	publisher *BadgerEngine
	log       *publishedEntityLog
	through   uint64 // protected by the publisher's nodePresences mutex
}

// A committed namespace and entity kind stores a changed identity once,
// even when many full-text indexes are open against it.
type publishedEntityLog struct {
	oracle        *commitOracle
	scope         string
	relationships bool
	readers       []weak.Pointer[PublishedEntityChanges]
	ready         bool
	changed       map[string]uint64
	bytes         int
	floor         uint64
	newest        uint64
}

const (
	publishedEntityChangeLimit = 8192
	publishedEntityChangeBytes = 256 << 10
	publishedEntityLogLimit    = 64
)

// NewPublishedEntityChanges starts a weakly registered change tracker for a
// proven synchronous native view. Buffered acknowledgements have a separate
// publication boundary; they continue to use the original reader.
func NewPublishedEntityChanges(engine Engine, relationships bool) (*PublishedEntityChanges, error) {
	view, proven := resolveEventView(engine)
	if !proven || view.publisher.writeBehindEnabled() {
		return nil, nil
	}
	db, err := view.publisher.beginHelperTxn()
	if err != nil {
		return nil, err
	}
	defer view.publisher.work.Leave()
	var scope string
	for depth := view.depth - 1; depth >= 0; depth-- {
		scope += view.namespaces[depth] + ":"
	}
	registry := &view.publisher.nodePresences
	changes, created := registry.addPublished(view.publisher, db.oracle, scope, relationships)
	if created {
		// A report missed before registration already had an assigned version.
		// Sample after registering, without holding the registry mutex.
		assigned := db.oracle.lastAssigned()
		registry.mu.Lock()
		changes.log.pruneThrough(assigned)
		changes.log.ready = true
		registry.mu.Unlock()
	}
	return changes, nil
}

// Cut samples the publication timestamp without opening a data read. Equal
// samples bracketing a live acquisition certify its physical baseline.
func (c *PublishedEntityChanges) Cut() PublishedEntityCut {
	return PublishedEntityCut{oracle: c.log.oracle, version: c.log.oracle.published.Load()}
}

// OpenPublishedEntitySnapshot reuses the engine's captured entity readers.
func OpenPublishedEntitySnapshot(ctx context.Context, engine Engine, relationships bool) (PublishedEntitySnapshot, error) {
	snapshot, err := OpenEntityReadSnapshot(ctx, engine, relationships)
	if err != nil {
		return nil, err
	}
	result, ok := snapshot.(PublishedEntitySnapshot)
	if !ok || !result.PublishedCut().Valid() {
		snapshot.Close()
		return nil, ErrReadSnapshotUnsupported
	}
	return result, nil
}

func (s *badgerReadSnapshot) PublishedCut() PublishedEntityCut {
	return PublishedEntityCut{oracle: s.view.db.oracle, version: s.view.readTs}
}

// PublishedCut exposes the inner native cut through the same namespaced
// snapshot used by node-selection readers.
func (s *namespacedEntityReadSnapshot) PublishedCut() PublishedEntityCut {
	source, ok := s.reader.(PublishedEntitySnapshot)
	if !ok {
		return PublishedEntityCut{}
	}
	return source.PublishedCut()
}

// Between returns a complete identity delta or reports that a cut is no
// longer covered. A later change to the same ID can include an extra point
// lookup; its image will still come from the caller's pinned snapshot.
func (c *PublishedEntityChanges) Between(from, at PublishedEntityCut) ([]NodeID, []EdgeID, bool) {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	log := c.log
	if !log.ready || from.oracle != log.oracle || at.oracle != log.oracle || from.version < log.floor || from.version > at.version {
		return nil, nil, false
	}
	if log.newest <= from.version {
		return nil, nil, true
	}
	var nodes []NodeID
	var edges []EdgeID
	for id, version := range log.changed {
		if version <= from.version {
			continue
		}
		id = strings.TrimPrefix(id, log.scope)
		if log.relationships {
			edges = append(edges, EdgeID(id))
		} else {
			nodes = append(nodes, NodeID(id))
		}
	}
	return nodes, edges, true
}

// Advance discards facts represented by the projection's completed read.
// A change newer than this cut remains visible to the next read.
func (c *PublishedEntityChanges) Advance(cut PublishedEntityCut) {
	if cut.oracle != c.log.oracle {
		return
	}
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if cut.version <= c.through {
		return
	}
	c.through = cut.version
	c.log.pruneReaders()
	oldest := cut.version
	for _, ref := range c.log.readers {
		if reader := ref.Value(); reader != nil {
			oldest = min(oldest, reader.through)
		}
	}
	c.log.pruneThrough(oldest)
}

func (c *publishedEntityLog) pruneThrough(through uint64) {
	if through <= c.floor {
		return
	}
	c.floor = through
	if c.newest <= through {
		if len(c.changed) > 256 {
			c.changed = nil
		} else {
			clear(c.changed)
		}
		c.bytes = 0
		return
	}
	for id, version := range c.changed {
		if version <= through {
			delete(c.changed, id)
			c.bytes -= len(id)
		}
	}
}

func (c *publishedEntityLog) record(fact AffectedFact, version uint64) {
	id := string(fact.NodeID)
	if c.relationships {
		id = string(fact.EdgeID)
	}
	if id == "" || version <= c.floor || !strings.HasPrefix(id, c.scope) {
		return
	}
	c.newest = max(c.newest, version)
	if previous, exists := c.changed[id]; exists {
		c.changed[id] = max(previous, version)
		return
	}
	if len(c.changed) >= publishedEntityChangeLimit || len(id) > publishedEntityChangeBytes-c.bytes {
		// First retire cuts which only idle projections still need.
		c.pruneReaders()
		latest := c.floor
		for _, ref := range c.readers {
			if reader := ref.Value(); reader != nil {
				latest = max(latest, reader.through)
			}
		}
		c.pruneThrough(latest)
		if version <= c.floor {
			return
		}
		if len(c.changed) >= publishedEntityChangeLimit || len(id) > publishedEntityChangeBytes-c.bytes {
			c.invalidate(version)
			return
		}
	}
	if c.changed == nil {
		c.changed = make(map[string]uint64)
	}
	c.changed[id] = version
	c.bytes += len(id)
}

func (c *publishedEntityLog) pruneReaders() {
	c.readers = slices.DeleteFunc(c.readers, func(ref weak.Pointer[PublishedEntityChanges]) bool {
		return ref.Value() == nil
	})
}

func (c *publishedEntityLog) invalidate(version uint64) {
	// Reports can arrive out of version order. Losing a later fact
	// invalidates any earlier cut that would rely on it.
	c.floor = max(c.floor, version, c.newest)
	c.changed, c.bytes = nil, 0
}
