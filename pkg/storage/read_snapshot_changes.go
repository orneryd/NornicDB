package storage

import (
	"context"
	"math"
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
	// StreamNodesWithOptions is the engine's scan of the same name at this
	// snapshot. A Projection with Unordered lets a label scan read the label
	// index; without one the caller gets every node in scope.
	StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(*Node) error) error
}

// PublishedEntityChanges retains a bounded identity delta for one committed
// view and entity kind. The storage publication owner reports facts before a
// read can see the commit, independently of notification delivery.
type PublishedEntityChanges struct {
	publisher *BadgerEngine
	log       *publishedEntityLog
	// The publisher's nodePresences mutex protects these.
	through uint64
	held    bool // the reader reads a whole copy at through
	closed  bool
	lost    func() // OnLost
}

// A committed namespace, entity kind and set of labels (types) stores a changed
// identity once, even when many full-text indexes are open against it.
type publishedEntityLog struct {
	oracle        *commitOracle
	scope         string
	relationships bool
	names         []string // sorted; empty takes every entity
	maxBytes      int
	readers       []weak.Pointer[PublishedEntityChanges]
	changed       map[string]uint64
	bytes         int
	floor         uint64
	newest        uint64
}

// publishedEntityChangeBytes bounds what one log holds, and what is kept of the reports
// that are not published yet (unpublished), by publishedEntityBytes. For a log 64 MiB
// are some 450,000 changed entities with IDs of 40 bytes. To read so many again one by one costs more than to
// read a copy of a million texts anew. The number of changes alone is no measure: a
// burst of writes can be larger than the copy it adds to.
const (
	publishedEntityChangeBytes = 64 << 20
	durableNodeChangeBytes     = 2 << 20
	publishedEntityEntryBytes  = 96
	publishedEntityNameBytes   = 32 // a string and its share of a slice that grows
	publishedEntityCommitBytes = 96 // a kept report without its entities, the same way
	publishedEntityLogLimit    = 64
)

// publishedEntityBytes is the one measure of a changed entity that is held: the text of
// its ID, its place in a map or a report, and the names that are held with it.
func publishedEntityBytes(id string, names ...string) int {
	bytes := len(id) + publishedEntityEntryBytes
	for _, name := range names {
		bytes += len(name) + publishedEntityNameBytes
	}
	return bytes
}

// KeepsPublishedChanges reports whether NewPublishedEntityChanges can follow
// engine: a proven view of one store without a write-behind buffer.
func KeepsPublishedChanges(engine Engine) bool {
	view, proven := resolveEventView(engine)
	return proven && !view.publisher.writeBehindEnabled()
}

// NewPublishedEntityChanges starts a weakly registered change tracker for a
// proven synchronous native view. Buffered acknowledgements have a separate
// publication boundary; they continue to use the original reader.
//
// With names, changes of entities that had none of these labels (types) before
// their commit and have none after it are left out, where the commit names them
// all (AffectedFact.Named).
func NewPublishedEntityChanges(engine Engine, relationships bool, names ...string) (*PublishedEntityChanges, error) {
	return newPublishedEntityChanges(engine, relationships, false, names)
}

// NewDurableNodeChanges follows physical node publications for one engine view.
// A caller following an asynchronous store must decline any snapshot with a
// pending node overlay. Those acknowledged rows have no PublishedCut yet.
func NewDurableNodeChanges(engine Engine) (*PublishedEntityChanges, error) {
	return newPublishedEntityChanges(engine, false, true, nil)
}

func newPublishedEntityChanges(engine Engine, relationships, durableOnly bool, names []string) (*PublishedEntityChanges, error) {
	view, proven := resolveEventView(engine)
	if !proven || (!durableOnly && view.publisher.writeBehindEnabled()) {
		return nil, nil
	}
	if durableOnly && (view.depth != 1 || strings.ContainsRune(view.namespaces[0], ':')) {
		return nil, nil // Raw and nested readers can span multiple schema owners.
	}
	names = slices.Compact(slices.Sorted(slices.Values(names)))
	db, err := view.publisher.beginHelperTxn()
	if err != nil {
		return nil, err
	}
	defer view.publisher.work.Leave()
	var scope string
	for depth := view.depth - 1; depth >= 0; depth-- {
		scope += view.namespaces[depth] + ":"
	}
	maxBytes := publishedEntityChangeBytes
	if durableOnly {
		maxBytes = durableNodeChangeBytes
	}
	registry := &view.publisher.nodePresences
	return registry.addPublished(view.publisher, db.oracle, scope, relationships, names, maxBytes), nil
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

func (s *badgerReadSnapshot) StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(*Node) error) error {
	if fn == nil {
		return ErrInvalidData
	}
	opts.Prefix = s.prefix + opts.Prefix
	overlay := &capturedNodes{nodes: s.overlayNodes, touched: s.nodesTouched}
	if opts.ApplyDecayFilter && len(s.overlayNodes) > 0 {
		// The snapshot captures buffered nodes whatever their visibility.
		overlay.nodes = nil
		for _, node := range s.overlayNodes {
			if !s.b.filterEntityByDecay(visibleRead, node, DecayScoringTime()) {
				overlay.nodes = append(overlay.nodes, node)
			}
		}
	}
	return s.b.streamNodesWithOptionsAtView(ctx, s.view.withView, overlay, opts, nodeBodyCacheNoAdmit, fn)
}

// StreamNodesWithOptions reads this database's nodes of the inner snapshot,
// which is opened with its prefix, and gives them their own IDs.
func (s *namespacedEntityReadSnapshot) StreamNodesWithOptions(ctx context.Context, opts StreamNodesOptions, fn func(*Node) error) error {
	source, ok := s.reader.(PublishedEntitySnapshot)
	if !ok {
		return ErrReadSnapshotUnsupported
	}
	if fn == nil {
		return ErrInvalidData
	}
	return source.StreamNodesWithOptions(ctx, opts, func(node *Node) error {
		return fn(s.n.toUserNode(node, nodeUserView{}))
	})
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
	return c.between(from, at, -1)
}

// NodeIDsBetween reads a bounded complete node delta. It declines a cut that
// lost coverage or needs more point reads than limit permits.
func (c *PublishedEntityChanges) NodeIDsBetween(from, at PublishedEntityCut, limit int) ([]NodeID, bool) {
	if c.log.relationships {
		return nil, false
	}
	nodes, _, complete := c.between(from, at, limit)
	return nodes, complete
}

func (c *PublishedEntityChanges) between(from, at PublishedEntityCut, limit int) ([]NodeID, []EdgeID, bool) {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	log := c.log
	if c.closed || from.oracle != log.oracle || at.oracle != log.oracle || from.version < log.floor || from.version > at.version {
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
		if limit >= 0 && len(nodes)+len(edges) >= limit {
			return nil, nil, false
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

// OnLost has run called, once and on a goroutine of its own, when this record does not
// reach back to the reader's cut any more. That is not the same as a record without
// changes, and no storage event tells of it: the commit can be one of another database.
func (c *PublishedEntityChanges) OnLost(run func()) {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if !c.closed {
		c.lost = run
		c.tellLost()
	}
}

// tellLost is called with the publisher's nodePresences mutex held.
func (c *PublishedEntityChanges) tellLost() {
	if run := c.lost; run != nil && c.through < c.log.floor {
		c.lost = nil
		go run()
	}
}

// Pending is how many entities changed since this reader's cut, if a reading now would
// find anything newer than that cut. An entity is listed with its newest change alone,
// which may wait behind a commit that is still being written while an earlier one can
// be read; so it counts whichever of them that is. It is not covered when the record
// does not reach back to that cut any more.
func (c *PublishedEntityChanges) Pending() (pending int, covered bool) {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if c.closed || c.through < c.log.floor {
		return 0, false
	}
	if c.log.oracle.published.Load() <= c.through {
		return 0, true
	}
	for _, version := range c.log.changed {
		if version > c.through {
			pending++
		}
	}
	return pending, true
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
	if c.closed || cut.version <= c.through {
		return
	}
	c.through = cut.version
	c.log.pruneReaders()
	c.log.pruneThrough(c.log.oldestReader())
}

// WaitCovered returns once a snapshot can be opened that this record covers. That is
// so at once, but for the instant in which one commit has reported and is about to
// be published, for the first record of a store, which has to wait until the commits
// that had reported before it are published, and after more than
// publishedEntityChangeBytes of changes have come together behind a commit that is
// still being written. None of these waits for a commit that comes later.
func (c *PublishedEntityChanges) WaitCovered(ctx context.Context) error {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	floor := c.log.floor
	registry.mu.Unlock()
	return c.log.oracle.waitPublished(ctx, floor)
}

// Close ends the record for this reader at once: what only it needed is freed, and a
// store without another one gathers nothing more. Between then covers nothing. A record
// that is dropped without Close ends when it is collected.
func (c *PublishedEntityChanges) Close() {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	if c.closed {
		return
	}
	c.closed, c.lost = true, nil
	c.log.readers = slices.DeleteFunc(c.log.readers, func(ref weak.Pointer[PublishedEntityChanges]) bool {
		reader := ref.Value()
		return reader == nil || reader == c
	})
	if len(c.log.readers) == 0 {
		c.log.empty()
		registry.dropPublished(func(log *publishedEntityLog) bool { return log == nil || log == c.log })
		if len(registry.published) == 0 {
			registry.unpublished.drop()
		}
		return
	}
	c.log.pruneThrough(c.log.oldestReader())
}

// oldestReader is the cut before which no reader needs a change.
func (c *publishedEntityLog) oldestReader() uint64 {
	oldest := uint64(math.MaxUint64)
	for _, ref := range c.readers {
		if reader := ref.Value(); reader != nil {
			oldest = min(oldest, reader.through)
		}
	}
	if oldest == math.MaxUint64 {
		return c.floor
	}
	return oldest
}

// Hold keeps the changes since this reader's cut from being given up for a
// reader that is further on, while a whole copy is read at that cut.
func (c *PublishedEntityChanges) Hold(held bool) {
	registry := &c.publisher.nodePresences
	registry.mu.Lock()
	c.held = held
	registry.mu.Unlock()
}

// reportedEntity is one node or relationship of a commit. known says that names are
// all the labels, or types, it had before the commit and has after it.
type reportedEntity struct {
	id    string
	edge  bool
	known bool
	names []string
}

// reportGathering makes one entity of the facts of a commit that follow one another
// for it.
//
// It counts what it holds and gives up at publishedEntityChangeBytes: no record could
// hold the commit, and it is then reported without its entities.
type reportGathering struct {
	wanted   bool
	full     bool
	bytes    int
	entities []reportedEntity
	// earlier finds an entity seen before: the raw keys of a commit repeat the
	// identities of its operations without their labels.
	earlier map[reportedIdentity]int
}

type reportedIdentity struct {
	id   string
	edge bool
}

func (g *reportGathering) add(fact AffectedFact) {
	identity, name := reportedIdentity{id: string(fact.NodeID)}, fact.Label
	if fact.EdgeID != "" {
		identity, name = reportedIdentity{id: string(fact.EdgeID), edge: true}, fact.Type
	}
	if !g.wanted || g.full || identity.id == "" {
		return
	}
	last := len(g.entities) - 1
	if last < 0 || g.entities[last].id != identity.id || g.entities[last].edge != identity.edge {
		// The map is made for the second entity: most commits have one.
		if last == 0 {
			g.earlier = map[reportedIdentity]int{{g.entities[0].id, g.entities[0].edge}: 0}
		}
		at, seen := g.earlier[identity]
		if !seen {
			at = len(g.entities)
			g.entities = append(g.entities, reportedEntity{id: identity.id, edge: identity.edge})
			g.bytes += publishedEntityBytes(identity.id)
			if at > 0 {
				g.earlier[identity] = at
			}
		}
		last = at
	}
	entity := &g.entities[last]
	entity.known = entity.known || fact.Named
	if name != "" && !slices.Contains(entity.names, name) {
		entity.names = append(entity.names, name)
		g.bytes += publishedEntityBytes("", name) - publishedEntityBytes("")
	}
	if g.bytes > publishedEntityChangeBytes {
		*g = reportGathering{wanted: true, full: true}
	}
}

func (g *reportGathering) end() (entities []reportedEntity, bytes int, named bool) {
	return g.entities, g.bytes, !g.full
}

// publishedScope has the logs of one database by what they take, for nodes and for
// relationships, so that an entity costs only the logs it concerns, however many
// indexes there are.
type publishedScope struct {
	scope                string
	nodes, relationships publishedKind
}

type publishedKind struct {
	all   []weak.Pointer[publishedEntityLog]
	every []weak.Pointer[publishedEntityLog] // those that take every label or type
	named map[string][]weak.Pointer[publishedEntityLog]
}

func (s *publishedScope) kind(relationships bool) *publishedKind {
	if relationships {
		return &s.relationships
	}
	return &s.nodes
}

func (p *nodePresences) routePublished() {
	p.routes = []publishedScope{}
	for _, ref := range p.published {
		log := ref.Value()
		if log == nil {
			continue
		}
		at := slices.IndexFunc(p.routes, func(known publishedScope) bool { return known.scope == log.scope })
		if at < 0 {
			at = len(p.routes)
			p.routes = append(p.routes, publishedScope{scope: log.scope})
		}
		kind := p.routes[at].kind(log.relationships)
		kind.all = append(kind.all, ref)
		if len(log.names) == 0 {
			kind.every = append(kind.every, ref)
		}
		for _, name := range log.names {
			if kind.named == nil {
				kind.named = make(map[string][]weak.Pointer[publishedEntityLog])
			}
			kind.named[name] = append(kind.named[name], ref)
		}
	}
}

// takePublished gives each log what publishedEntityLog.take would take of the commit.
func (p *nodePresences) takePublished(oracle *commitOracle, commit reportedCommit) {
	if !commit.named {
		for _, ref := range p.published {
			if log := ref.Value(); log != nil && log.oracle == oracle {
				log.take(commit)
			}
		}
		return
	}
	if p.routes == nil {
		p.routePublished()
	}
	record := func(refs []weak.Pointer[publishedEntityLog], id string) {
		for _, ref := range refs {
			if log := ref.Value(); log != nil && log.oracle == oracle {
				log.record(id, commit.version)
			}
		}
	}
	for _, entity := range commit.entities {
		for at := range p.routes {
			if !strings.HasPrefix(entity.id, p.routes[at].scope) {
				continue
			}
			kind := p.routes[at].kind(entity.edge)
			if !entity.known {
				record(kind.all, entity.id)
				continue
			}
			record(kind.every, entity.id)
			if kind.named != nil {
				for _, name := range entity.names {
					record(kind.named[name], entity.id)
				}
			}
		}
	}
}

// take records what a commit says of the entities that concern this log.
func (c *publishedEntityLog) take(commit reportedCommit) {
	if !commit.named {
		c.invalidate(commit.version)
		return
	}
	for _, entity := range commit.entities {
		if entity.edge == c.relationships && (!entity.known || c.wants(entity.names)) {
			c.record(entity.id, commit.version)
		}
	}
}

func (c *publishedEntityLog) wants(names []string) bool {
	return len(c.names) == 0 || slices.ContainsFunc(names, func(name string) bool { return slices.Contains(c.names, name) })
}

func (c *publishedEntityLog) pruneThrough(through uint64) {
	if through <= c.floor {
		return
	}
	c.raiseFloor(through)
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
			c.bytes -= publishedEntityBytes(id)
		}
	}
}

func (c *publishedEntityLog) record(id string, version uint64) {
	if version <= c.floor || !strings.HasPrefix(id, c.scope) {
		return
	}
	c.newest = max(c.newest, version)
	if previous, exists := c.changed[id]; exists {
		c.changed[id] = max(previous, version)
		return
	}
	if c.full(id) {
		// First give up the changes that only idle readers still need. A reader
		// that is reading its whole copy is none of them.
		c.pruneReaders()
		latest, held := c.floor, uint64(math.MaxUint64)
		for _, ref := range c.readers {
			if reader := ref.Value(); reader != nil {
				latest = max(latest, reader.through)
				if reader.held {
					held = min(held, reader.through)
				}
			}
		}
		c.pruneThrough(min(latest, held))
		if c.full(id) {
			// Then give up all that a reader can have seen by now. What is not
			// published yet stays: every copy will need it, and one that is read
			// from now on is exact.
			c.pruneThrough(c.oracle.published.Load())
		}
		if version <= c.floor {
			return
		}
		if c.full(id) {
			c.invalidate(version)
			return
		}
	}
	if c.changed == nil {
		c.changed = make(map[string]uint64)
	}
	c.changed[id] = version
	c.bytes += publishedEntityBytes(id)
}

// full reports whether one more change does not fit (publishedEntityChangeBytes).
func (c *publishedEntityLog) full(id string) bool {
	return publishedEntityBytes(id) > c.maxBytes-c.bytes
}

func (c *publishedEntityLog) pruneReaders() {
	c.readers = slices.DeleteFunc(c.readers, func(ref weak.Pointer[PublishedEntityChanges]) bool {
		return ref.Value() == nil
	})
}

func (c *publishedEntityLog) invalidate(version uint64) {
	// Reports can arrive out of version order. Losing a later fact
	// invalidates any earlier cut that would rely on it.
	c.raiseFloor(max(c.floor, version, c.newest))
	c.empty()
}

// empty frees every change that is held.
func (c *publishedEntityLog) empty() { c.changed, c.bytes = nil, 0 }

// raiseFloor gives up what changed until floor. A reader from before it is told.
func (c *publishedEntityLog) raiseFloor(floor uint64) {
	c.floor = floor
	for _, ref := range c.readers {
		if reader := ref.Value(); reader != nil {
			reader.tellLost()
		}
	}
}
