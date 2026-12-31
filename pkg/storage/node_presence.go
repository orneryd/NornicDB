package storage

import (
	"slices"
	"strings"
	"sync"
	"weak"
)

// NodePresence remembers which nodes a reader has seen to exist, so that it need
// not ask storage again for every one of them each time (NodeSelection.Seen).
//
// The reader numbers its nodes; one bit is kept per number. Every commit that
// changes nodes reports them here before any read can see it
// (managedBadgerDB.reportNodeChanges), with its version, the one read views are
// ordered by. So a bit says that the node exists since its last change, and
// answers every view that includes that change, whether the read that set the
// bit had an older or a newer one. A view from before the change asks storage.
type NodePresence struct {
	engine *BadgerEngine
	// scope is the ID prefix of the one database whose nodes are remembered.
	scope    string
	numberOf func(NodeID) (uint32, bool)

	mu   sync.Mutex
	seen []uint64 // one bit per number
	// pending holds the changed nodes whose bit may still be set, taken those
	// whose bit was cleared, each with the version of the last change.
	pending, taken map[NodeID]uint64
	// floor is the version up to which changes are not listed: those from before
	// this memory began and those it dropped. A view older than it can neither
	// use the bits nor add to them.
	floor uint64
	// newest is the highest version reported.
	newest uint64
}

// NodeWithoutNumber is the number of a node the reader has none for. Storage is
// asked about it each time.
const NodeWithoutNumber = ^uint32(0)

const (
	// nodePresenceMaxChanged bounds the changed nodes that are listed.
	nodePresenceMaxChanged = 64 << 10
	// nodePresenceAnsweredLocked is up to how many nodes are looked up or added
	// while commits wait; for more that is done on a copy.
	nodePresenceAnsweredLocked = 1024
)

// NewNodePresence returns the memory for a reader of engine's committed nodes,
// or nil when engine is no proven view of one store (EventViewForwarder): then
// every read asks storage. numberOf gives the number a node has now, if any. A
// presence that is no longer used needs no closing.
func NewNodePresence(engine Engine, numberOf func(NodeID) (uint32, bool)) *NodePresence {
	view, proven := resolveEventView(engine)
	if !proven || numberOf == nil {
		return nil
	}
	db, err := view.publisher.beginHelperTxn()
	if err != nil {
		return nil
	}
	defer view.publisher.work.Leave()
	presence := &NodePresence{engine: view.publisher, numberOf: numberOf}
	for depth := view.depth - 1; depth >= 0; depth-- {
		presence.scope += view.namespaces[depth] + ":"
	}
	view.publisher.nodePresences.add(presence)
	// Whatever was reported before the presence was added has a version that was
	// assigned by now.
	assigned := db.oracle.lastAssigned()
	presence.mu.Lock()
	presence.floor = max(presence.floor, assigned)
	presence.mu.Unlock()
	return presence
}

// lastAssigned is the highest version given to a commit so far, a large one that
// is still being written included.
func (o *commitOracle) lastAssigned() uint64 {
	o.mu.Lock()
	defer o.mu.Unlock()
	return max(o.nextTs, o.blockNext) - 1
}

// nodePresences are the memories a store's commits report to.
type nodePresences struct {
	mu        sync.Mutex
	list      []weak.Pointer[NodePresence]
	published []weak.Pointer[publishedEntityLog]
	// routes finds the logs an entity concerns. It is nil when published changed since.
	routes []publishedScope
	unpublished
}

// unpublished keeps what commits have reported and no reader can see yet, because a
// commit with a lower version is still being written. A record of changes that
// begins now takes it over (publishedEntityLog), so it covers every commit after the
// published version it begins at, however many are under way and for however long.
// It is kept only while there is such a record: the first one of a store begins at
// the last report before it.
type unpublished struct {
	oracle  *commitOracle
	commits []reportedCommit
	bytes   int
	// visible is the published version commits was last cleared up to.
	visible uint64
	// missed is the last version that reported and is not kept. Mostly that is the
	// commit that had no lower one under way: its own end, which follows its report,
	// publishes it.
	missed uint64
}

// reportedCommit is one report. When it is not named, its entities are not known, or
// were too many to hold.
type reportedCommit struct {
	version  uint64
	named    bool
	entities []reportedEntity
	bytes    int
}

func (u *unpublished) keep(oracle *commitOracle, commit reportedCommit, recorded bool) {
	if u.oracle != oracle {
		*u = unpublished{oracle: oracle}
	}
	if !recorded {
		u.drop()
		u.missed = max(u.missed, commit.version)
		return
	}
	// Behind a commit that takes long, nothing becomes visible, and the list is not
	// looked through for each report.
	if visible := oracle.published.Load(); visible > u.visible {
		u.visible = visible
		u.commits = slices.DeleteFunc(u.commits, func(earlier reportedCommit) bool {
			if earlier.version > visible {
				return false
			}
			u.bytes -= earlier.bytes
			return true
		})
	}
	if commit.named && len(commit.entities) == 0 {
		// It changes no node or relationship. A record needs to know nothing of it: a
		// version that no report names has none.
		return
	}
	commit.bytes += publishedEntityCommitBytes
	if commit.version <= u.visible+1 || !commit.named || commit.bytes > publishedEntityChangeBytes-u.bytes {
		u.missed = max(u.missed, commit.version)
		return
	}
	u.commits = append(u.commits, commit)
	u.bytes += commit.bytes
}

// drop gives up what is kept, because no record of changes is left to take it over.
func (u *unpublished) drop() {
	for _, commit := range u.commits {
		u.missed = max(u.missed, commit.version)
	}
	u.commits, u.bytes = nil, 0
}

func (p *nodePresences) add(presence *NodePresence) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.list = slices.DeleteFunc(p.list, func(other weak.Pointer[NodePresence]) bool { return other.Value() == nil })
	p.list = append(p.list, weak.Make(presence))
}

// addPublished registers the bounded snapshot consumers with the same
// physical owner as node-presence readers.
func (p *nodePresences) addPublished(engine *BadgerEngine, oracle *commitOracle, scope string, relationships bool, names []string, maxBytes int) *PublishedEntityChanges {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.prunePublished()
	find := func() *publishedEntityLog {
		for _, ref := range p.published {
			existing := ref.Value()
			if existing != nil && existing.oracle == oracle && existing.scope == scope && existing.relationships == relationships &&
				existing.maxBytes == maxBytes && slices.Equal(existing.names, names) {
				return existing
			}
		}
		return nil
	}
	log := find()
	if log == nil && len(names) > 0 && len(p.published) >= publishedEntityLogLimit {
		// Each log may hold publishedEntityChangeBytes of its own. Past the limit
		// an index shares the log of all labels, which only holds more than it needs.
		names = nil
		log = find()
	}
	if log == nil {
		log = &publishedEntityLog{oracle: oracle, scope: scope, relationships: relationships, names: names, maxBytes: maxBytes}
		// Every later commit reports to the log. Those before it are published,
		// kept, or not after unpublished.missed.
		log.floor = oracle.published.Load()
		if p.unpublished.oracle == oracle {
			for _, commit := range p.unpublished.commits {
				if commit.version > log.floor {
					log.take(commit)
				}
			}
			log.floor = max(log.floor, p.unpublished.missed)
		}
		p.published, p.routes = append(p.published, weak.Make(log)), nil
	}
	changes := &PublishedEntityChanges{publisher: engine, log: log, through: oracle.published.Load()}
	log.pruneReaders()
	log.readers = append(log.readers, weak.Make(changes))
	return changes
}

func (p *nodePresences) prunePublished() {
	p.dropPublished(func(log *publishedEntityLog) bool { return log == nil })
}

func (p *nodePresences) dropPublished(gone func(*publishedEntityLog) bool) {
	before := len(p.published)
	p.published = slices.DeleteFunc(p.published, func(ref weak.Pointer[publishedEntityLog]) bool { return gone(ref.Value()) })
	if len(p.published) != before {
		p.routes = nil
	}
}

// report hands the nodes scope names, or an empty ID when it does not know them
// all, to every memory.
func (p *nodePresences) report(oracle *commitOracle, ts uint64, scope cacheWriteScope) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.prunePublished()
	recorded := len(p.published) > 0
	if len(p.list) == 0 && !recorded {
		p.unpublished.keep(oracle, reportedCommit{version: ts}, false)
		return
	}
	note := func(id NodeID) {
		for _, reference := range p.list {
			if presence := reference.Value(); presence != nil {
				presence.note(id, ts)
			}
		}
	}
	commit := reportedCommit{version: ts, named: scope.complete()}
	if !commit.named {
		note("")
	} else if scope.facts != nil {
		gather := reportGathering{wanted: recorded}
		scope.facts.VisitAffectedFacts(func(fact AffectedFact) {
			gather.add(fact)
			if fact.NodeID != "" {
				note(fact.NodeID)
			}
		})
		commit.entities, commit.bytes, commit.named = gather.end()
	}
	p.takePublished(oracle, commit)
	p.unpublished.keep(oracle, commit, recorded)
}

// reportNodeChanges tells the readers that remember nodes what the publication at
// ts changed. There are five: the ordinary commit (commitShared), the end of a
// large commit (largeCommit.finish), and the physical DropPrefix, DropAll and
// Load. Each calls it itself. A new one has to do so too
// (TestEveryPublicationReportsItsNodes).
//
// No reader sees anything of a publication before its report. The reason depends
// on whether the publication touches older versions.
//
// The two commits only add versions, so their version keeps readers out. A
// DropPrefix that retains snapshots, as DROP DATABASE uses, is a large commit too.
// A view opens at the published version (commitOracle.registerReadLocked) and
// shows nothing newer. Published stays below every version that is assigned and
// not finished (commitOracle.finish), and below the open block of a large commit
// (commitOracle.openBlock). An ordinary commit reports before it finishes its
// version, a large one before release lands its block. So when the first view that includes the commit opens, the report is
// done, and the reader finds it under the lock both take (NodePresence.mu).
//
// The physical ones change what older versions show: DropAll and the purging
// DropPrefix remove them, Load brings back those of a backup. No version keeps
// readers out of that. The callers do, from before the change until the report is
// done:
//   - Restore (restoreFrom) calls DropAll and Load, and the purging DropPrefix for
//     database drops the backup holds unfinished (recoverNamespaceDrops), while it
//     holds reads: commitOracle.holdReads waits for the open views to end and turns
//     new ones away.
//   - Opening a store finishes such drops as well, and removes index entries of an
//     old format (rebuildSecondaryIndexesForV2), before anyone has the engine.
//   - The clean-up of deleted entries (compactDeletedEntries) removes its own
//     marker, which belongs to no node.
//
// The first view afterwards opens at ts or later, and what was seen before ts does
// not count for it (NodePresence.floor).
//
// It is also called for a write that failed, because a part of it may be there.
// The rollback of a large commit reports nothing: it restores the state from
// before the commit, which no view has seen changed.
func (m *managedBadgerDB) reportNodeChanges(ts uint64, scope cacheWriteScope) {
	if m.cacheOwner != nil {
		m.cacheOwner.nodePresences.report(m.oracle, ts, scope)
	}
}

func (lc *largeCommit) reportNodeChanges() {
	var scope cacheWriteScope
	if lc.cacheScope != nil {
		scope = lc.cacheScope()
	}
	lc.db.reportNodeChanges(lc.lastTs, scope)
}

// note lists one node the commit at ts changed. An empty id stands for a commit
// whose nodes are not known: nothing seen before it counts after it.
func (p *NodePresence) note(id NodeID, ts uint64) {
	if id != "" && !strings.HasPrefix(string(id), p.scope) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	// Commits can report in another order than that of their versions.
	p.newest = max(p.newest, ts)
	_, listed := p.pending[id]
	if !listed && len(p.pending)+len(p.taken) >= nodePresenceMaxChanged {
		for _, changed := range p.taken {
			p.floor = max(p.floor, changed)
		}
		p.taken = nil
	}
	if id == "" || !listed && len(p.pending) >= nodePresenceMaxChanged {
		p.floor = max(p.floor, p.newest)
		p.seen, p.pending, p.taken = nil, nil, nil
		return
	}
	if p.pending == nil {
		p.pending = make(map[NodeID]uint64)
	}
	p.pending[id] = max(p.pending[id], p.taken[id], ts)
	delete(p.taken, id)
}

// known reports which of the numbered ids are known to exist for a read at view.
// ids carry the scope. An answer stands only for a node that still has its number
// afterwards (NodeSelection.Recheck).
func (p *NodePresence) known(view uint64, ids []NodeID, numbers []uint32) []bool {
	known := make([]bool, len(ids))
	if !p.takeChanges(view) {
		return known
	}
	answer := func(seen []uint64, changed func(id NodeID) bool) {
		for index, number := range numbers {
			if word := int(number / 64); word < len(seen) && seen[word]&(1<<(number%64)) != 0 {
				known[index] = !changed(ids[index])
			}
		}
	}
	p.mu.Lock()
	if view < p.floor {
		p.mu.Unlock()
		return known
	}
	if len(ids) <= nodePresenceAnsweredLocked {
		defer p.mu.Unlock()
		answer(p.seen, func(id NodeID) bool { return p.changedAfterLocked(id, view) })
		return known
	}
	seen, changed := slices.Clone(p.seen), make(map[NodeID]struct{}, len(p.pending))
	for id := range p.pending {
		changed[id] = struct{}{}
	}
	for id, ts := range p.taken {
		if ts > view {
			changed[id] = struct{}{}
		}
	}
	p.mu.Unlock()
	answer(seen, func(id NodeID) bool { _, found := changed[id]; return found })
	return known
}

// changedAfterLocked reports whether the node changed after view, or its bit may
// be from before a change.
func (p *NodePresence) changedAfterLocked(id NodeID, view uint64) bool {
	_, pending := p.pending[id]
	return pending || p.taken[id] > view
}

// takeChanges clears the bits of the pending nodes. It reports false when a read
// at view cannot use the memory.
func (p *NodePresence) takeChanges(view uint64) bool {
	type change struct {
		id       NodeID
		ts       uint64
		number   uint32
		numbered bool
	}
	p.mu.Lock()
	usable := view >= p.floor
	changes := make([]change, 0, len(p.pending))
	for id, ts := range p.pending {
		changes = append(changes, change{id: id, ts: ts})
	}
	p.mu.Unlock()
	if len(changes) == 0 {
		return usable
	}
	// A commit waits for p.mu, so the reader's own locks are taken outside it.
	for index := range changes {
		changes[index].number, changes[index].numbered = p.numberOf(NodeID(strings.TrimPrefix(string(changes[index].id), p.scope)))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, change := range changes {
		if word := int(change.number / 64); change.numbered && word < len(p.seen) {
			p.seen[word] &^= 1 << (change.number % 64)
		}
		if p.pending[change.id] != change.ts {
			continue // changed again, or dropped, since
		}
		delete(p.pending, change.id)
		if p.taken == nil {
			p.taken = make(map[NodeID]uint64)
		}
		p.taken[change.id] = change.ts
	}
	return usable
}

// remember adds the nodes a read at view found: the numbered ids at positions. A
// node that changed after view is left out. The bit of a pending one is cleared
// before it answers anything.
func (p *NodePresence) remember(view uint64, positions []int, ids []NodeID, numbers []uint32) {
	if len(positions) == 0 {
		return
	}
	highest := uint32(0)
	for _, position := range positions {
		highest = max(highest, numbers[position])
	}
	words := int(highest/64) + 1
	var found []uint64
	if len(positions) > nodePresenceAnsweredLocked {
		found = make([]uint64, words)
		for _, position := range positions {
			found[numbers[position]/64] |= 1 << (numbers[position] % 64)
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if view < p.floor {
		return
	}
	if missing := words - len(p.seen); missing > 0 {
		p.seen = append(p.seen, make([]uint64, missing)...)
	}
	newer := false
	for _, changed := range p.taken {
		if newer = changed > view; newer {
			break
		}
	}
	if found != nil && !newer {
		for word, bits := range found {
			p.seen[word] |= bits
		}
		return
	}
	for _, position := range positions {
		if p.taken[ids[position]] <= view {
			p.seen[numbers[position]/64] |= 1 << (numbers[position] % 64)
		}
	}
}
