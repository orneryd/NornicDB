package storage

import (
	"context"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// cacheWriteScope projects immutable affected facts and physical-key aliases.
// An unknown raw action revokes all representations; metadata explicitly names
// an empty scope. Normal graph writes never require a scan of cache populations.
type cacheWriteScope struct {
	known             bool
	facts             AffectedFacts
	deletedEdgePrefix string
}

func (scope cacheWriteScope) complete() bool {
	if projection, ok := scope.facts.(*physicalCacheProjection); ok && projection.unknown {
		return false
	}
	return scope.known
}

// indexLabelScope identifies one label's publication knowledge in a database.
// The same label in another namespace is independent.
type indexLabelScope struct {
	namespace string
	label     string
}

// indexLabelPublication records the latest physical publication that touched
// a namespaced label and a unique stamp for every such publication. The stamp
// changes even for a late lower-timestamp publication whose floor is already
// higher, so it tells every relevant change from the one before.
type indexLabelPublication struct {
	floor uint64
	stamp uint64
}

// indexLabelVersion is the comparable semantic identity of one label at a
// pinned read cut. It captures both completeness loss and the last relevant
// publication stamp without copying any body payload.
type indexLabelVersion struct {
	floor uint64
	stamp uint64
}

type durableCacheState struct {
	mu                sync.Mutex
	all               uint64
	latest            uint64
	relationshipFloor uint64 // last relationship write or unclassified durable action
	nodes             map[NodeID]uint64
	edges             map[EdgeID]uint64
	adjacency         map[NodeID]uint64
	types             map[string]uint64
	labels            map[string]uint64
	// indexNodes/indexEdges retain each changed identity's latest physical
	// timestamp while an open transaction can still need it. The latest cuts
	// bound each family
	// independently so relationship churn does not invalidate node seeks.
	// indexPrunedThrough and indexUncertainThrough are the highest physical
	// cut whose scope was discarded or unknown; a transaction whose cut is at
	// or beyond it does not need those changes.
	indexNodes            map[NodeID]uint64
	indexEdges            map[EdgeID]uint64
	indexRetainCut        uint64
	indexNodesLatest      uint64
	indexEdgesLatest      uint64
	indexNodesGeneration  uint64
	indexEdgesGeneration  uint64
	indexPrunedThrough    uint64
	indexUncertainThrough uint64
	// indexLabels retains semantic publication knowledge per (namespace,label)
	// for unchanged-label proofs. It is independent of the bounded body-cache
	// floors above: evicting a node, edge or label cache floor never forgets
	// which labels actually changed. Entries are overwritten per publication,
	// never appended, and retired by active-reader cuts or the existing cache
	// capacity bound. When knowledge is lost, indexLabelUnknownThrough makes
	// older cuts fail closed instead of proving an unchanged label.
	indexLabels                map[indexLabelScope]indexLabelPublication
	indexLabelLatest           uint64
	indexLabelSequence         uint64
	indexLabelPrunedThrough    uint64
	indexLabelUnknownThrough   uint64
	indexLabelNamespaceUnknown map[string]uint64
}

func (state *durableCacheState) nodeFloor(id NodeID) uint64 {
	return max(state.all, state.nodes[id])
}

// labelFloor is the timestamp of the last commit that wrote a node carrying
// label before or after the write, or of the last commit whose effects were
// not known.
func (state *durableCacheState) labelFloor(label string) uint64 {
	return max(state.all, state.labels[label])
}
func (state *durableCacheState) edgeFloor(id EdgeID) uint64 {
	return max(state.all, state.edges[id])
}

// semanticLabelVersion returns the namespaced label's publication floor and
// invalidation stamp for unchanged-label proofs. A missing node-change scope
// also prevents an unchanged-label proof: an unknown node could carry it.
func (state *durableCacheState) semanticLabelVersion(namespace, label string) indexLabelVersion {
	version := indexLabelVersion{floor: max(
		state.indexLabelPrunedThrough,
		state.indexLabelUnknownThrough,
		state.indexLabelNamespaceUnknown[namespace],
		state.indexPrunedThrough,
		state.indexUncertainThrough,
	)}
	if publication, ok := state.indexLabels[indexLabelScope{namespace: namespace, label: label}]; ok {
		version.floor = max(version.floor, publication.floor)
		version.stamp = publication.stamp
	}
	return version
}

// recordIndexLabelPublicationLocked records one immutable publication fact
// for a namespaced label. Both pre-write and post-write labels arrive from the
// canonical AffectedFacts producer, and repeated facts in one commit simply
// advance the stamp; they never append history.
func (state *durableCacheState) recordIndexLabelPublicationLocked(namespace, label string, ts uint64) {
	// Unknown actions also advance the retirement boundary, through this same
	// owner, without asserting knowledge of a particular label.
	state.indexLabelLatest = max(state.indexLabelLatest, ts)
	if label == "" {
		return
	}
	if state.indexLabels == nil {
		state.indexLabels = make(map[indexLabelScope]indexLabelPublication)
	}
	state.indexLabelSequence++
	scope := indexLabelScope{namespace: namespace, label: label}
	publication := state.indexLabels[scope]
	publication.floor = max(publication.floor, ts)
	publication.stamp = state.indexLabelSequence
	state.indexLabels[scope] = publication
}

// retireIndexLabelsLocked drops bounded per-label semantic knowledge after the
// existing retention capacity is exceeded. Cuts at or beyond the latest
// retained publication still need no forgotten change; older cuts fail closed
// through the unknown floor.
func (state *durableCacheState) retireIndexLabelsLocked() {
	if len(state.indexLabels) == 0 {
		return
	}
	// Preserve unknown floors per namespace so capacity loss in one database
	// does not revoke another database's independently proven labels. The
	// namespace map is itself bounded below by the same retention capacity.
	for scope, publication := range state.indexLabels {
		if state.indexLabelNamespaceUnknown == nil {
			state.indexLabelNamespaceUnknown = make(map[string]uint64)
		}
		state.indexLabelNamespaceUnknown[scope.namespace] = max(state.indexLabelNamespaceUnknown[scope.namespace], publication.floor)
	}
	state.indexLabels = nil
}

// collapseIndexLabelNamespaceUnknownLocked bounds per-namespace retirement
// metadata. Once the existing capacity is exceeded, one global unknown floor
// keeps every older cut fail-closed without retaining a tombstone per tenant.
func (state *durableCacheState) collapseIndexLabelNamespaceUnknownLocked() {
	if len(state.indexLabelNamespaceUnknown) == 0 {
		return
	}
	var through uint64
	for _, floor := range state.indexLabelNamespaceUnknown {
		through = max(through, floor)
	}
	state.indexLabelUnknownThrough = max(state.indexLabelUnknownThrough, through)
	state.indexLabelNamespaceUnknown = nil
}

// advanceFloorLocked forgets individual floors only after a common source cut
// covers them. Existing unrelated cache bodies stay warm; older in-flight fills
// and delayed writer images remain unable to reinstall a superseded body.
// Semantic index label knowledge deliberately survives this coarse cache-floor
// compaction.
func (state *durableCacheState) advanceFloorLocked() {
	state.all = max(state.all, state.latest)
	state.nodes, state.edges, state.adjacency, state.types, state.labels = nil, nil, nil, nil, nil
}

// pruneIndexChanges releases identities no remaining physical snapshot needs.
// Repeated writes overwrite one timestamp; they never append history records.
func pruneIndexChanges[ID ~string](changes map[ID]uint64, cut uint64) (map[ID]uint64, uint64) {
	original := len(changes)
	var through uint64
	for id, ts := range changes {
		if ts < cut {
			delete(changes, id)
			through = max(through, ts)
		}
	}
	if len(changes) == 0 {
		return nil, through
	}
	if len(changes) < original/4 {
		// A long reader released most entries. Release the peak bucket capacity
		// as well, retaining only the still-needed identity metadata.
		compact := make(map[ID]uint64, len(changes))
		for id, ts := range changes {
			compact[id] = ts
		}
		changes = compact
	}
	return changes, through
}

// pruneIndexLabelsLocked releases per-label knowledge older than the active
// reader cut. Every dropped floor is reported so a future cut below it cannot
// use an absent entry as proof.
func (state *durableCacheState) pruneIndexLabelsLocked(cut uint64) uint64 {
	if len(state.indexLabels) == 0 {
		return 0
	}
	original := len(state.indexLabels)
	var through uint64
	for scope, publication := range state.indexLabels {
		if publication.floor < cut {
			delete(state.indexLabels, scope)
			through = max(through, publication.floor)
		}
	}
	if len(state.indexLabels) == 0 {
		return through
	}
	if len(state.indexLabels) < original/4 {
		compact := make(map[indexLabelScope]indexLabelPublication, len(state.indexLabels))
		for scope, publication := range state.indexLabels {
			compact[scope] = publication
		}
		state.indexLabels = compact
	}
	return through
}

// pruneIndexScopeLocked runs with the change-state lock held and a reader cut
// sampled under that same lock. Cache revocation coarsening is independent.
func (state *durableCacheState) pruneIndexScopeLocked(readCut uint64, hasReaders bool) {
	if !hasReaders {
		// Keep the latest physical publication for a BEGIN overlapping its
		// logical publication, including assigned actions above the published
		// boundary that a new reader can still precede.
		readCut = min(readCut, max(state.indexNodesLatest, state.indexEdgesLatest, state.indexLabelLatest))
	}
	if readCut <= state.indexRetainCut {
		return
	}
	state.indexRetainCut = readCut
	var nodesThrough, edgesThrough uint64
	state.indexNodes, nodesThrough = pruneIndexChanges(state.indexNodes, readCut)
	state.indexEdges, edgesThrough = pruneIndexChanges(state.indexEdges, readCut)
	labelThrough := state.pruneIndexLabelsLocked(readCut)
	for namespace, floor := range state.indexLabelNamespaceUnknown {
		if floor < readCut {
			delete(state.indexLabelNamespaceUnknown, namespace)
			labelThrough = max(labelThrough, floor)
		}
	}
	if len(state.indexLabelNamespaceUnknown) == 0 {
		state.indexLabelNamespaceUnknown = nil
	}
	state.indexLabelPrunedThrough = max(state.indexLabelPrunedThrough, labelThrough)
	state.indexPrunedThrough = max(state.indexPrunedThrough, nodesThrough, edgesThrough)
}

func (state *durableCacheState) clearIndexScopeLocked() {
	state.indexPrunedThrough = max(state.indexPrunedThrough, state.indexNodesLatest, state.indexEdgesLatest)
	state.indexLabelPrunedThrough = max(state.indexLabelPrunedThrough, state.indexLabelLatest)
	state.indexNodes, state.indexEdges, state.indexLabels, state.indexLabelNamespaceUnknown = nil, nil, nil, nil
	state.indexNodesGeneration++
	state.indexEdgesGeneration++
}

func (state *durableCacheState) collectIndexChangesLocked(cut uint64, namespace string, inflight, wantNodes, wantEdges bool) ([]NodeID, []EdgeID) {
	var nodes []NodeID
	var edges []EdgeID
	if wantNodes && (inflight || state.indexNodesLatest > cut) {
		for id, ts := range state.indexNodes {
			if (inflight || ts > cut) && namespaceForNodeID(id) == namespace {
				nodes = append(nodes, id)
			}
		}
	}
	if wantEdges && (inflight || state.indexEdgesLatest > cut) {
		for id, ts := range state.indexEdges {
			if (inflight || ts > cut) && namespaceForEdgeID(id) == namespace {
				edges = append(edges, id)
			}
		}
	}
	return nodes, edges
}

// commitDurableWrite is the retained managed writer's physical action. Cache
// revocation belongs inside the action, after successful durability and before
// oracle completion. Preparation/replay pass a context with no semantic owner.
func (m *managedBadgerDB) commitDurableWrite(txn *badger.Txn, ts uint64, scope cacheWriteScope, ctx context.Context, journal *commitWriter, written func()) error {
	txn.EnableOrderedWrites()
	return m.durableAction(ts, scope, ctx, journal, func() error {
		if err := txn.CommitAt(ts, nil); err != nil {
			return err
		}
		if written != nil {
			written()
		}
		return nil
	})
}

// durableAction also encloses Badger's raw restore/reset actions. Those APIs
// have different physical calls, but share the same decision and revocation.
func (m *managedBadgerDB) durableAction(ts uint64, scope cacheWriteScope, ctx context.Context, journal *commitWriter, action func() error) error {
	return DecidePublication(ctx, func() error {
		if journal != nil {
			// A failed flush already blocks Badger writes. Refuse before
			// recording replayable intent. A later failure still follows
			// the accepted-outcome path below.
			if err := m.DB.FlushError(); err != nil {
				return err
			}
			if err := journal.acceptNativeWAL(); err != nil {
				return err
			}
		}
		if err := action(); err != nil {
			if journal != nil && journal.entityJournalAccepted {
				return journal.acceptedNativeWALError(err)
			}
			return err
		}
		if m.cacheOwner != nil {
			m.cacheOwner.issueDurableCacheScope(ts, scope, m.oracle)
		}
		runDurableCacheHook(ts)
		return nil
	})
}

func (b *BadgerEngine) issueDurableCacheScope(ts uint64, scope cacheWriteScope, oracle *commitOracle) {
	state := &b.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	// Sample only after excluding scope publication and pruning. A stale
	// no-reader sample must never retire a concurrent BEGIN's history.
	readCut, hasReaders := oracle.oldestReadCut()
	state.latest = max(state.latest, ts)
	if !scope.complete() {
		state.relationshipFloor = max(state.relationshipFloor, ts)
		state.advanceFloorLocked()
		state.indexUncertainThrough = max(state.indexUncertainThrough, ts)
		state.indexLabelUnknownThrough = max(state.indexLabelUnknownThrough, ts)
		state.recordIndexLabelPublicationLocked("", "", ts)
		state.indexNodesGeneration++
		state.indexEdgesGeneration++
		state.indexNodesLatest = max(state.indexNodesLatest, ts)
		state.indexEdgesLatest = max(state.indexEdgesLatest, ts)
		state.pruneIndexScopeLocked(readCut, hasReaders)
		if scope.deletedEdgePrefix == "" {
			b.invalidateCachesAfterRestore()
		} else {
			b.invalidateEntityCaches()
			b.invalidateEdgeTypeCacheByPrefix(scope.deletedEdgePrefix)
		}
		return
	}
	var nodeChanges, edgeChanges bool
	if scope.facts != nil {
		scope.facts.VisitAffectedFacts(func(fact AffectedFact) {
			if fact.NodeID != "" {
				nodeChanges = true
				prev := state.nodes[fact.NodeID]
				if state.indexNodes == nil {
					state.indexNodes = make(map[NodeID]uint64)
				}
				state.indexNodes[fact.NodeID] = max(state.indexNodes[fact.NodeID], ts)
				state.indexNodesLatest = max(state.indexNodesLatest, ts)
				if state.nodes == nil {
					state.nodes = make(map[NodeID]uint64)
				}
				state.nodes[fact.NodeID] = max(prev, ts)
				b.cacheDeleteNode(fact.NodeID, nodeCacheAllForms)
				if fact.Label != "" {
					if state.labels == nil {
						state.labels = make(map[string]uint64)
					}
					state.labels[fact.Label] = max(state.labels[fact.Label], ts)
					state.recordIndexLabelPublicationLocked(namespaceForNodeID(fact.NodeID), fact.Label, ts)
					b.labelCacheInvalidateForNodeLabels([]string{fact.Label}, fact.NodeID)
				}
			}
			if fact.EdgeID != "" {
				edgeChanges = true
				prev := state.edges[fact.EdgeID]
				if state.indexEdges == nil {
					state.indexEdges = make(map[EdgeID]uint64)
				}
				state.indexEdges[fact.EdgeID] = max(state.indexEdges[fact.EdgeID], ts)
				state.indexEdgesLatest = max(state.indexEdgesLatest, ts)
				state.relationshipFloor = max(state.relationshipFloor, ts)
				if state.edges == nil {
					state.edges = make(map[EdgeID]uint64)
				}
				state.edges[fact.EdgeID] = max(prev, ts)
				b.cacheDeleteEdge(fact.EdgeID)
				if fact.StartNode != "" || fact.EndNode != "" {
					if state.adjacency == nil {
						state.adjacency = make(map[NodeID]uint64)
					}
					state.adjacency[fact.StartNode] = max(state.adjacency[fact.StartNode], ts)
					state.adjacency[fact.EndNode] = max(state.adjacency[fact.EndNode], ts)
					b.adjCacheInvalidateForEdge(fact.StartNode, fact.EndNode)
				}
				if fact.Type != "" {
					if state.types == nil {
						state.types = make(map[string]uint64)
					}
					state.types[fact.Type] = max(state.types[fact.Type], ts)
					b.InvalidateEdgeTypeCache(fact.Type)
				}
			}
		})
	}
	if nodeChanges {
		state.indexNodesGeneration++
	}
	if edgeChanges {
		state.indexEdgesGeneration++
	}
	state.pruneIndexScopeLocked(readCut, hasReaders)
	if scope.facts == nil {
		return
	}
	// Floor retention follows the engine's existing cache capacities, rather
	// than the number of entities ever written. Coarsening scans no payloads
	// or cache populations and does not clear unrelated cached entries.
	limit := max(1, b.nodeCacheMaxEntries, b.edgeCacheMaxItems, b.adjCacheMaxNodes, b.edgeTypeCacheMaxTypes, b.labelFirstCacheMax)
	if len(state.nodes)+len(state.edges)+len(state.adjacency)+len(state.types)+len(state.labels) > limit {
		state.advanceFloorLocked()
	}
	// Semantic label knowledge has its own bounded retention. Unrelated body
	// or edge cache pressure cannot retire it, but exceeding this capacity
	// drops it with an explicit unknown floor instead of keeping an unbounded
	// per-label history.
	if len(state.indexLabels) > limit {
		state.retireIndexLabelsLocked()
	}
	if len(state.indexLabelNamespaceUnknown) > limit {
		state.collapseIndexLabelNamespaceUnknownLocked()
	}
}

var durableCacheHook struct {
	sync.RWMutex
	run func(uint64)
}

func runDurableCacheHook(ts uint64) {
	durableCacheHook.RLock()
	run := durableCacheHook.run
	durableCacheHook.RUnlock()
	if run != nil {
		run(ts)
	}
}

func setDurableCacheHook(run func(uint64)) func() {
	durableCacheHook.Lock()
	previous := durableCacheHook.run
	durableCacheHook.run = run
	durableCacheHook.Unlock()
	return func() {
		durableCacheHook.Lock()
		durableCacheHook.run = previous
		durableCacheHook.Unlock()
	}
}

// bodyCandidatesAfterCut limits the prepared writer's point checks to bodies
// whose physical version may have moved. The writer has already acquired its
// identity authority and opened the reading view. Unclassified writes and
// retained-scope loss leave every key eligible for the ordinary version check.
func (state *durableCacheState) bodyCandidatesAfterCut(ctx context.Context, keys []uniqueConstraintLockKey, cut uint64) ([]uniqueConstraintLockKey, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	if cut < max(state.indexUncertainThrough, state.indexPrunedThrough) {
		return keys, ctx.Err()
	}
	if max(state.indexNodesLatest, state.indexEdgesLatest) <= cut {
		return nil, ctx.Err()
	}
	var candidates []uniqueConstraintLockKey
	var cancellation bulkReadCancellation
	for _, key := range keys {
		if err := cancellation.check(ctx); err != nil {
			return nil, err
		}
		if key.shared {
			continue
		}
		var version uint64
		switch key.entityKind {
		case 1:
			version = state.indexNodes[NodeID(key.entityID)]
		case 2:
			version = state.indexEdges[EdgeID(key.entityID)]
		}
		if version > cut {
			candidates = append(candidates, key)
		}
	}
	return candidates, ctx.Err()
}
