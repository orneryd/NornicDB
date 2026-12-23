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

// advanceFloorLocked forgets individual floors only after a common source cut
// covers them. Existing unrelated cache bodies stay warm; older in-flight fills
// and delayed writer images remain unable to reinstall a superseded body.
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

// pruneIndexScopeLocked runs with the change-state lock held and a reader cut
// sampled under that same lock. Cache revocation coarsening is independent.
func (state *durableCacheState) pruneIndexScopeLocked(readCut uint64, hasReaders bool) {
	if !hasReaders {
		// Keep the latest physical publication for a BEGIN overlapping its
		// logical publication, including assigned actions above the published
		// boundary that a new reader can still precede.
		readCut = min(readCut, max(state.indexNodesLatest, state.indexEdgesLatest))
	}
	if readCut <= state.indexRetainCut {
		return
	}
	state.indexRetainCut = readCut
	var nodesThrough, edgesThrough uint64
	state.indexNodes, nodesThrough = pruneIndexChanges(state.indexNodes, readCut)
	state.indexEdges, edgesThrough = pruneIndexChanges(state.indexEdges, readCut)
	state.indexPrunedThrough = max(state.indexPrunedThrough, nodesThrough, edgesThrough)
}

func (state *durableCacheState) clearIndexScopeLocked() {
	state.indexPrunedThrough = max(state.indexPrunedThrough, state.indexNodesLatest, state.indexEdgesLatest)
	state.indexNodes, state.indexEdges = nil, nil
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

func (state *durableCacheState) hasNodeChangeAfterLocked(cut uint64, namespace string) bool {
	if state.indexNodesLatest <= cut {
		return false
	}
	for id, ts := range state.indexNodes {
		if ts > cut && namespaceForNodeID(id) == namespace {
			return true
		}
	}
	return false
}

// commitDurableWrite is the retained managed writer's physical action. Cache
// revocation belongs inside the action, after successful durability and before
// oracle completion. Preparation/replay pass a context with no semantic owner.
func (m *managedBadgerDB) commitDurableWrite(txn *badger.Txn, ts uint64, scope cacheWriteScope, ctx context.Context, journal *commitWriter) error {
	txn.EnableOrderedWrites()
	return m.durableAction(ts, scope, ctx, journal, func() error { return txn.CommitAt(ts, nil) })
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
