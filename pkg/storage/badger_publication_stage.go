package storage

import (
	"context"
	"sync"
)

// Ordered post-commit publication (F-PUBLISH).
//
// After a commit, the structures derived from committed entities are updated
// in memory: the node, query-node and edge caches, the label, edge-type and
// adjacency caches, the property and composite indexes, the unique-value
// registries, the relationship-uniqueness index, the cached counts and the
// pending-embedding candidates. The contract, per entity and per unique
// value: what those structures hold for it is the result of the commits that
// touch it applied in commit-timestamp order up to some timestamp, and a
// write returns only once that covers its own commit.
//
// Each commit's update is its own delta (old to new, from the commit's own
// operations), which is correct only right after the update of the commit
// before it that touched the same entity or value. So every commit hands its
// delta, with the keys it touches, to the commit writer
// (commitWriter.publish, publishKeys) instead of applying it, and the commit
// oracle runs them in one stage (publicationStage): each once, after Badger
// has published it and after every earlier commit's publication that shares
// one of its keys. Publications with disjoint keys run in parallel. The
// committer waits for its own publication before it returns. Engine writes,
// transaction commits, write-behind replay, the decay suppression rewrites
// and the embedding sidecar all commit through the oracle.
//
// A key is an entity (NodeID, EdgeID) or a unique value the commit frees or
// takes (uniqueConstraintLockKey, as the key locks name them). The consumers
// whose updates commute need no key: counts, label, edge-type and adjacency
// cache invalidations, pending-embedding candidates.
//
// The stage orders an affected fact on the entity it names: every before/
// after/label fact about one node or edge is one dependency, and a fact that
// names no entity keeps its own key. The commit keeps the facts themselves,
// because the cache projections still visit pub.keys.
//
// A publication updates in-memory structures and may read immutable commit-
// version images for accounting. It never commits or takes managed admission,
// so the stage never waits on itself
// (TestPublicationStageBoundary). Listeners (commit notifications) and
// Badger-side follow-ups (positional counts, ID counters, MVCC sequence)
// stay outside it.

// commitPublication is a commit's derived-state publication and the keys it
// is ordered on.
type commitPublication struct {
	metadata     bool
	syncMetadata bool // synchronize metadata while the commit gate is exclusive
	// besideLarge: the commit may land while a large commit is written. It holds
	// the locks of every entity it changes, or writes metadata that no large
	// commit writes. The zero value waits.
	besideLarge bool
	cacheScope  *cacheWriteScope
	keys        []any
	owner       *commitWriter // prepares images and reserves notifications at the physical owner
	run         func()
	ts          uint64 // assigned by register, before any publication can run
}

type stagedPublication struct {
	ts      uint64
	keys    []any
	run     func()
	running bool
}

// publicationKeyQueue keeps the first timestamp inline: most entity keys
// have only one pending writer and need no separately allocated slice.
// Further timestamps retain registration order, which may differ from commit
// order; dependency selection still examines every pending timestamp.
type publicationKeyQueue struct {
	first uint64
	rest  []uint64
}

// publicationStage orders the publications of written commits by commit
// timestamp, per key.
type publicationStage struct {
	mu                   sync.Mutex
	changed              sync.Cond
	pending              map[uint64]*stagedPublication
	byKey                map[any]publicationKeyQueue // the pending timestamps of each key
	discardTableWhenIdle bool
}

// publicationDependencyKey orders all facts about one entity together while
// preserving the original facts for cache projection. Entity-free facts and
// other key types retain their original dependencies.
func publicationDependencyKey(key any) any {
	fact, ok := key.(AffectedFact)
	if !ok {
		return key
	}
	if fact.NodeID != "" {
		return fact.NodeID
	}
	if fact.EdgeID != "" {
		return fact.EdgeID
	}
	return fact
}

// register adds the publication of the commit written at ts. The committer
// registers it after its write and before ts is finished, so every
// publication of a lower timestamp is registered once ts is published.
func (s *publicationStage) register(ts uint64, pub *commitPublication) {
	if pub == nil || pub.run == nil {
		return
	}
	pub.ts = ts
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.pending == nil {
		s.pending = make(map[uint64]*stagedPublication)
		s.changed.L = &s.mu
	}
	if s.byKey == nil {
		s.byKey = make(map[any]publicationKeyQueue)
	}
	s.pending[ts] = &stagedPublication{ts: ts, keys: pub.keys, run: pub.run}
	for _, rawKey := range pub.keys {
		key := publicationDependencyKey(rawKey)
		queue, exists := s.byKey[key]
		// Registration holds mu for the entire commit, so another occurrence
		// of its timestamp is either first or the last appended timestamp.
		// Entity operations, embedding hints and affected facts may name the
		// same key.
		if exists && (queue.first == ts || (len(queue.rest) > 0 && queue.rest[len(queue.rest)-1] == ts)) {
			continue
		}
		if !exists {
			queue.first = ts
		} else {
			queue.rest = append(queue.rest, ts)
		}
		s.byKey[key] = queue
	}
	if len(s.byKey) > maxReusableCommitKeys {
		s.discardTableWhenIdle = true
	}
}

// apply returns once the publication registered at ts has run, which the
// caller has seen published. It runs it itself when no earlier pending
// publication shares a key with it; otherwise it runs the earliest such
// publication that can run, or waits for the one running elsewhere. So no
// publication depends on its own committer's goroutine. A zero timestamp drains
// all registered publications under the caller's exclusive commit gate.
func (s *publicationStage) apply(ts uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		target := ts
		if ts == 0 {
			// Zero selects the complete physical cut. Its caller holds the
			// commit gate exclusively, so no registration can extend it.
			for pending := range s.pending {
				if target == 0 || pending < target {
					target = pending
				}
			}
		}
		p := s.pending[target]
		if p == nil {
			return
		}
		if next := s.runnableLocked(p); next != nil {
			s.runLocked(next)
			continue
		}
		s.changed.Wait()
	}
}

// unfinishedThrough returns the keys of each publication registered at or below
// ts that has not finished, by its timestamp. The caller has seen ts published,
// so all of them are registered, and there will be no others.
func (s *publicationStage) unfinishedThrough(ts uint64) map[uint64][]any {
	unfinished, _ := s.unfinishedThroughReserved(ts, nil)
	return unfinished
}

func (s *publicationStage) unfinishedThroughReserved(ts uint64, reserve func(int64) error) (map[uint64][]any, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reserve != nil {
		count := 0
		for at := range s.pending {
			if at <= ts {
				count++
			}
		}
		if err := reserve(48 + int64(count)*64); err != nil {
			return nil, err
		}
	}
	var unfinished map[uint64][]any
	for at, pub := range s.pending {
		if at > ts {
			continue
		}
		if unfinished == nil {
			unfinished = make(map[uint64][]any)
		}
		unfinished[at] = pub.keys
	}
	return unfinished, nil
}

// unfinishedNodes returns those of the caller's nodes that a publication which
// has not finished touches. each visits the nodes, at most count of them, and
// wanted tells whether a node is one. The smaller of the two sets is searched.
func (s *publicationStage) unfinishedNodes(count int, wanted func(NodeID) bool, each func(visit func(NodeID))) map[NodeID]struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.byKey) == 0 {
		return nil
	}
	var unfinished map[NodeID]struct{}
	add := func(id NodeID) {
		if unfinished == nil {
			unfinished = make(map[NodeID]struct{})
		}
		unfinished[id] = struct{}{}
	}
	if len(s.byKey) < count {
		for key := range s.byKey {
			if id, node := key.(NodeID); node && wanted(id) {
				add(id)
			}
		}
		return unfinished
	}
	each(func(id NodeID) {
		if _, touched := s.byKey[id]; touched {
			add(id)
		}
	})
	return unfinished
}

// runnableLocked returns the publication to run to make progress toward p: p
// itself when no earlier pending publication shares a key with it, else the
// one its earliest such publication waits on. Nil when that one is running.
func (s *publicationStage) runnableLocked(p *stagedPublication) *stagedPublication {
	for {
		earlier := s.earliestDependencyLocked(p)
		if earlier == nil {
			if p.running {
				return nil
			}
			return p
		}
		p = earlier
	}
}

func (s *publicationStage) earliestDependencyLocked(p *stagedPublication) *stagedPublication {
	var earliest *stagedPublication
	for _, rawKey := range p.keys {
		queue := s.byKey[publicationDependencyKey(rawKey)]
		if queue.first < p.ts && (earliest == nil || queue.first < earliest.ts) {
			earliest = s.pending[queue.first]
		}
		for _, at := range queue.rest {
			if at < p.ts && (earliest == nil || at < earliest.ts) {
				earliest = s.pending[at]
			}
		}
	}
	return earliest
}

// runLocked runs p without holding the stage's lock and retires it, also
// when it panics: the panic surfaces in this caller and the stage goes on.
func (s *publicationStage) runLocked(p *stagedPublication) {
	p.running = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.retireLocked(p)
	}()
	runPublicationStageHook(p.ts)
	p.run()
}

func (s *publicationStage) retireLocked(p *stagedPublication) {
	delete(s.pending, p.ts)
	if s.discardTableWhenIdle && len(s.pending) == 0 {
		// No remaining publication can depend on a key in this table.
		s.byKey = nil
		s.discardTableWhenIdle = false
		s.changed.Broadcast()
		return
	}
	for _, rawKey := range p.keys {
		key := publicationDependencyKey(rawKey)
		queue, exists := s.byKey[key]
		if !exists {
			continue // a repeated dependency was already retired
		}
		if queue.first == p.ts {
			if len(queue.rest) == 0 {
				delete(s.byKey, key)
				continue
			}
			queue.first, queue.rest = queue.rest[0], queue.rest[1:]
		} else {
			for i, at := range queue.rest {
				if at == p.ts {
					queue.rest = append(queue.rest[:i], queue.rest[i+1:]...)
					break
				}
			}
		}
		s.byKey[key] = queue
	}
	s.changed.Broadcast()
}

// pendingCount is the number of registered publications not yet run.
func (s *publicationStage) pendingCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// publicationUniqueKey scopes uniqueness publication to its database.
type publicationUniqueKey struct {
	namespace string
	value     uniqueConstraintLockKey
}

// appendNodePublicationKeys appends the keys a publication of a node write
// is ordered on: the node, and the unique values old (the pre-write node) and
// written hold, the ones the write frees and takes. A value the write keeps
// (nodeKeepsValues) is neither: a publication that takes it from this node, or
// gives it to another after that, is ordered on the node by the commit that
// freed it.
//
// view is the commit's captured constraint metadata. It supplies every rule
// this reads and takes no lock, so late derivation from a restored operation
// never waits on the schema while the caller may hold the commit gate.
//
// created says that a missing old means there was none, so the facts name every
// label or type the entity had and has (AffectedFact.Named).
func appendNodePublicationKeys(ctx context.Context, keys []any, view *publicationConstraintView, id NodeID, old, written *Node, created bool) ([]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keys = append(keys, id)
	keys = append(keys, AffectedFact{NodeID: id, Deleted: written == nil, Named: created || old != nil})
	for _, image := range []*Node{old, written} {
		if image != nil {
			for _, label := range image.Labels {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				keys = append(keys, AffectedFact{NodeID: id, Label: label, Before: image == old, Deleted: written == nil})
			}
		}
	}
	if view == nil || view.nodeRules == 0 {
		return keys, nil
	}
	namespace := namespaceForNodeID(id)
	// The rules are walked here, not in a callback: a rule is then addressed
	// through its index and its strings are never copied into a closure.
	for i := -1; i < len(view.rest); i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rule := view.ruleAt(i)
		if rule.empty() || rule.kind != ConstraintEntityNode {
			continue
		}
		kept, err := nodeKeepsValues(ctx, rule.label, old, written, rule.property)
		if err != nil {
			return nil, err
		}
		if kept {
			continue
		}
		// One key names both values when only validation tells them apart.
		var previous uniqueConstraintLockKey
		var havePrevious bool
		for _, node := range [2]*Node{old, written} {
			if node == nil || !hasLabel(node.Labels, rule.label) {
				continue
			}
			value, ok := node.Properties[rule.property]
			if !ok {
				continue
			}
			// Dependency preparation follows the caller-selected publication phase:
			// a plain request may cancel; accepted completion is detached.
			key, keyed, err := indexValueKey(ctx, value)
			if err != nil {
				return nil, err
			}
			if !keyed {
				continue
			}
			dependency := uniqueConstraintLockKey{label: rule.label, property: rule.property, value: key}
			if !havePrevious || dependency != previous {
				keys = append(keys, publicationUniqueKey{namespace, dependency})
			}
			previous, havePrevious = dependency, true
		}
	}
	return keys, nil
}

// appendEdgePublicationKeys appends the keys a publication of an edge write
// is ordered on: the edge, and the relationship-uniqueness values old and
// written hold. view supplies every rule, as for nodes.
//
// created says that a missing old means there was none, so the facts name every
// label or type the entity had and has (AffectedFact.Named).
func appendEdgePublicationKeys(ctx context.Context, keys []any, view *publicationConstraintView, id EdgeID, old, written *Edge, created bool) ([]any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	keys = append(keys, id)
	keys = append(keys, AffectedFact{EdgeID: id, Deleted: written == nil, Named: created || old != nil})
	for _, image := range []*Edge{old, written} {
		if image != nil {
			keys = append(keys, AffectedFact{EdgeID: id, StartNode: image.StartNode, EndNode: image.EndNode, Type: image.Type, Before: image == old, Deleted: written == nil})
		}
	}
	if view == nil {
		return keys, nil
	}
	namespace := namespaceForEdgeID(id)
	for i := -1; i < len(view.rest); i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rule := view.ruleAt(i)
		if rule.empty() || rule.kind != ConstraintEntityRelationship {
			continue
		}
		label := "\x00relationship:" + rule.label
		for _, edge := range [2]*Edge{old, written} {
			if edge == nil || len(edge.Properties) == 0 || edge.Type != rule.label {
				continue
			}
			properties := rule.properties
			if len(properties) == 0 {
				single := [1]string{rule.property}
				properties = single[:]
			}
			values, ok, err := relationshipConstraintValueKeys(ctx, properties, edge.Properties, true)
			if err != nil {
				return nil, err
			}
			if !ok || len(values) == 0 {
				continue
			}
			var key interface{} = values[0]
			if len(values) > 1 {
				// Digest preparation uses the same phase lifetime. A canceled plain
				// request returns an error and publishes no partial dependency set.
				composite, err := NewCompositeKey(ctx, values...)
				if err != nil {
					return nil, err
				}
				key = composite.Hash
			}
			keys = append(keys, publicationUniqueKey{namespace, uniqueConstraintLockKey{label: label, property: rule.propertyKey, value: key}})
		}
	}
	return keys, nil
}

// appendOperationPublicationKeys appends the keys of a commit's operations:
// every node and edge they write, edges a node delete removed, and the unique
// values they free and take.
func appendOperationPublicationKeys(ctx context.Context, keys []any, view *publicationConstraintView, ops []Operation) ([]any, error) {
	return appendOperationKeys(ctx, keys, view, ops, false)
}

// appendOperationKeys walks the same affected identities for index dependencies
// and stored-image capture. Capture has no consumer for facts or unique keys.
func appendOperationKeys(ctx context.Context, keys []any, view *publicationConstraintView, ops []Operation, entitiesOnly bool) ([]any, error) {
	appendNode := func(id NodeID, old, written *Node, created bool) error {
		if entitiesOnly {
			keys = append(keys, id)
			return nil
		}
		var err error
		keys, err = appendNodePublicationKeys(ctx, keys, view, id, old, written, created)
		return err
	}
	appendEdge := func(id EdgeID, old, written *Edge, created bool) error {
		if entitiesOnly {
			keys = append(keys, id)
			return nil
		}
		var err error
		keys, err = appendEdgePublicationKeys(ctx, keys, view, id, old, written, created)
		return err
	}
	visitor := operationPublicationVisitor{
		node: appendNode,
		edge: appendEdge,
		deletedEdge: func(id EdgeID) {
			keys = append(keys, id)
			if !entitiesOnly {
				keys = append(keys, AffectedFact{EdgeID: id, Deleted: true})
			}
		},
	}
	if !entitiesOnly {
		visitor.fact = func(fact AffectedFact) { keys = append(keys, fact) }
	}
	if err := visitOperationPublication(ctx, ops, visitor); err != nil {
		return nil, err
	}
	return keys, nil
}

type operationPublicationVisitor struct {
	node        func(id NodeID, old, written *Node, created bool) error
	edge        func(id EdgeID, old, written *Edge, created bool) error
	deletedEdge func(EdgeID)
	fact        func(AffectedFact)
}

// visitOperationPublication owns the source images and cascade facts for
// both publication dependencies and the write-order footprint.
func visitOperationPublication(ctx context.Context, ops []Operation, visit operationPublicationVisitor) error {
	for _, op := range ops {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		switch op.Type {
		case OpCreateNode, OpUpdateNode:
			if op.Node != nil {
				err = visit.node(op.Node.ID, op.OldNode, op.Node, op.Type == OpCreateNode)
			}
		case OpDeleteNode:
			if err := visit.node(op.NodeID, op.OldNode, nil, false); err != nil {
				return err
			}
			for _, edgeID := range op.DeletedEdgeIDs {
				if err := ctx.Err(); err != nil {
					return err
				}
				visit.deletedEdge(edgeID)
			}
			if visit.fact != nil {
				for _, fact := range op.DeletedEdgeFacts {
					if err := ctx.Err(); err != nil {
						return err
					}
					visit.fact(fact)
				}
			}
		case OpCreateEdge, OpUpdateEdge:
			if op.Edge != nil {
				err = visit.edge(op.Edge.ID, op.OldEdge, op.Edge, op.Type == OpCreateEdge)
			}
		case OpDeleteEdge:
			err = visit.edge(op.EdgeID, op.OldEdge, nil, false)
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}

var (
	publicationStageHookMu sync.RWMutex
	publicationStageHook   func(ts uint64)
)

// setPublicationStageHook installs a test seam the stage calls before each
// publication it runs, with the commit's timestamp, and returns the restore.
func setPublicationStageHook(hook func(ts uint64)) func() {
	publicationStageHookMu.Lock()
	previous := publicationStageHook
	publicationStageHook = hook
	publicationStageHookMu.Unlock()
	return func() {
		publicationStageHookMu.Lock()
		publicationStageHook = previous
		publicationStageHookMu.Unlock()
	}
}

func runPublicationStageHook(ts uint64) {
	publicationStageHookMu.RLock()
	hook := publicationStageHook
	publicationStageHookMu.RUnlock()
	if hook != nil {
		hook(ts)
	}
}
