package search

import (
	"context"
	"errors"
	"fmt"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"maps"
	"slices"
	"sync"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// lockMutation orders one identity with its live index application while the
// registry mutex protects generation maps. Hash collisions only serialize
// unrelated work; they cannot change ownership or ordering.
func (s *Service) lockMutation(id string) *mutationLane {
	lane := s.mutationLane(id)
	lane.Lock()
	s.nodeMutationMu.Lock()
	return lane
}

// mutationLane is the lane of one identity. installed counts what refreshes have
// installed under it, or have tried to; it is guarded by nodeMutationMu and only grows.
type mutationLane struct {
	sync.Mutex
	installed uint64
}

func (s *Service) mutationLane(id string) *mutationLane {
	const offset64 = uint64(14695981039346656037)
	const prime64 = uint64(1099511628211)
	hash := offset64
	for i := 0; i < len(id); i++ {
		hash ^= uint64(id[i])
		hash *= prime64
	}
	return &s.mutationLanes[hash%uint64(len(s.mutationLanes))]
}

func (s *Service) unlockMutation(lane *mutationLane) {
	s.nodeMutationMu.Unlock()
	lane.Unlock()
}

// mutationRegistry binds one identity kind to its service and pending generations.
// It is embedded in Service; pending is accessed only under nodeMutationMu.
type mutationRegistry[ID ~string] struct {
	service *Service
	pending map[ID]uint64
}

// identityMutation is a comparable reservation naming one identity generation.
// Its registry keeps service and map ownership outside the copied token.
type identityMutation[ID ~string] struct {
	registry   *mutationRegistry[ID]
	id         ID
	generation uint64
}

// owner returns the issuing service, including for an empty reservation.
func (mutation identityMutation[ID]) owner() *Service {
	if mutation.registry == nil {
		return nil
	}
	return mutation.registry.service
}

// reserveIdentityMutation supersedes older work for id. awaited is set when a caller
// waits for the outcome (refuseMutation). Caller holds nodeMutationMu.
func reserveIdentityMutation[ID ~string](s *Service, registry *mutationRegistry[ID], id ID, awaited bool) identityMutation[ID] {
	if registry.pending == nil {
		*registry = mutationRegistry[ID]{service: s, pending: make(map[ID]uint64)}
	}
	return identityMutation[ID]{
		registry:   registry,
		id:         id,
		generation: reserveMutation(&s.mutationReservations, registry.pending, id, awaited),
	}
}

// retire reports completion or discard of this reservation. A pending newer
// reservation does not retire its live predecessors, since its discard can
// restore one; completion retires the whole predecessor chain.
func (mutation identityMutation[ID]) retire() bool {
	s := mutation.owner()
	if s == nil {
		return true
	}
	lane := s.lockMutation(string(mutation.id))
	defer s.unlockMutation(lane)
	return mutation.retiredLocked(s)
}

// retiredLocked is retire for a caller holding the identity lane.
func (mutation identityMutation[ID]) retiredLocked(s *Service) bool {
	return mutationRetired(&s.mutationReservations, mutation.registry.pending, mutation.id, mutation.generation)
}

// current checks a reservation without retiring it.
func (mutation identityMutation[ID]) current() bool {
	s := mutation.owner()
	if s == nil {
		return false
	}
	lane := s.lockMutation(string(mutation.id))
	defer s.unlockMutation(lane)
	return mutation.held(s)
}

// held is current for a caller holding the identity lane.
func (mutation identityMutation[ID]) held(s *Service) bool {
	return mutation.owner() == s && mutation.generation != 0 && mutation.registry.pending[mutation.id] == mutation.generation
}

// discard retires work that could not be prepared for application. It cannot
// erase a newer reservation for the same identity.
func (mutation identityMutation[ID]) discard() {
	s := mutation.owner()
	if s == nil {
		return
	}
	lane := s.lockMutation(string(mutation.id))
	defer s.unlockMutation(lane)
	mutation.discardLocked(s)
}

// discardLocked is discard for a caller holding the identity lane.
func (mutation identityMutation[ID]) discardLocked(s *Service) {
	discardMutation(&s.mutationReservations, mutation.registry.pending, mutation.id, mutation.generation)
}

// complete retires the reservations of its identity up to generation through.
// Caller holds nodeMutationMu.
func (mutation identityMutation[ID]) complete(s *Service, through uint64) {
	completeMutation(&s.mutationReservations, mutation.registry.pending, mutation.id, through)
}

// storedRead is what a refresh notes before it reads its node or relationship.
type storedRead struct {
	taken bool // the zero value stands for no read
	// through is the newest reservation: the read has the writes of all up to it.
	through uint64
	// installed and populations are the counts of the lane and of the service. While
	// they stay, nothing newer than the read is in the index.
	installed, populations uint64
}

func (mutation identityMutation[ID]) startRead() storedRead {
	s := mutation.owner()
	if s == nil {
		return storedRead{}
	}
	lane := s.mutationLane(string(mutation.id))
	s.nodeMutationMu.Lock()
	defer s.nodeMutationMu.Unlock()
	return storedRead{taken: true, through: mutation.registry.pending[mutation.id], installed: lane.installed, populations: s.populations.Load()}
}

// nodesPending reports whether the index has still to take in a write of a node.
func (s *Service) nodesPending() bool {
	s.nodeMutationMu.Lock()
	defer s.nodeMutationMu.Unlock()
	return len(s.nodeMutations.pending) > 0
}

// NodeMutation is an opaque reservation for a node's next index mutation.
// Keep the reservation with deferred work, including work already drained from
// a queue. It belongs only to the service that issued it.
type NodeMutation struct {
	mutation identityMutation[storage.NodeID]
}

// ReserveNodeMutation supersedes older work for this node. Reservation and
// application share one lock, so a newer reservation cannot slip between the
// generation check and the index write. No lock is retained by the caller.
//
// The reservation stands for a report of a write. When the index refuses what holds that
// write, the reservation is over and its refresh returns nil. A caller who needs the
// outcome uses RefreshNode or PublishNode.
func (s *Service) ReserveNodeMutation(nodeID storage.NodeID) NodeMutation {
	return s.reserveNode(nodeID, false)
}

func (s *Service) reserveNode(nodeID storage.NodeID, awaited bool) NodeMutation {
	lane := s.lockMutation(string(nodeID))
	defer s.unlockMutation(lane)
	s.noteChangeLocked(string(nodeID))
	return NodeMutation{mutation: reserveIdentityMutation(s, &s.nodeMutations, nodeID, awaited)}
}

// RefreshNode makes the node's index entries match storage: indexed while it
// is stored and visible, removed otherwise. Live writers and readers that find
// a node missing use it rather than IndexNode or RemoveNode, so none of them
// decides from a read that a newer write may already have outdated.
func (s *Service) RefreshNode(ctx context.Context, nodeID storage.NodeID) error {
	if s == nil || nodeID == "" {
		return nil
	}
	return s.RefreshNodeWithMutation(ctx, s.reserveNode(nodeID, true))
}

// PublishNode is RefreshNode for a caller others may wait for. Searches find
// the node's stored state when it returns. What it leaves to finish is the
// slow part, the graph links of the node's new vectors (hnsw_unlinked.go):
// until they are made, each search scores those vectors one by one. The caller
// runs finish once, on a goroutine nobody waits for:
//
//	finish, err := service.PublishNode(ctx, id)
//	// ... let the others go on ...
//	finish()
func (s *Service) PublishNode(ctx context.Context, nodeID storage.NodeID) (finish func(), err error) {
	if s == nil || nodeID == "" {
		return func() {}, nil
	}
	owed, err := s.refreshNodeOwing(ctx, s.reserveNode(nodeID, true))
	return func() { s.doGraphWork(owed) }, err
}

// RefreshNodeWithMutation applies a refresh reserved earlier, such as one
// queued for a storage event. Storage is read after the reservation: a write
// this read misses commits later and reserves a newer refresh of its own.
// When it returns without an error, the index has the write that the refresh was
// reserved for, or a newer state of the node (applyReservedIndexMutation); while a
// build runs, the build brings it in.
//
// The refresh installs the stored node entry by entry (installStored): an
// entry a budget or a dimension refuses is decided on its own, and the error
// reports the refusal. It returns nil when another refresh was refused with this
// write before (ReserveNodeMutation). A read that fails keeps the reservation for the
// retry owner; the node's entries lag until it lands.
func (s *Service) RefreshNodeWithMutation(ctx context.Context, mutation NodeMutation) error {
	owed, err := s.refreshNodeOwing(ctx, mutation)
	s.doGraphWork(owed)
	return err
}

// refreshNodeOwing is RefreshNodeWithMutation without the graph work it owes.
func (s *Service) refreshNodeOwing(ctx context.Context, mutation NodeMutation) (graphWork, error) {
	if mutation.mutation.owner() != s || mutation.mutation.retire() {
		return graphWork{}, nil
	}
	read := mutation.mutation.startRead()
	// A service still inferring its dimensions needs the first stored vector,
	// even when only text is currently enabled. A fixed-dimension text service
	// can consume the body and settled embedding metadata without those values.
	projected := !s.buildWrites.open.Load() && storage.SearchNodeProjectionSafe(s.engine)
	if projected && !s.VectorEnabled() && s.vectorDimensionsFixed.Load() {
		node, err := s.readNodeImage(ctx, mutation.mutation.id, refreshTextNodeImage)
		if err != nil {
			return s.nodeRefreshReadError(ctx, mutation, read, err)
		}
		owed, err := s.applyReservedNodeImage(ctx, node, mutation, read, installStoredText, nil)
		if !errors.Is(err, errRefreshNeedsVectors) {
			return owed, err
		}
		s.doGraphWork(owed) // Vector search was switched on meanwhile; a text install places no vector.
	}
	if projected && s.VectorEnabled() {
		if reader, ok := storage.SearchNodeReaderFor(s.engine); ok {
			node, chunks, err := reader.ReadSearchNode(ctx, mutation.mutation.id)
			queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, ""), node, err)
			if err != nil {
				return s.nodeRefreshReadError(ctx, mutation, read, err)
			}
			if owed, err := s.applyReservedNodeImage(ctx, node, mutation, read, installStored, &chunks); !errors.Is(err, errRefreshNeedsVectors) {
				return owed, err
			}
			// Rebuild intake needs an independently owned payload from this revision.
			node.ChunkEmbeddings = chunks.Copy()
			return s.applyReservedNodeIndex(ctx, node, mutation, read)
		}
	}
	read = mutation.mutation.startRead() // a read of its own, after an attempt that needed more
	node, err := s.readNodeImage(ctx, mutation.mutation.id, fullNodeImage)
	if err != nil {
		return s.nodeRefreshReadError(ctx, mutation, read, err)
	}
	return s.applyReservedNodeIndex(ctx, node, mutation, read)
}

func (s *Service) nodeRefreshReadError(ctx context.Context, mutation NodeMutation, read storedRead, err error) (graphWork, error) {
	if errors.Is(err, storage.ErrNotFound) {
		return s.applyReservedNodeRemoval(ctx, mutation, read)
	}
	s.retryRefresh(RefreshRetry{Node: mutation}, err)
	return graphWork{}, err
}

// entryRefused reports whether err is only the refusal of entries a stored
// node or relationship could not be given (an index memory budget, an
// embedding of other dimensions): the refresh installed everything else, so
// it is final, not a failure to retry.
func entryRefused(err error) bool {
	return errors.Is(err, ErrIndexMemoryBudgetExceeded) || errors.Is(err, ErrDimensionMismatch)
}

// OnlyRefused reports whether a refresh ended with nothing but refusals: the index has
// the rest of the node or relationship, and the same state would be refused again. That
// is an outcome, not a failure to retry.
func OnlyRefused(err error) bool { return err != nil && withoutRefusals(err) == nil }

// withoutRefusals is err without the entry refusals it reports.
func withoutRefusals(err error) error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var kept []error
		for _, part := range joined.Unwrap() {
			if part = withoutRefusals(part); part != nil {
				kept = append(kept, part)
			}
		}
		return errors.Join(kept...)
	}
	if entryRefused(err) {
		return nil
	}
	return err
}

// refreshAttempts bounds how often catch-up and population apply a refresh
// whose failure is transient (a read that failed) before reporting it.
const refreshAttempts = 3

// refreshUntilApplied applies refresh to id until it lands, is refused
// (final), or has failed refreshAttempts times; it returns the last outcome.
func refreshUntilApplied[ID ~string](ctx context.Context, refresh func(context.Context, ID) error, id ID) error {
	var err error
	for range refreshAttempts {
		if err = refresh(ctx, id); err == nil || entryRefused(err) {
			return err
		}
	}
	return err
}

// CatchUpPendingRefreshes applies now a refresh of every node and relationship
// that has one reserved and not yet applied, such as a write whose refresh is
// still waiting in the debounced event queue; each queued refresh, superseded,
// does nothing when it runs. A refresh whose read fails is retried a bounded
// number of times; it returns those that still failed. An entry a refresh
// refused is not a failure: the refresh installed everything else.
func (s *Service) CatchUpPendingRefreshes(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.nodeMutationMu.Lock()
	nodes := slices.Collect(maps.Keys(s.nodeMutations.pending))
	edges := slices.Collect(maps.Keys(s.edgeMutations.pending))
	s.nodeMutationMu.Unlock()
	return errors.Join(catchUp(ctx, "node", nodes, s.RefreshNode), catchUp(ctx, "relationship", edges, s.RefreshEdge))
}

// catchUp applies refresh to every identity of the kind in ids; an entry a
// refresh refused is not a failure.
func catchUp[ID ~string](ctx context.Context, kind string, ids []ID, refresh func(context.Context, ID) error) error {
	return eachFailure(kind, ids, func(id ID) error { return withoutRefusals(refreshUntilApplied(ctx, refresh, id)) })
}

// eachFailure applies apply to every identity of the kind (a node, a
// relationship) and joins the failures, each naming its identity.
func eachFailure[ID ~string](kind string, ids []ID, apply func(ID) error) error {
	var failures error
	for _, id := range ids {
		if err := apply(id); err != nil {
			failures = errors.Join(failures, fmt.Errorf("%s %s: %w", kind, id, err))
		}
	}
	return failures
}

// DiscardNodeMutation retires work that could not be prepared for application.
// It cannot erase a newer reservation for the same node.
func (s *Service) DiscardNodeMutation(mutation NodeMutation) {
	mutation.mutation.discard()
}

// EdgeMutation is NodeMutation for a relationship's vector and relationship
// search entries.
type EdgeMutation struct {
	mutation identityMutation[storage.EdgeID]
}

// ReserveEdgeMutation supersedes older work for this relationship. Generations
// come from the same counter and registry as node reservations. It stands for a report,
// as ReserveNodeMutation does; a caller who needs the outcome uses RefreshEdge.
func (s *Service) ReserveEdgeMutation(edgeID storage.EdgeID) EdgeMutation {
	return s.reserveEdge(edgeID, false)
}

func (s *Service) reserveEdge(edgeID storage.EdgeID, awaited bool) EdgeMutation {
	lane := s.lockMutation(string(edgeID))
	defer s.unlockMutation(lane)
	return EdgeMutation{mutation: reserveIdentityMutation(s, &s.edgeMutations, edgeID, awaited)}
}

// RefreshEdge makes the relationship's index entries match storage, as
// RefreshNode does for nodes; a deleted relationship leaves them.
func (s *Service) RefreshEdge(ctx context.Context, edgeID storage.EdgeID) error {
	if s == nil || edgeID == "" {
		return nil
	}
	return s.RefreshEdgeWithMutation(ctx, s.reserveEdge(edgeID, true))
}

// RefreshEdgeWithMutation applies a relationship refresh reserved earlier;
// storage is read after the reservation, and a refusal is told, as in
// RefreshNodeWithMutation.
func (s *Service) RefreshEdgeWithMutation(ctx context.Context, mutation EdgeMutation) error {
	if mutation.mutation.owner() != s || mutation.mutation.retire() {
		return nil
	}
	read := mutation.mutation.startRead()
	edge, err := s.readEdgeImage(ctx, mutation.mutation.id)
	if errors.Is(err, storage.ErrNotFound) {
		return s.applyReservedEdgeRemoval(ctx, mutation, read)
	}
	if err != nil {
		s.retryRefresh(RefreshRetry{Edge: mutation}, err)
		return err
	}
	return s.applyReservedEdgeIndex(ctx, edge, mutation, read)
}

// claimReservedIndexMutation is the build installer's shared node/relationship
// claim. Live writes queue behind the build, so completing this reservation and
// installing its write form the build's single ordered operation.
func claimReservedIndexMutation[ID ~string](mutation identityMutation[ID]) bool {
	s := mutation.owner()
	if s == nil || mutation.generation == 0 {
		return false
	}
	lane := s.lockMutation(string(mutation.id))
	defer s.unlockMutation(lane)
	if mutation.registry.pending[mutation.id] != mutation.generation {
		return false
	}
	mutation.complete(s, mutation.generation)
	return true
}

// applyReservedIndexMutation installs one node or relationship for a refresh while
// retaining the identity lane, and completes the reservations whose writes are in what
// it installs. The caller holds buildMu. When it returns without an error, the index
// has the write that made the caller refresh, or a newer state. It need not have
// everything that this refresh has read: what was written after the reservation has a
// report of its own.
//
// apply installs what was read, or, with again set, reads once more and installs that:
// another refresh of the lane, a build or a clear has changed the index since read was
// noted, and may have installed a newer state. While the lane is held nobody else
// refreshes or reserves (lockMutation), so this second read is the newest and has every
// reserved write. apply must not take the lane again: it calls nothing that reserves,
// applies a reservation or hands work to the owner of retries. The engine must not
// report a write from within a read either.
//
// Only a completed reservation has nothing left to do. A newer one that still waits is
// no reason to skip this one: storage reports the write of a caller too, and that
// report can come while the caller's refresh reads. Skipping it would answer the caller
// before anybody has installed the write.
func applyReservedIndexMutation[ID ~string](mutation identityMutation[ID], read storedRead, apply func(again bool) error) (err error) {
	s := mutation.owner()
	if s == nil || mutation.generation == 0 {
		return nil
	}
	lane := s.lockMutation(string(mutation.id))
	if mutation.retiredLocked(s) {
		s.unlockMutation(lane)
		return nil
	}
	again := !read.taken || lane.installed != read.installed || s.populations.Load() != read.populations
	through := read.through
	if again {
		through = mutation.registry.pending[mutation.id]
	}
	s.nodeMutationMu.Unlock()
	defer func() {
		s.nodeMutationMu.Lock()
		lane.installed++
		// A transient installation failure still belongs to its retry owner.
		// Budget/dimension refusals are final outcomes, not pending work, but another
		// caller who waits gets its own (refuseMutation).
		if err == nil {
			mutation.complete(s, max(mutation.generation, through))
		} else if withoutRefusals(err) == nil {
			refuseMutation(&s.mutationReservations, mutation.registry.pending, mutation.id, mutation.generation, max(mutation.generation, through))
		}
		s.unlockMutation(lane)
	}()
	return apply(again)
}

// installStoredNode reads a node and installs it as it is now, or takes it out when it
// is gone. The caller holds buildMu and the node's lane. readErr is an error of the
// read, which leaves the index as it was.
func (s *Service) installStoredNode(ctx context.Context, id storage.NodeID) (owed graphWork, readErr, err error) {
	node, readErr := s.readNodeImage(ctx, id, fullNodeImage)
	if errors.Is(readErr, storage.ErrNotFound) {
		return s.removeNodeOwing(id), nil, nil
	}
	if readErr != nil {
		return graphWork{}, readErr, readErr
	}
	owed, err = s.indexNodeOwing(ctx, node, nil, installStored, nil)
	return owed, nil, err
}

// installStoredEdge is installStoredNode for a relationship.
func (s *Service) installStoredEdge(ctx context.Context, id storage.EdgeID) (readErr, err error) {
	edge, readErr := s.readEdgeImage(ctx, id)
	if errors.Is(readErr, storage.ErrNotFound) {
		s.removeStoredEdgeOwned(id)
		return nil, nil
	}
	if readErr != nil {
		return readErr, readErr
	}
	return nil, s.installStoredEdgeOwned(edge)
}

// observedChunkImageLocked reconstructs a comparison-only image using the
// immutable vectors already indexed. Any uncertain coordinate requires the
// ordinary owned install. Caller holds indexMu throughout its use.
func (s *Service) observedChunkImageLocked(node *storage.Node, chunks storage.ChunkVectorObservation) *storage.Node {
	keys := s.nodeChunkVectors[string(node.ID)]
	if len(keys) != chunks.Len() {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.vectorFileStore != nil || s.vectorIndex == nil {
		return nil
	}
	image := *node
	image.ChunkEmbeddings = make([][]float32, len(keys))
	for i, key := range keys {
		value, ok := s.getVectorForCypherLocked(key)
		if !ok || !chunks.EqualRaw(i, value) {
			return nil
		}
		image.ChunkEmbeddings[i] = value
	}
	return &image
}
