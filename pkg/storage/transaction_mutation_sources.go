package storage

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// MutationReadNames names the parts of a node or relationship a mutation
// depends on. A nil *MutationReadNames stands for the whole entity. The value
// is immutable once recorded: entities one statement read share it.
type MutationReadNames struct {
	// Properties are the property keys whose values were read, sorted.
	Properties []string
	// Labels are the labels whose presence was read, sorted.
	Labels []string
	// AllLabels marks a read of the complete label set.
	AllLabels bool
}

// Union returns the names of both reads; either one's nil makes the whole
// entity the dependency.
func (names *MutationReadNames) Union(other *MutationReadNames) *MutationReadNames {
	if names == other || names == nil || other.Empty() {
		return names
	}
	if other == nil || names.Empty() {
		return other
	}
	covers := func(all, some []string) bool {
		return !slices.ContainsFunc(some, func(name string) bool { return !slices.Contains(all, name) })
	}
	if covers(names.Properties, other.Properties) && covers(names.Labels, other.Labels) && (names.AllLabels || !other.AllLabels) {
		return names
	}
	merge := func(left, right []string) []string {
		merged := append(slices.Clone(left), right...)
		slices.Sort(merged)
		return slices.Compact(merged)
	}
	return &MutationReadNames{
		Properties: merge(names.Properties, other.Properties),
		Labels:     merge(names.Labels, other.Labels),
		AllLabels:  names.AllLabels || other.AllLabels,
	}
}

// Empty reports that nothing but the entity's presence was read.
func (names *MutationReadNames) Empty() bool {
	return names != nil && len(names.Properties) == 0 && len(names.Labels) == 0 && !names.AllLabels
}

// overlaps reports whether a read of names takes in one of others.
func (names *MutationReadNames) overlaps(others *MutationReadNames) bool {
	if names.Empty() || others.Empty() {
		return false
	}
	if names == nil || others == nil {
		return true
	}
	shared := func(some, other []string) bool {
		return slices.ContainsFunc(some, func(name string) bool { return slices.Contains(other, name) })
	}
	return shared(names.Properties, others.Properties) || shared(names.Labels, others.Labels) || names.AllLabels && len(others.Labels) != 0
}

// mutationSourceImage is what the commit compares of a source.
type mutationSourceImage struct {
	properties map[string]any
	labels     []string
	// shape is a relationship's type and its ends. No update changes them:
	// another shape is a new relationship under the same ID.
	shape [3]string
}

func mutationSourceImageOf(node *Node, edge *Edge) mutationSourceImage {
	if edge != nil {
		return mutationSourceImage{properties: edge.Properties, shape: [3]string{edge.Type, string(edge.StartNode), string(edge.EndNode)}}
	}
	return mutationSourceImage{properties: node.Properties, labels: node.Labels}
}

// changed reports whether a named property or label differs between two images
// of one entity.
func (names *MutationReadNames) changed(before, now mutationSourceImage) bool {
	if before.shape != now.shape {
		return true
	}
	for _, key := range names.Properties {
		if !reflect.DeepEqual(before.properties[key], now.properties[key]) {
			return true
		}
	}
	if names.AllLabels && len(before.labels) != len(now.labels) {
		return true
	}
	named := names.Labels
	if names.AllLabels {
		named = before.labels
	}
	for _, label := range named {
		if slices.Contains(before.labels, label) != slices.Contains(now.labels, label) {
			return true
		}
	}
	return false
}

// differences names what differs between two images of one entity, of which
// now holds properties only (nil for all): nil when it is another entity under
// the same ID.
func (before mutationSourceImage) differences(now mutationSourceImage, properties []string) *MutationReadNames {
	if before.shape != now.shape {
		return nil
	}
	differing := &MutationReadNames{}
	compare := func(key string) {
		if !reflect.DeepEqual(before.properties[key], now.properties[key]) {
			differing.Properties = append(differing.Properties, key)
		}
	}
	if properties != nil {
		for _, key := range properties {
			compare(key)
		}
	} else {
		for key := range now.properties {
			compare(key)
		}
		for key := range before.properties {
			if _, compared := now.properties[key]; !compared {
				compare(key)
			}
		}
	}
	for _, sides := range [2][2][]string{{before.labels, now.labels}, {now.labels, before.labels}} {
		for _, label := range sides[0] {
			if !slices.Contains(sides[1], label) {
				differing.Labels = append(differing.Labels, label)
			}
		}
	}
	slices.Sort(differing.Properties)
	slices.Sort(differing.Labels)
	return differing
}

// MutationReadScope is what a part of a statement that writes reads of the nodes
// and relationships it is handed. Its owner makes one for the part and carries it
// in the context of the part's reads (WithMutationReadScope).
type MutationReadScope struct {
	// Names are the properties and labels that the statement reads of them until
	// it has written for the last time, nil for the whole entity.
	Names *MutationReadNames
	// After marks a part that runs after the last write: nothing rests on it.
	After bool
	// Candidates marks a part that names everything it takes: what is not bound when
	// DropMutationCandidates is called was turned away.
	Candidates bool
	// Weighs marks one of them for which that is not certain, or whose answer rests
	// on what its condition turned away, too: COUNT { MATCH (n) WHERE n.x = 1 }. Only
	// a candidate that is no match of its pattern (RejectMutationCandidate) is dropped
	// then.
	Weighs bool
	// Name is the name of a row that this is the scope of, or empty.
	Name string
	// Of is the owner's.
	Of any
}

type mutationReadScopeKey struct{}

// WithMutationReadScope is ctx for the reads of one part of a statement.
func WithMutationReadScope(ctx context.Context, scope *MutationReadScope) context.Context {
	return context.WithValue(ctx, mutationReadScopeKey{}, scope)
}

// MutationReadScopeOf is the scope of the reads of ctx, or nil.
func MutationReadScopeOf(ctx context.Context) *MutationReadScope {
	scope, _ := ctx.Value(mutationReadScopeKey{}).(*MutationReadScope)
	return scope
}

// mutationReadOfUnknown is the scope of a read whose context has none.
var mutationReadOfUnknown = &MutationReadScope{}

// MutationSourceRecorder is the capability of a transactional storage view to
// make a statement's writes depend on what it reads (N152-1039 / N152-1062).
//
// Between BeginMutationReads and its end every node and relationship that a read
// hands out is a dependency of the commit, whoever asked for it: the conflict
// owner rejects the commit with the retryable ErrConflict when a peer has deleted
// it, or changed what the scope of the read names, since the transaction's
// snapshot. A read without a scope counts for the whole entity. What the
// transaction has written or locked before the read cannot change and is none.
//
// Nobody has to say anything for that. A caller that knows more about one
// hand-out can only take back from it, and what it says of one does not touch
// another hand-out of the same entity:
//
//   - BindMutationRead: the image is what a row holds under a name. It counts for
//     what the statement reads through that name instead of all that its reader's
//     scope names. With reader, only what was handed out for that scope is bound.
//   - TakeMutationCandidate: the image was found by a search. It counts for scope
//     now, and not for that of the search.
//   - DropMutationCandidates: what was handed out for a scope with Candidates and
//     is neither bound nor taken was turned away.
//   - DropMutationRead: the row that holds the image was turned away. It has no
//     effect for an image that KeepMutationRead was called for, which is one of a
//     row that was taken, and that undoes it.
//   - SettleMutationRead: what the entity was read for until now is decided. That
//     is so when the transaction has locked it for a write and reads it again, and
//     when a MERGE has found it. That part is compared at once, and only what
//     remains counts until the commit. image now holds what the lock found, and read
//     is its hand-out, or nil; alone tells that a row holds no other image of the
//     entity.
//
// What the transaction keeps for this until it ends is a part of
// StagedMemoryBytes; charge, unless nil, is told of every byte as it is added.
type MutationSourceRecorder interface {
	BeginMutationReads(charge func(bytes int64)) (end func(ctx context.Context) error)
	BindMutationRead(node *Node, edge *Edge, scope, reader *MutationReadScope)
	TakeMutationCandidate(node *Node, edge *Edge, scope *MutationReadScope)
	RejectMutationCandidate(node *Node, edge *Edge, rejected bool)
	DropMutationCandidates(scope *MutationReadScope)
	DropMutationRead(read *MutationRead)
	KeepMutationRead(read *MutationRead)
	SettleMutationRead(ctx context.Context, node NodeID, edge EdgeID, read *MutationRead, image any, split func(scopes []*MutationReadScope, alone bool) MutationReadSplit) error
}

// MutationReadSplit divides what is read of an entity at the point where it is
// settled.
type MutationReadSplit struct {
	// Decided is what was read before that point, nil for the whole entity.
	Decided *MutationReadNames
	// Remains tells that Later, nil for the whole entity, counts until the commit.
	Remains bool
	Later   *MutationReadNames
}

var _ MutationSourceRecorder = (*BadgerTransaction)(nil)

// mutationSourceKey identifies the entity whose snapshot image a mutation
// value expression observed. The key holds identity only, never a copied
// entity payload.
type mutationSourceKey struct {
	kind bufferedEntityKind
	id   string
}

// mutationSourceDependencies are the entities a transaction's mutations
// depend on. They are validated by the same conflict and publication owner as
// the transaction's writes.
type mutationSourceDependencies struct {
	entries map[mutationSourceKey]mutationSource
	// tracking is set while a statement that writes reads (BeginMutationReads).
	tracking bool
	// handed are the entities that the reads of this statement have handed out.
	handed map[mutationSourceKey]handedOut
	// candidates are the open hand-outs for each scope with Candidates.
	candidates map[*MutationReadScope][]*MutationRead
	// reader and scope are the context of the last read and its scope.
	reader context.Context
	scope  *MutationReadScope
	// delivered names what its reads handed out with another value than the
	// snapshot's, of the few entities that have a commit after the snapshot.
	delivered map[mutationSourceKey]*MutationReadNames
	// written is what the transaction had written when the statement began.
	written int
	// charge is told of every byte that these grow by.
	charge func(bytes int64)
}

// handedOut is how often an entity was handed out for a scope and not taken back.
// more has the other scopes it was handed out for, rarely any. images are the
// hand-outs themselves: one can count for several scopes.
type handedOut struct {
	scope  *MutationReadScope
	count  int
	images int
	more   []handedOut
}

// scopes visits every scope that an entity was handed out for.
func (handed handedOut) scopes(visit func(scope *MutationReadScope)) {
	if handed.count > 0 {
		visit(handed.scope)
	}
	for _, other := range handed.more {
		other.scopes(visit)
	}
}

// add counts one more or one less hand-out for scope.
func (handed *handedOut) add(scope *MutationReadScope, change int) {
	switch {
	case handed.scope == scope:
		handed.count = max(handed.count+change, 0)
		return
	case handed.count == 0 && change > 0:
		handed.scope, handed.count = scope, change
		return
	}
	for index := range handed.more {
		if handed.more[index].scope == scope {
			handed.more[index].count = max(handed.more[index].count+change, 0)
			return
		}
	}
	if change > 0 {
		handed.more = append(handed.more, handedOut{scope: scope, count: change})
	}
}

// handedOutBytes estimates what the entry of an entity retains.
func handedOutBytes(key mutationSourceKey) int64 {
	return int64(unsafe.Sizeof(key)) + int64(unsafe.Sizeof(handedOut{})) + 16 + int64(len(key.id))
}

// deliveredEntryBytes estimates what one entry of delivered retains.
func deliveredEntryBytes(key mutationSourceKey, names *MutationReadNames) int64 {
	bytes := int64(unsafe.Sizeof(key)) + int64(unsafe.Sizeof(names)) + 16 + int64(len(key.id))
	if names != nil {
		bytes += int64(unsafe.Sizeof(*names))
		for _, list := range [2][]string{names.Properties, names.Labels} {
			for _, name := range list {
				bytes += int64(unsafe.Sizeof(name)) + int64(len(name))
			}
		}
	}
	return bytes
}

// mutationSource is one dependency: the names read of the entity and the
// cached origin of its first staged operation. It never holds an entity image.
type mutationSource struct {
	reads  *MutationReadNames
	origin mutationSourceOrigin
}

// mutationSourceOrigin caches the first staged operation on a source. The
// dependency map owns this identity-only state; classifying a large create
// batch never builds a second map or rescans the batch for each source.
type mutationSourceOrigin uint8

const (
	mutationSourceUnknown mutationSourceOrigin = iota
	mutationSourceCreated
	mutationSourceExternal
)

// BeginMutationReads makes every node and relationship that a read hands out a
// dependency of the commit, until end is called. A call within another one
// changes nothing.
func (tx *BadgerTransaction) BeginMutationReads(charge func(bytes int64)) (end func(ctx context.Context) error) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if tx.mutationSources.tracking {
		return func(context.Context) error { return nil }
	}
	tx.mutationSources.tracking, tx.mutationSources.charge = true, charge
	tx.mutationSources.written = tx.writtenLocked()
	return tx.endMutationReads
}

// MutationReadsTracked reports whether a statement that writes runs. What it counts
// has to be read then, not taken from a counter.
func (tx *BadgerTransaction) MutationReadsTracked() bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.mutationSources.tracking
}

// writtenLocked grows with every write and every write lock of the transaction.
func (tx *BadgerTransaction) writtenLocked() int {
	return len(tx.operations) + len(tx.entityLocks.held) + len(tx.edgeCreateNoOps)
}

// endMutationReads adds what the statement was handed to the dependencies of the
// transaction, unless it has written nothing. What the transaction has locked
// meanwhile is compared at once: no peer changes it any more.
func (tx *BadgerTransaction) endMutationReads(ctx context.Context) error {
	if hook := mutationSourceHook.Load(); hook != nil {
		(*hook)()
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	sources := &tx.mutationSources
	handed := sources.handed
	sources.tracking, sources.charge, sources.handed, sources.candidates, sources.reader, sources.scope = false, nil, nil, nil, nil, nil
	if tx.Status != TxStatusActive || tx.writtenLocked() == sources.written {
		return nil
	}
	for key, entry := range handed {
		var reads *MutationReadNames
		found := false
		entry.scopes(func(scope *MutationReadScope) {
			if !found {
				reads, found = scope.Names, true
			} else {
				reads = reads.Union(scope.Names)
			}
		})
		if found {
			if err := tx.recordMutationReadLocked(ctx, key, reads); err != nil {
				return err
			}
		}
	}
	return nil
}

// MutationRead is one hand-out of an image, shared by the copies made of it.
type MutationRead struct {
	key mutationSourceKey
	// scope is what it was read for, and bound are those of the names that rows
	// hold it under.
	scope *MutationReadScope
	bound []*MutationReadScope
	state mutationReadState
	kept  bool
	// image is what a row held first, and copied tells that one held a copy of it.
	image  any
	copied bool
	// rejected: it is no match of the pattern that it was looked at for last.
	rejected bool
}

type mutationReadState uint8

const (
	readOpen mutationReadState = iota
	readBound
	readDropped
)

// MutationReadOf is the hand-out of an image, nil without any.
func MutationReadOf(node *Node, edge *Edge) *MutationRead {
	if node != nil {
		return node.handed
	}
	if edge != nil {
		return edge.handed
	}
	return nil
}

// count counts one more or one less of all that a hand-out counts for.
func (handed *MutationRead) count(sources *mutationSourceDependencies, change int) {
	if len(handed.bound) == 0 {
		sources.countHandOut(handed.key, handed.scope, change)
	}
	for _, scope := range handed.bound {
		sources.countHandOut(handed.key, scope, change)
	}
	if entry, found := sources.handed[handed.key]; found {
		entry.images += change
		sources.handed[handed.key] = entry
	}
}

// BindMutationRead makes the hand-out of an image count for scope.
func (tx *BadgerTransaction) BindMutationRead(node *Node, edge *Edge, scope, reader *MutationReadScope) {
	handed := MutationReadOf(node, edge)
	if handed == nil {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if !tx.mutationSources.tracking {
		return
	}
	image := any(node)
	if node == nil {
		image = edge
	}
	if handed.image == nil {
		handed.image = image
	}
	handed.copied = handed.copied || handed.image != image
	if reader != nil && handed.scope != reader || handed.state == readBound && slices.ContainsFunc(handed.bound, func(known *MutationReadScope) bool { return known.Name == scope.Name }) {
		return
	}
	before := *handed
	handed.state = readBound
	if !slices.Contains(handed.bound, scope) {
		handed.bound = append(handed.bound, scope)
	}
	handed.count(&tx.mutationSources, 1)
	if before.state != readDropped {
		before.count(&tx.mutationSources, -1)
	}
}

// TakeMutationCandidate makes an open hand-out count for scope.
func (tx *BadgerTransaction) TakeMutationCandidate(node *Node, edge *Edge, scope *MutationReadScope) {
	if handed := MutationReadOf(node, edge); handed != nil {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		if handed.state == readOpen && handed.scope != scope && tx.mutationSources.tracking {
			handed.count(&tx.mutationSources, -1)
			handed.scope = scope
			handed.count(&tx.mutationSources, 1)
		}
	}
}

// RejectMutationCandidate notes whether an image is a match of a pattern.
func (tx *BadgerTransaction) RejectMutationCandidate(node *Node, edge *Edge, rejected bool) {
	if handed := MutationReadOf(node, edge); handed != nil {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		handed.rejected = rejected
	}
}

// DropMutationCandidates takes back what was handed out for scope and is open.
func (tx *BadgerTransaction) DropMutationCandidates(scope *MutationReadScope) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	candidates := tx.mutationSources.candidates[scope]
	for index, handed := range candidates {
		if handed.state == readOpen && handed.scope == scope && (handed.rejected || !scope.Weighs) {
			handed.count(&tx.mutationSources, -1)
			handed.state = readDropped
		}
		candidates[index] = nil
	}
	if candidates != nil {
		tx.mutationSources.candidates[scope] = candidates[:0]
	}
}

// DropMutationRead takes back a bound hand-out, unless it is kept.
func (tx *BadgerTransaction) DropMutationRead(read *MutationRead) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if read.state == readBound && !read.kept && tx.mutationSources.tracking {
		read.count(&tx.mutationSources, -1)
		read.state = readDropped
	}
}

// KeepMutationRead makes a bound hand-out stay, also one that was taken back.
func (tx *BadgerTransaction) KeepMutationRead(read *MutationRead) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if read.state == readDropped && len(read.bound) != 0 && tx.mutationSources.tracking {
		read.count(&tx.mutationSources, 1)
		read.state = readBound
	}
	read.kept = true
}

// countHandOut counts one more or one less hand-out of key for scope.
func (sources *mutationSourceDependencies) countHandOut(key mutationSourceKey, scope *MutationReadScope, change int) {
	entry, found := sources.handed[key]
	if !found && change < 0 {
		return
	}
	entry.add(scope, change)
	if entry.count == 0 && len(entry.more) == 0 {
		delete(sources.handed, key)
		return
	}
	if sources.handed == nil {
		sources.handed = make(map[mutationSourceKey]handedOut)
	}
	sources.handed[key] = entry
	if !found && sources.charge != nil {
		sources.charge(handedOutBytes(key))
	}
}

// SettleMutationRead splits what the statement was handed of an entity.
func (tx *BadgerTransaction) SettleMutationRead(ctx context.Context, node NodeID, edge EdgeID, read *MutationRead, image any, split func(scopes []*MutationReadScope, alone bool) MutationReadSplit) error {
	key := mutationSourceKey{kind: bufferedNodeEntity, id: string(node)}
	if edge != "" {
		key = mutationSourceKey{kind: bufferedEdgeEntity, id: string(edge)}
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	entry, found := tx.mutationSources.handed[key]
	if !found {
		return nil
	}
	var scopes []*MutationReadScope
	entry.scopes(func(scope *MutationReadScope) { scopes = append(scopes, scope) })
	if len(scopes) == 0 {
		return nil
	}
	part := split(scopes, entry.images == 1 && read != nil && read.key == key && read.state != readDropped && !read.copied && (read.image == nil || read.image == image))
	moved, err := tx.handedOutMovedLocked(ctx, key, part.Decided)
	if err != nil {
		return err
	}
	switch {
	case moved:
		// That the statement writes nothing can rest on it as well (MERGE).
		return tx.recordMutationReadLocked(ctx, key, nil)
	case part.Remains:
		tx.mutationSources.handed[key] = handedOut{scope: &MutationReadScope{Names: part.Later}, count: 1, images: 1}
	default:
		delete(tx.mutationSources.handed, key)
	}
	return nil
}

// handedOutMovedLocked reports whether what reads names of a source that was
// handed out has changed since the snapshot. One that the snapshot did not show was
// read as last committed: it has not while it is there.
func (tx *BadgerTransaction) handedOutMovedLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames) (bool, error) {
	if tx.namespaceSnapshotCurrentLocked() {
		return false, nil
	}
	if after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key); tx.engine.writeBehind == nil && (err != nil || !after) {
		return false, err
	}
	if _, err := tx.mutationSourceAtBeginLocked(ctx, key); errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotVisibleAtSnapshot) {
		reads = &MutationReadNames{}
	}
	return tx.mutationReadChangedLocked(ctx, key, reads)
}

// noteDeliveredLocked is the one place that every node and relationship passes
// which a transaction read hands out: it makes it a dependency of the commit
// while a statement that writes runs. Of one read as last committed it also notes
// what is not as it was at the snapshot. properties are those the image holds, nil
// for all; current marks a read of the current state that the transaction's own
// state does not show.
func (tx *BadgerTransaction) noteDeliveredLocked(ctx context.Context, value any, properties []string, current bool) {
	sources := &tx.mutationSources
	if !sources.tracking {
		return
	}
	var key mutationSourceKey
	var image mutationSourceImage
	var handed **MutationRead
	switch entity := value.(type) {
	case *Node:
		// A pending or locked entity's image is not a peer's to change.
		if entity == nil {
			return
		}
		if entity.handed = nil; entity.IsWriteOwnedReadOrigin() {
			return
		}
		key, image, handed = mutationSourceKey{kind: bufferedNodeEntity, id: string(entity.ID)}, mutationSourceImageOf(entity, nil), &entity.handed
	case *Edge:
		if entity == nil {
			return
		}
		if entity.handed = nil; entity.IsWriteOwnedReadOrigin() {
			return
		}
		key, image, handed = mutationSourceKey{kind: bufferedEdgeEntity, id: string(entity.ID)}, mutationSourceImageOf(nil, entity), &entity.handed
	}
	if sources.reader != ctx {
		scope := MutationReadScopeOf(ctx)
		if scope == nil {
			scope = mutationReadOfUnknown
		}
		sources.reader, sources.scope = ctx, scope
	}
	if sources.scope.After {
		return
	}
	*handed = &MutationRead{key: key, scope: sources.scope}
	(*handed).count(sources, 1)
	if sources.scope.Candidates {
		if sources.candidates == nil {
			sources.candidates = make(map[*MutationReadScope][]*MutationRead)
		}
		sources.candidates[sources.scope] = append(sources.candidates[sources.scope], *handed)
	}
	if !current && !tx.reachedMutationSourceLocked(key) || tx.namespaceSnapshotCurrentLocked() {
		return
	}
	if !tx.engine.writeBehind.holdsEntity(key) {
		if after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key); err == nil && !after {
			return
		}
	}
	// Without an image at the snapshot nothing tells later what was read here:
	// the entity as a whole is noted.
	var differing *MutationReadNames
	if before, err := tx.mutationSourceAtBeginLocked(ctx, key); err == nil {
		differing = before.differences(image, properties)
	}
	if differing.Empty() {
		return
	}
	grown := int64(0)
	if noted, found := tx.mutationSources.delivered[key]; found {
		differing = noted.Union(differing)
		if differing == noted {
			return
		}
		grown = -deliveredEntryBytes(key, noted)
	}
	if tx.mutationSources.delivered == nil {
		tx.mutationSources.delivered = make(map[mutationSourceKey]*MutationReadNames)
	}
	tx.mutationSources.delivered[key] = differing
	if charge := tx.mutationSources.charge; charge != nil {
		charge(grown + deliveredEntryBytes(key, differing))
	}
}

// deliveredOtherLocked reports whether a read handed out a named part of a
// source with another value than at the snapshot.
func (tx *BadgerTransaction) deliveredOtherLocked(key mutationSourceKey, reads *MutationReadNames) bool {
	noted, found := tx.mutationSources.delivered[key]
	return found && reads.overlaps(noted)
}

// recordMutationReadLocked makes what reads names of a source, nil for all of it,
// a dependency of the commit.
func (tx *BadgerTransaction) recordMutationReadLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if key.kind == bufferedNodeEntity && tx.pendingCreateNodeOperationIndexLocked(NodeID(key.id)) >= 0 {
		// The transaction's own new node has no committed value to depend on.
		return nil
	}
	// The transaction may also have staged a write to this entity. That does
	// not prove the mutation used its own write or the latest committed
	// image: what was read before the write still carries the snapshot value.
	// Keep the dependency; validation excludes entities this transaction created.
	source, recorded := tx.mutationSources.entries[key]
	previous := source.reads
	if recorded {
		reads = previous.Union(reads)
	}
	if tx.entityLocks.find(entityWriteLockKey(key.kind, key.id)) != nil {
		// No peer changes it any more: what has not moved by now never does.
		moved, err := tx.mutationSourceConflictsLocked(ctx, key, reads)
		if err != nil {
			return err
		}
		if !moved {
			return nil
		}
		reads = nil
	}
	if recorded && reads == previous {
		return nil
	}
	if tx.mutationSources.entries == nil {
		tx.mutationSources.entries = make(map[mutationSourceKey]mutationSource, 4)
	}
	source.reads = reads
	tx.mutationSources.entries[key] = source
	return nil
}

// mutationSourceConflict reports the transient conflict of a stale or deleted
// mutation source observation.
func (tx *BadgerTransaction) mutationSourceConflict(key mutationSourceKey) error {
	if key.kind == bufferedEdgeEntity {
		return localizedError(localization.StorageTransactionEdgeChanged(key.id), ErrConflict)
	}
	return localizedError(localization.StorageTransactionNodeChanged(key.id), ErrConflict)
}

// mutationSourceOperation projects only body identities changed by an
// operation, without allocating a publication-key set or including unchanged
// relationship endpoints. Origin classification and buffered conflict checks
// use this same projection.
func mutationSourceOperation(op *Operation) (mutationSourceKey, []EdgeID) {
	switch op.Type {
	case OpCreateNode, OpUpdateNode, OpDeleteNode, OpUpdateEmbedding:
		return mutationSourceKey{kind: bufferedNodeEntity, id: string(op.NodeID)}, op.DeletedEdgeIDs
	case OpCreateEdge, OpUpdateEdge, OpDeleteEdge:
		return mutationSourceKey{kind: bufferedEdgeEntity, id: string(op.EdgeID)}, nil
	}
	return mutationSourceKey{}, nil
}

// classifyMutationSourceOriginsLocked visits staged operation headers once.
// Only a requested source's first operation decides its origin: delete then
// recreate still has an external predecessor, while create then delete does
// not invent one. Existing classified entries never change their first origin.
func (tx *BadgerTransaction) classifyMutationSourceOriginsLocked() {
	sources := tx.mutationSources.entries
	mark := func(key mutationSourceKey, created bool) {
		source, requested := sources[key]
		if !requested || source.origin != mutationSourceUnknown {
			return
		}
		source.origin = mutationSourceExternal
		if created {
			source.origin = mutationSourceCreated
		}
		sources[key] = source
	}
	for i := range tx.operations {
		op := &tx.operations[i]
		key, deleted := mutationSourceOperation(op)
		mark(key, op.Type == OpCreateNode || op.Type == OpCreateEdge)
		for _, id := range deleted {
			mark(mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)}, false)
		}
	}
}

// mutationSourceExistedAtBeginLocked reports whether the transaction's BEGIN
// cut already acknowledged a buffered commit of the source. An absent persisted
// head for such a source is the pre-BEGIN buffered state, not a deletion.
func (tx *BadgerTransaction) mutationSourceExistedAtBeginLocked(key mutationSourceKey) (bool, error) {
	if tx.beginPresence == nil {
		return false, nil
	}
	_, present, err := tx.beginPresence.readBufferedBeginPresence(key.kind, key.id)
	if err != nil {
		return false, err
	}
	return present, nil
}

// bufferedMutationSourceConflictLocked rejects a commit when a write-behind
// peer changed what the mutation read of a source in a commit acknowledged
// after this transaction's BEGIN cut that has not reached the persisted MVCC
// head yet.
func (tx *BadgerTransaction) bufferedMutationSourceConflictLocked(ctx context.Context, sources map[mutationSourceKey]mutationSource) error {
	if len(sources) == 0 || tx.engine == nil || tx.engine.writeBehind == nil {
		return nil
	}
	w := tx.engine.writeBehind
	if w.readEpoch.Load()&1 == 0 {
		return nil
	}
	touched := make(map[mutationSourceKey]struct{})
	touch := func(key mutationSourceKey) {
		if _, ok := sources[key]; ok {
			touched[key] = struct{}{}
		}
	}
	err := w.commitsAfterBegin(ctx, tx.beginPresence, func(ctx context.Context, _ MVCCVersion, ops []Operation) (bool, error) {
		for i := range ops {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			op := &ops[i]
			key, deleted := mutationSourceOperation(op)
			touch(key)
			for _, id := range deleted {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				touch(mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)})
			}
		}
		return true, nil
	})
	if err != nil {
		return &CommitFailureError{Cause: err}
	}
	for key := range touched {
		changed, err := tx.mutationReadChangedLocked(ctx, key, sources[key].reads)
		if err != nil {
			return &CommitFailureError{Cause: err}
		}
		if changed {
			return tx.mutationSourceConflict(key)
		}
	}
	return nil
}

// mutationSourceAtBeginLocked reads a source as the transaction's BEGIN cut
// held it: a write-behind commit the cut had acknowledged but not persisted, or
// the pinned snapshot. This is no read of the client's: a MERGE can still move the
// snapshot of a transaction that has read nothing of it (observedLocked).
func (tx *BadgerTransaction) mutationSourceAtBeginLocked(ctx context.Context, key mutationSourceKey) (mutationSourceImage, error) {
	defer func(observed bool) { tx.observed = observed }(tx.observed)
	buffered, err := tx.beginPresence.readBufferedBeginState(key.kind, key.id)
	if err != nil {
		return mutationSourceImage{}, err
	}
	edge, node := buffered.edge, buffered.node
	switch {
	case buffered.deleted:
		return mutationSourceImage{}, ErrNotFound
	case buffered.found:
	case key.kind == bufferedEdgeEntity:
		edge, err = readEntityAtWithView(ctx, tx.engine, EdgeID(key.id), tx.readTS, mvccEntityRead{visibility: storedRead}, tx.withSnapshotViewLocked, (*BadgerEngine).getEdgeAtInTxn)
	default:
		node, err = tx.readCommittedNodeAtSnapshotLocked(ctx, NodeID(key.id), false, storedRead)
	}
	if err != nil {
		return mutationSourceImage{}, err
	}
	return mutationSourceImageOf(node, edge), nil
}

// mutationReadChangedLocked decides whether a peer's later commit of a source
// changed what the mutation read: a property or label it names has another
// value than at the transaction's snapshot, or had one when it was read, or the
// entity is gone. The caller
// found a commit of the source published after the snapshot, and reads both
// images under the authority it found that commit under. A source without names
// is compared as a whole.
func (tx *BadgerTransaction) mutationReadChangedLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames) (bool, error) {
	if reads == nil || tx.deliveredOtherLocked(key, reads) {
		return true, nil
	}
	before, err := tx.mutationSourceAtBeginLocked(ctx, key)
	// The snapshot may not hold it: a mutation can then only have read it as
	// last committed. Its write lock keeps that image current, and an entity
	// read for its presence is unchanged while it is there.
	fresh := errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotVisibleAtSnapshot)
	if err != nil && !fresh {
		return false, err
	}
	if fresh && !reads.Empty() {
		return !tx.readsLatestLocked(key.kind, key.id), nil
	}
	var node *Node
	var edge *Edge
	if key.kind == bufferedEdgeEntity {
		edge, err = tx.engine.getEdge(ctx, EdgeID(key.id), storedRead)
	} else {
		projection := append(make([]string, 0, len(reads.Properties)), reads.Properties...)
		node, err = tx.engine.getNodeProjected(ctx, NodeID(key.id), projection, storedRead)
	}
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	if err != nil || fresh {
		return false, err
	}
	return reads.changed(before, mutationSourceImageOf(node, edge)), nil
}

// reachedMutationSourceLocked reports whether the transaction reads a source
// as last committed without holding it: any source of a write-behind store,
// and otherwise the other end, or the relationship, of a node whose current
// relationships it read.
func (tx *BadgerTransaction) reachedMutationSourceLocked(key mutationSourceKey) bool {
	if tx.readsLatestLocked(key.kind, key.id) {
		return false
	}
	if tx.engine.writeBehind != nil {
		return true
	}
	if key.kind == bufferedEdgeEntity {
		return tx.readsEdgeLastCommittedLocked(EdgeID(key.id))
	}
	return tx.readsNodeLastCommittedLocked(NodeID(key.id))
}

// mutationSourceConflictsLocked reports whether a peer's commit since the
// snapshot has changed what the mutation read of a source, as of now.
func (tx *BadgerTransaction) mutationSourceConflictsLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames) (bool, error) {
	if tx.namespaceSnapshotCurrentLocked() {
		return false, nil
	}
	if tx.engine.writeBehind != nil {
		// The peer's commit can still be buffered, without a persisted head.
		return tx.mutationReadChangedLocked(ctx, key, reads)
	}
	after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key)
	if err != nil || !after {
		return false, err
	}
	return tx.mutationReadChangedLocked(ctx, key, reads)
}

// mutationSourceHeadAfterSnapshotLocked reports whether the persisted head of a
// source is a commit after the snapshot, or there is none: a deleted entity, or
// the transaction's own new relationship.
func (tx *BadgerTransaction) mutationSourceHeadAfterSnapshotLocked(ctx context.Context, key mutationSourceKey) (bool, error) {
	var head MVCCHead
	var err error
	if key.kind == bufferedEdgeEntity {
		head, err = tx.engine.GetEdgeCurrentHead(ctx, EdgeID(key.id))
	} else {
		head, err = tx.engine.GetNodeCurrentHead(ctx, NodeID(key.id))
	}
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return tx.snapshotHeadConflict(key.kind, key.id, head.Version)
}

// validateMutationReadSourcesLocked rejects a commit whose mutation depends on
// an entity a peer deleted, or whose named properties or labels a peer
// changed, after this transaction's snapshot. It runs inside the existing
// snapshot-isolation validation owner, under the publication authority the
// commit acquired for those sources.
func (tx *BadgerTransaction) validateMutationReadSourcesLocked(ctx context.Context) error {
	sources := tx.mutationSources.entries
	if len(sources) == 0 || tx.namespaceSnapshotCurrentLocked() {
		// No commit of the namespace followed the snapshot: every source is
		// what the transaction read.
		return nil
	}
	originsChecked := false
	for key := range sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		var head MVCCHead
		var err error
		if key.kind == bufferedEdgeEntity {
			head, err = tx.engine.GetEdgeCurrentHead(ctx, EdgeID(key.id))
		} else {
			head, err = tx.engine.GetNodeCurrentHead(ctx, NodeID(key.id))
		}
		if errors.Is(err, ErrNotFound) {
			// An entity this transaction created before any delete has no
			// external predecessor. Any other recorded source existed when
			// the statement observed it; an absent head now is a peer
			// deletion (possibly already reclaimed), not an absent
			// observation, so the stale derived write must fail retryably.
			// Only a source whose buffered commit preceded this
			// transaction's BEGIN is an expected absence.
			if sources[key].origin == mutationSourceUnknown && !originsChecked {
				tx.classifyMutationSourceOriginsLocked()
				originsChecked = true
			}
			if sources[key].origin == mutationSourceCreated {
				continue
			}
			existedAtBegin, beginErr := tx.mutationSourceExistedAtBeginLocked(key)
			if beginErr != nil {
				return &CommitFailureError{Cause: beginErr}
			}
			if !existedAtBegin {
				return tx.mutationSourceConflict(key)
			}
			continue
		}
		if err != nil {
			return &CommitFailureError{Cause: err}
		}
		conflict, err := tx.snapshotHeadConflict(key.kind, key.id, head.Version)
		if err == nil && conflict {
			conflict, err = tx.mutationReadChangedLocked(ctx, key, sources[key].reads)
		}
		if err != nil {
			return &CommitFailureError{Cause: err}
		}
		if conflict {
			return tx.mutationSourceConflict(key)
		}
	}
	return tx.bufferedMutationSourceConflictLocked(ctx, sources)
}

// appendMutationSourceAuthorityLocked adds the identity authority of every
// mutation source to footprint. The commit holds it from validation through
// publication, so no peer can publish a change to an observed source between
// the conflict check and the commit becoming visible. Sources are shared
// identity readers: concurrent transactions observing one source retain their
// authority together while a peer writer of that source is excluded. Written
// entities keep their exclusive identity authority in the main footprint.
func (tx *BadgerTransaction) appendMutationSourceAuthorityLocked(footprint *entityAuthorityFootprint) {
	if len(tx.mutationSources.entries) == 0 {
		return
	}
	for key := range tx.mutationSources.entries {
		if key.kind == bufferedEdgeEntity {
			id := EdgeID(key.id)
			if _, pending := tx.pendingEdges[id]; pending {
				continue
			}
			if _, deleted := tx.deletedEdges[id]; deleted {
				continue
			}
			footprint.sourceEdges = append(footprint.sourceEdges, id)
			continue
		}
		id := NodeID(key.id)
		if _, pending := tx.pendingNodes[id]; pending {
			continue
		}
		if _, deleted := tx.deletedNodes[id]; deleted {
			continue
		}
		footprint.endpoints = append(footprint.endpoints, id)
	}
}
