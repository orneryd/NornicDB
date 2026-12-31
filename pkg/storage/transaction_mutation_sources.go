package storage

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/util"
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
	if borrowed, ok := names.borrowedUnion(other); ok {
		return borrowed
	}
	// Preserve the ordinary allocation strategy, including its capacities.
	return &MutationReadNames{
		Properties: compactMutationNames(append(slices.Clone(names.Properties), other.Properties...)),
		Labels:     compactMutationNames(append(slices.Clone(names.Labels), other.Labels...)),
		AllLabels:  names.AllLabels || other.AllLabels,
	}
}

// UnionReserved returns the same immutable union as Union, reserving newly
// allocated object and slice-capacity bytes before allocation. String bytes are
// borrowed from the inputs. A borrowed result reports zero bytes and never calls
// reserve. Nil reserve still selects exact-capacity allocation. Refusal returns
// nil, zero and the original error; a charged failed reservation belongs to the
// caller's accounting owner and is not refunded by the zero allocation result.
func (names *MutationReadNames) UnionReserved(other *MutationReadNames, reserve func(int64) error) (result *MutationReadNames, allocatedBytes int64, err error) {
	if borrowed, ok := names.borrowedUnion(other); ok {
		return borrowed, 0, nil
	}
	properties, labels := len(names.Properties)+len(other.Properties), len(names.Labels)+len(other.Labels)
	bytes := int64(unsafe.Sizeof(MutationReadNames{})) + int64(properties+labels)*int64(unsafe.Sizeof(""))
	if reserve != nil {
		if err := reserve(bytes); err != nil {
			return nil, 0, err
		}
	}
	result = &MutationReadNames{AllLabels: names.AllLabels || other.AllLabels}
	if properties > 0 {
		result.Properties = make([]string, properties)
	}
	if labels > 0 {
		result.Labels = make([]string, labels)
	}
	copy(result.Properties, names.Properties)
	copy(result.Properties[len(names.Properties):], other.Properties)
	copy(result.Labels, names.Labels)
	copy(result.Labels[len(names.Labels):], other.Labels)
	result.Properties = compactMutationNames(result.Properties)
	result.Labels = compactMutationNames(result.Labels)
	return result, bytes, nil
}

// borrowedUnion is the common no-allocation decision. Preserve the original
// left-coverage rule: reverse coverage alone does not add a second scan.
func (names *MutationReadNames) borrowedUnion(other *MutationReadNames) (*MutationReadNames, bool) {
	if names == other || names == nil || other.Empty() {
		return names, true
	}
	if other == nil || names.Empty() {
		return other, true
	}
	covers := func(all, some []string) bool {
		return !slices.ContainsFunc(some, func(name string) bool { return !slices.Contains(all, name) })
	}
	if covers(names.Properties, other.Properties) && covers(names.Labels, other.Labels) && (names.AllLabels || !other.AllLabels) {
		return names, true
	}
	return nil, false
}

func compactMutationNames(names []string) []string { slices.Sort(names); return slices.Compact(names) }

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
// it, or changed what the scope of the read names, since it was read: since the
// transaction's snapshot, or since a read that handed out a newer state. A read without a scope counts for the whole entity. What the
// transaction has written or locked before the read cannot change and is none.
//
// Nobody has to say anything for that. A caller that knows more about one
// hand-out can only take back from it, and what it says of one does not touch
// another hand-out of the same entity:
//
//   - BindMutationRead: the image is what a row holds under a name. It counts for
//     what the statement reads through that name instead of all that its reader's
//     scope names. With reader, only what was handed out for that scope is bound.
//   - JoinMutationRead: the row holds another image of the entity in its place, that of
//     held, which now counts for what is read through scope, too. With keep, no row
//     that is turned away takes it back any more: others hold it as well.
//   - HideMutationRead: a view between the statement and the transaction did not hand
//     the image on, because the user may not see it. Nothing rests on it.
//   - NarrowMutationReads: all reads of the statement that now runs pass a view.
//   - NarrowMutationRead: that view handed the image on without the properties hidden,
//     which the user may not read. What the user was given is decided there, and the
//     commit does not decide it again on another image: a change of a hidden property
//     refuses nothing, and does not show. An entity that any read handed out past the
//     view is compared as it is.
//   - HoldMutationRead: a value of the statement holds the image, and it gets the
//     state of the entity when a lock or a write changes that.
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
//     remains counts until the commit. held tells that every image of the entity that
//     was handed out and not turned away is held (HoldMutationRead).
//
// What the transaction keeps for this until it ends is a part of
// StagedMemoryBytes; charge, unless nil, is told of every byte as it is added.
type MutationSourceRecorder interface {
	MutationReadOwner() MutationReadOwner
	BeginMutationReads(charge func(bytes int64)) (end func(ctx context.Context) error)
	HideMutationRead(node *Node, edge *Edge)
	NarrowMutationReads()
	NarrowMutationRead(node *Node, edge *Edge, hidden []string, view MutationReadView)
	BindMutationRead(node *Node, edge *Edge, scope, reader *MutationReadScope)
	JoinMutationRead(node *Node, edge *Edge, held *MutationRead, scope *MutationReadScope, keep bool)
	HoldMutationRead(node *Node, edge *Edge)
	TakeMutationCandidate(node *Node, edge *Edge, scope *MutationReadScope)
	RejectMutationCandidate(node *Node, edge *Edge, rejected bool)
	DropMutationCandidates(scope *MutationReadScope)
	DropMutationRead(read *MutationRead)
	KeepMutationRead(read *MutationRead)
	SettleMutationRead(ctx context.Context, node NodeID, edge EdgeID, split func(scopes []*MutationReadScope, held bool) MutationReadSplit) error
}

// MutationReadView tells whether a view would hand on a property that an entity did not
// have when it was read: only that no read can have decided. Two that are equal hand on
// the same.
type MutationReadView interface {
	ReadsProperty(node *Node, edge *Edge, name string) bool
}

// MutationReadSplit divides what is read of an entity at the point where it is
// settled.
type MutationReadSplit struct {
	// Decided is what was read before that point, nil for the whole entity.
	Decided *MutationReadNames
	// Later are the scopes of what is read after that point, and counts until the
	// commit. They say what they are the scopes of, as all do: a write lock that is
	// taken later settles them as well.
	Later []*MutationReadScope
}

var _ MutationSourceRecorder = (*BadgerTransaction)(nil)

// A MutationReadOwner tells whether two views are of the same transaction. It gives no
// access to it.
type MutationReadOwner struct{ transaction *BadgerTransaction }

// MutationReadOwner is the owner of the reads of tx.
func (tx *BadgerTransaction) MutationReadOwner() MutationReadOwner { return MutationReadOwner{tx} }

// HideMutationRead takes back the hand-out of an image that a view has hidden.
func (tx *BadgerTransaction) HideMutationRead(node *Node, edge *Edge) {
	if handed := MutationReadOf(node, edge); handed != nil {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		if handed.state == readOpen && tx.mutationSources.tracking {
			tx.mutationSources.drop(handed)
			tx.mutationSources.pass(handed, nil)
		}
	}
}

// NarrowMutationReads tells that the reads of the statement pass a view. What was read
// before it is not known to have.
func (tx *BadgerTransaction) NarrowMutationReads() {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if sources := &tx.mutationSources; sources.tracking && sources.viewed == nil && len(sources.handed) == 0 {
		sources.viewed = make(map[mutationSourceKey]viewedReads)
	}
}

// NarrowMutationRead tells what a view left out of an image that it handed on.
func (tx *BadgerTransaction) NarrowMutationRead(node *Node, edge *Edge, hidden []string, view MutationReadView) {
	handed := MutationReadOf(node, edge)
	if handed == nil {
		return
	}
	tx.mu.Lock()
	defer tx.mu.Unlock()
	sources := &tx.mutationSources
	// That the entity has no property of a name is given or hidden, too: of the names that
	// the statement reads, and of those that it had at BEGIN.
	var absent []string
	var known [][]string
	if handed.scope.Names != nil {
		known = append(known, handed.scope.Names.Properties)
	}
	if state := sources.delivered[handed.key]; state != nil {
		known = append(known, slices.Collect(maps.Keys(state.properties)))
		if state.moved != nil {
			known = append(known, state.moved.Properties)
		}
	}
	for _, names := range known {
		for _, name := range names {
			if _, has := mutationSourceImageOf(node, edge).properties[name]; has || slices.Contains(hidden, name) || slices.Contains(absent, name) {
				continue
			}
			if view.ReadsProperty(node, edge, name) {
				absent = append(absent, name)
			} else {
				hidden = append(hidden[:len(hidden):len(hidden)], name)
			}
		}
	}
	sources.pass(handed, &viewedRead{view: view, hidden: hidden, absent: absent, loaded: sources.viewed[handed.key].loading})
}

// A viewedRead is what a view left out when it handed on an image of an entity. absent
// are names of which the user was given that the entity has no such property, and loaded
// the properties that the image had been read with, nil for all.
type viewedRead struct {
	view                   MutationReadView
	hidden, absent, loaded []string
}

func (read viewedRead) equal(other viewedRead) bool {
	return read.view == other.view && slices.Equal(read.hidden, other.hidden) && slices.Equal(read.absent, other.absent) &&
		(read.loaded == nil) == (other.loaded == nil) && slices.Equal(read.loaded, other.loaded)
}

// handsOn reports whether one of the reads gave the user a property, or that the entity
// has none of that name. added tells that it has one only since it was read: node or edge
// is the entity that has it, and is asked only for a name that the statement does not
// name itself, as with properties(n).
func handsOn(reads []viewedRead, name string, added bool, node *Node, edge *Edge) bool {
	hides := slices.ContainsFunc(reads, func(read viewedRead) bool { return slices.Contains(read.hidden, name) })
	return slices.ContainsFunc(reads, func(read viewedRead) bool {
		if hides && (slices.Contains(read.hidden, name) || read.loaded != nil && !slices.Contains(read.loaded, name)) {
			return false
		}
		return !added || slices.Contains(read.absent, name) || read.view.ReadsProperty(node, edge, name)
	})
}

// viewedReads are the reads of an entity that passed a view. open are those that no view
// is known to have seen.
type viewedReads struct {
	open  int
	reads []viewedRead
	// loading are the properties that the last of them was read with, nil for all.
	loading []string
}

// pass notes that a view has seen an image: what it handed on, or nil when it hid it.
func (sources *mutationSourceDependencies) pass(handed *MutationRead, read *viewedRead) {
	viewed, found := sources.viewed[handed.key]
	if !found {
		return
	}
	before := viewedBytes(handed.key, viewed)
	if !handed.viewed {
		handed.viewed = true
		viewed.open--
	}
	if read != nil && !slices.ContainsFunc(viewed.reads, read.equal) {
		viewed.reads = append(viewed.reads, *read)
	}
	sources.viewed[handed.key] = viewed
	sources.account(viewedBytes(handed.key, viewed) - before)
}

// viewsOf are all reads of an entity if each passed a view, or nil.
func (sources *mutationSourceDependencies) viewsOf(key mutationSourceKey) []viewedRead {
	if viewed := sources.viewed[key]; viewed.open == 0 {
		return viewed.reads
	}
	return nil
}

// mutationSourceKey identifies the entity whose snapshot image a mutation
// value expression observed. The key holds identity only, never a copied
// entity payload.
type mutationSourceKey struct {
	kind bufferedEntityKind
	id   string
	// newer marks what was read of the entity in another state than that of the
	// snapshot. It is a source of its own: what a write rests on has changed when the
	// entity is not as it was handed out (deliveredState), whatever it was before.
	newer bool
}

// deliveredState is an entity as the reads of the transaction handed it out in another
// state than that of the snapshot.
type deliveredState struct {
	// fresh: the snapshot does not have the entity. Otherwise properties are only
	// those that differ from the snapshot's.
	fresh bool
	shape [3]string
	// properties has nil for one that the entity did not have.
	properties map[string]any
	labels     []string
	// loaded are the properties that were read, nil for all.
	loaded []string
	// moved are the names of which a later read handed out yet another value.
	moved *MutationReadNames
}

// deliveredStateOf is the state of an image. differing names what of it is not as in the
// snapshot, nil when that does not have the entity. The state shares nothing with the
// image, which its reader may change.
func deliveredStateOf(image mutationSourceImage, properties []string, differing *MutationReadNames) *deliveredState {
	state := &deliveredState{fresh: differing == nil, shape: image.shape, labels: slices.Clone(image.labels), loaded: slices.Clone(properties), moved: &MutationReadNames{}}
	if state.fresh {
		state.properties = ownedEntries(nil, image.properties)
		return state
	}
	for _, name := range differing.Properties {
		state.note(name, image)
	}
	return state
}

func (state *deliveredState) note(name string, image mutationSourceImage) {
	if state.properties == nil {
		state.properties = make(map[string]any)
	}
	state.properties[name] = CopyValue(image.properties[name], nil)
}

// over is the state as an image, on that of the snapshot.
func (state *deliveredState) over(before mutationSourceImage) mutationSourceImage {
	image := mutationSourceImage{properties: state.properties, labels: state.labels, shape: state.shape}
	if state.fresh || len(state.properties) == 0 {
		if !state.fresh {
			image.properties = before.properties
		}
		return image
	}
	image.properties = maps.Clone(before.properties)
	if image.properties == nil {
		image.properties = make(map[string]any, len(state.properties))
	}
	for name, value := range state.properties {
		if value == nil {
			delete(image.properties, name)
		} else {
			image.properties[name] = value
		}
	}
	return image
}

// join adds what another read handed out. used is what already rests on the state, nil for
// all of it: a name that is not in it takes the newer value.
func (state *deliveredState) join(before, image mutationSourceImage, properties []string, used *MutationReadNames) {
	differing := state.over(before).differences(image, properties)
	if differing == nil {
		state.moved = nil
		return
	}
	differing.Properties = slices.DeleteFunc(differing.Properties, func(name string) bool {
		first := state.loaded != nil && !slices.Contains(state.loaded, name) || used != nil && !slices.Contains(used.Properties, name)
		if first {
			state.note(name, image)
		}
		return first
	})
	if used != nil && len(used.Labels) == 0 && !used.AllLabels {
		state.labels, differing.Labels = slices.Clone(image.labels), nil
	}
	state.moved = state.moved.Union(differing)
	if properties == nil {
		state.loaded = nil
	} else if state.loaded != nil {
		state.loaded = (&MutationReadNames{Properties: state.loaded}).Union(&MutationReadNames{Properties: properties}).Properties
	}
}

// compared are the properties that can be compared, nil for all: of an entity that the
// snapshot does not have nothing tells what was not read.
func (state *deliveredState) compared() []string {
	if state == nil || !state.fresh {
		return nil
	}
	return state.loaded
}

// mutationSourceDependencies are the entities a transaction's mutations
// depend on. They are validated by the same conflict and publication owner as
// the transaction's writes.
type mutationSourceDependencies struct {
	pending    *MutationPendingSession // opt-in statement-owned physical delivery registry
	entries    map[mutationSourceKey]mutationSource
	ownedNames *mutationOwnedNames
	// tracking is set while a statement that writes reads (BeginMutationReads).
	tracking bool
	// handed are the entities that the reads of this statement have handed out.
	handed map[mutationSourceKey]handedOut
	// candidates are the open hand-outs for each scope with Candidates.
	candidates map[*MutationReadScope][]*MutationRead
	// viewed is what a view told of the entities, nil when the reads pass none.
	viewed map[mutationSourceKey]viewedReads
	// reader and scope are the context of the last read and its scope.
	reader context.Context
	scope  *MutationReadScope
	// delivered are the few entities that its reads handed out in another state than
	// the snapshot's.
	delivered map[mutationSourceKey]*deliveredState
	// written is what the transaction had written when the statement began.
	written int
	// charge is told of every byte that these grow by: held is what they hold of the
	// statement now, and charged what charge knows of.
	charge        func(bytes int64)
	held, charged int64
}

// handedOut is how often an entity was handed out for a scope and not taken back.
// more has the other scopes it was handed out for, rarely any. loose are the images
// that no value of the statement is known to hold (HoldMutationRead).
type handedOut struct {
	scope *MutationReadScope
	count int
	loose int
	more  []handedOut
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

// handedOutBytes estimates what the entry of an entity retains, with what it holds for
// each further scope or view.
func handedOutBytes(key mutationSourceKey, entry handedOut, views []viewedRead) int64 {
	return int64(unsafe.Sizeof(key)) + int64(unsafe.Sizeof(entry)) + 16 + int64(len(key.id)) +
		int64(cap(entry.more))*int64(unsafe.Sizeof(entry)) + viewedReadBytes(views)
}

// viewedBytes estimates what a view's entry of an entity retains.
func viewedBytes(key mutationSourceKey, reads viewedReads) int64 {
	return int64(unsafe.Sizeof(key)) + int64(unsafe.Sizeof(reads)) + viewedReadBytes(reads.reads)
}

func viewedReadBytes(reads []viewedRead) int64 {
	bytes := int64(cap(reads)) * int64(unsafe.Sizeof(viewedRead{}))
	for _, read := range reads {
		bytes += int64(cap(read.hidden)+cap(read.absent)+cap(read.loaded)) * int64(unsafe.Sizeof(""))
	}
	return bytes
}

// candidateBytes estimates what the open hand-outs of a scope retain.
func candidateBytes(candidates []*MutationRead) int64 {
	return int64(cap(candidates))*int64(unsafe.Sizeof((*MutationRead)(nil))) + int64(len(candidates))*int64(unsafe.Sizeof(nodeHandOut{}))
}

// heldBytes estimates what all of them retain.
func (sources *mutationSourceDependencies) heldBytes() (bytes int64) {
	if sources.ownedNames != nil {
		bytes += sources.ownedNames.bytes
	}
	for key, state := range sources.delivered {
		bytes += deliveredBytes(key, state)
	}
	for key, source := range sources.entries {
		bytes += handedOutBytes(key, handedOut{}, source.views)
	}
	for key, entry := range sources.handed {
		bytes += handedOutBytes(key, entry, nil)
	}
	for key, reads := range sources.viewed {
		bytes += viewedBytes(key, reads)
	}
	for _, candidates := range sources.candidates {
		bytes += candidateBytes(candidates)
	}
	return bytes
}

// account counts by how much what the statement holds has changed. What it lets go of and
// takes up again is charged once.
func (sources *mutationSourceDependencies) account(change int64) {
	if sources.charge == nil {
		return
	}
	sources.held += change
	if grown := sources.held - sources.charged; grown > 0 {
		sources.charged = sources.held
		sources.charge(grown)
	}
}

// deliveredBytes estimates what one entry of delivered retains.
func deliveredBytes(key mutationSourceKey, state *deliveredState) int64 {
	bytes := int64(unsafe.Sizeof(key)) + int64(unsafe.Sizeof(state)) + int64(unsafe.Sizeof(*state)) + 16 + int64(len(key.id)) +
		estimateEntityPropertyBytes(state.properties, util.EstimateValueBytes)
	lists := [][]string{state.labels, state.loaded}
	if state.moved != nil {
		bytes += int64(unsafe.Sizeof(*state.moved))
		lists = append(lists, state.moved.Properties, state.moved.Labels)
	}
	for _, list := range lists {
		for _, name := range list {
			bytes += int64(unsafe.Sizeof(name)) + int64(len(name))
		}
	}
	return bytes
}

// mutationSource is one dependency: the names read of the entity and the
// cached origin of its first staged operation. It never holds an entity image.
type mutationSource struct {
	reads *MutationReadNames
	// views are the reads of it if each passed a view, nil when one did not. A source with
	// neither names nor views is a conflict once a peer has changed it.
	views  []viewedRead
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
	tx.mutationSources.held, tx.mutationSources.charged = 0, 0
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
	if pending := sources.pending; pending != nil {
		if err := pending.endLocked(ctx); err != nil {
			return pending.abortLocked(err)
		}
		defer func() { pending.closeLocked(); sources.pending = nil }()
	}
	handed := sources.handed
	viewed := *sources
	sources.tracking, sources.handed, sources.candidates, sources.viewed, sources.reader, sources.scope = false, nil, nil, nil, nil, nil
	defer func() { sources.charge = nil }()
	if tx.Status != TxStatusActive || tx.writtenLocked() == sources.written {
		return nil
	}
	for key, entry := range handed {
		var reads *MutationReadNames
		found := false
		var unionErr error
		entry.scopes(func(scope *MutationReadScope) {
			if unionErr != nil {
				return
			}
			if !found {
				reads, found = scope.Names, true
			} else {
				reads, unionErr = tx.unionMutationReadNamesLocked(ctx, reads, scope.Names, tx.entityLocks.find(entityWriteLockKey(key.kind, key.id)) == nil)
			}
		})
		if unionErr != nil {
			return unionErr
		}
		if found {
			if err := tx.recordMutationReadSource(ctx, key, reads, viewed.viewsOf(key)); err != nil {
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
	// observationOnly is set before hand-out and is immutable. Historically
	// callers inspect a delivered image without the transaction mutex.
	observationOnly bool
	kept            bool
	held            bool
	// viewed: a view told of it (NarrowMutationRead, HideMutationRead).
	viewed bool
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
	read := mutationPhysicalReadOf(node, edge)
	if read != nil && read.observationOnly {
		return nil
	}
	return read
}

func mutationPhysicalReadOf(node *Node, edge *Edge) *MutationRead {
	if node != nil {
		return node.handOut()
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
}

// loosen counts one more or one less image of an entity that nothing is known to hold.
func (sources *mutationSourceDependencies) loosen(key mutationSourceKey, change int) {
	if entry, found := sources.handed[key]; found {
		entry.loose = max(entry.loose+change, 0)
		sources.handed[key] = entry
	}
}

// hold notes that a value of the statement holds the image.
func (sources *mutationSourceDependencies) hold(handed *MutationRead) {
	if !handed.held {
		handed.held = true
		sources.loosen(handed.key, -1)
	}
}

// drop takes back a hand-out.
func (sources *mutationSourceDependencies) drop(handed *MutationRead) {
	handed.count(sources, -1)
	handed.state = readDropped
	if !handed.held {
		sources.loosen(handed.key, -1)
	}
}

// HoldMutationRead notes that a value of the statement holds an image.
func (tx *BadgerTransaction) HoldMutationRead(node *Node, edge *Edge) {
	if handed := MutationReadOf(node, edge); handed != nil {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		tx.mutationSources.hold(handed)
	}
}

// JoinMutationRead makes held count for scope in the place of an image that no row
// holds any more.
func (tx *BadgerTransaction) JoinMutationRead(node *Node, edge *Edge, held *MutationRead, scope *MutationReadScope, keep bool) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	sources := &tx.mutationSources
	if !sources.tracking {
		return
	}
	if handed := MutationReadOf(node, edge); handed != nil && handed.state == readOpen {
		sources.drop(handed)
	}
	switch {
	case held.state == readDropped:
		// Its rows were turned away before; now one holds it again.
		held.state, held.bound = readBound, nil
	case held.state == readOpen:
		// Another value than a row under a name holds it, too.
		held.state, held.bound = readBound, append(held.bound, held.scope)
	}
	if !slices.Contains(held.bound, scope) {
		held.bound = append(held.bound, scope)
		sources.countHandOut(held.key, scope, 1)
	}
	held.kept = held.kept || keep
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
	tx.mutationSources.hold(handed)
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
			tx.mutationSources.drop(handed)
		}
		candidates[index] = nil
	}
	if candidates != nil {
		tx.mutationSources.candidates[scope] = candidates[:0]
		tx.mutationSources.account(candidateBytes(candidates[:0]) - candidateBytes(candidates))
	}
}

// DropMutationRead takes back a bound hand-out, unless it is kept.
func (tx *BadgerTransaction) DropMutationRead(read *MutationRead) {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	if read.state == readBound && !read.kept && tx.mutationSources.tracking {
		tx.mutationSources.drop(read)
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
	var before int64
	if found {
		before = handedOutBytes(key, entry, nil)
	}
	entry.add(scope, change)
	if entry.count == 0 && len(entry.more) == 0 {
		delete(sources.handed, key)
		sources.account(-before)
		return
	}
	if sources.handed == nil {
		sources.handed = make(map[mutationSourceKey]handedOut)
	}
	sources.handed[key] = entry
	sources.account(handedOutBytes(key, entry, nil) - before)
}

// SettleMutationRead splits what the statement was handed of an entity.
func (tx *BadgerTransaction) SettleMutationRead(ctx context.Context, node NodeID, edge EdgeID, split func(scopes []*MutationReadScope, held bool) MutationReadSplit) error {
	key := mutationSourceKey{kind: bufferedNodeEntity, id: string(node)}
	if edge != "" {
		key = mutationSourceKey{kind: bufferedEdgeEntity, id: string(edge)}
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	newer := key
	newer.newer = true
	keys := [2]mutationSourceKey{key, newer}
	held := tx.mutationSources.handed[key].loose == 0 && tx.mutationSources.handed[newer].loose == 0
	for _, key := range keys {
		if err := tx.settleMutationReadLocked(ctx, key, held, split); err != nil {
			return err
		}
	}
	return nil
}

func (tx *BadgerTransaction) settleMutationReadLocked(ctx context.Context, key mutationSourceKey, held bool, split func(scopes []*MutationReadScope, held bool) MutationReadSplit) error {
	entry, found := tx.mutationSources.handed[key]
	var scopes []*MutationReadScope
	if pending := tx.mutationSources.pending; pending != nil {
		if err := pending.settleLocked(ctx, key, held, split); err != nil {
			return pending.abortLocked(err)
		}
		if !found {
			return nil
		}
		var err error
		scopes, _, err = pending.remainingScopesLocked(ctx, key, entry, false)
		if err != nil {
			return err
		}
		pending.markParkedLocked(key)
		if len(scopes) == 0 {
			delete(tx.mutationSources.handed, key)
			tx.mutationSources.account(-handedOutBytes(key, entry, nil))
			return nil
		}
	} else {
		if !found {
			return nil
		}
		entry.scopes(func(scope *MutationReadScope) { scopes = append(scopes, scope) })
		if len(scopes) == 0 {
			return nil
		}
	}

	part := split(scopes, held)
	moved, err := tx.handedOutMovedLocked(ctx, key, part.Decided, tx.mutationSources.viewsOf(key))
	if err != nil {
		return err
	}
	switch {
	case moved:
		// That the statement writes nothing can rest on it as well (MERGE).
		return tx.recordMutationReadConflictLocked(key)
	case len(part.Later) != 0:
		remains := handedOut{loose: entry.loose}
		for _, scope := range part.Later {
			remains.add(scope, 1)
		}
		tx.mutationSources.handed[key] = remains
		tx.mutationSources.account(handedOutBytes(key, remains, nil) - handedOutBytes(key, entry, nil))
	default:
		delete(tx.mutationSources.handed, key)
		tx.mutationSources.account(-handedOutBytes(key, entry, nil))
	}
	return nil
}

// handedOutMovedLocked reports whether what reads names of a source that was
// handed out has changed since it was read.
func (tx *BadgerTransaction) handedOutMovedLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames, views []viewedRead) (bool, error) {
	if tx.namespaceSnapshotCurrentLocked() {
		return false, nil
	}
	if after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key); tx.engine.writeBehind == nil && (err != nil || !after) {
		return false, err
	}
	return tx.mutationReadChangedLocked(ctx, key, reads, views)
}

// noteDeliveredLocked is the one place that every node and relationship passes
// which a transaction read hands out: it makes it a dependency of the commit
// while a statement that writes runs. One that is not as it was at the snapshot is a
// source of its own, with the state that was handed out. properties are those the image holds, nil
// for all; current marks a read of the current state that the transaction's own
// state does not show.
func (tx *BadgerTransaction) noteDeliveredLocked(ctx context.Context, value any, properties []string, current bool) error {
	sources := &tx.mutationSources
	if !sources.tracking {
		return nil
	}
	var key mutationSourceKey
	var image mutationSourceImage
	var node *Node
	var edge *Edge
	switch entity := value.(type) {
	case *Node:
		// A pending or locked entity's image is not a peer's to change.
		if entity == nil {
			return nil
		}
		if entity.setHandOut(nil, properties != nil); entity.IsWriteOwnedReadOrigin() {
			return tx.notePendingOwnDeliveryLocked(ctx, entity, properties)
		}
		node = entity
		key, image = mutationSourceKey{kind: bufferedNodeEntity, id: string(entity.ID)}, mutationSourceImageOf(entity, nil)
	case *Edge:
		if entity == nil {
			return nil
		}
		if entity.handed, entity.partial = nil, properties != nil; entity.IsWriteOwnedReadOrigin() {
			return tx.notePendingOwnDeliveryLocked(ctx, entity, properties)
		}
		edge = entity
		key, image = mutationSourceKey{kind: bufferedEdgeEntity, id: string(entity.ID)}, mutationSourceImageOf(nil, entity)
	}
	if sources.reader != ctx {
		scope := MutationReadScopeOf(ctx)
		if scope == nil {
			scope = mutationReadOfUnknown
		}
		sources.reader, sources.scope = ctx, scope
	}
	if sources.scope.After {
		return nil
	}
	key.newer = tx.deliveredNewerLocked(ctx, key, image, properties, current)
	var handed *MutationRead
	if node != nil {
		read := &nodeHandOut{MutationRead: MutationRead{key: key, scope: sources.scope}}
		node.setHandOut(read, properties != nil)
		handed = &read.MutationRead
	} else {
		handed = &MutationRead{key: key, scope: sources.scope}
		edge.handed = handed
	}
	handed.count(sources, 1)
	sources.loosen(key, 1)
	if sources.viewed != nil {
		reads, found := sources.viewed[key]
		if !found {
			sources.account(viewedBytes(key, reads))
		}
		reads.open++
		reads.loading = properties
		sources.viewed[key] = reads
	}
	if sources.scope.Candidates {
		if sources.candidates == nil {
			sources.candidates = make(map[*MutationReadScope][]*MutationRead)
		}
		before := sources.candidates[sources.scope]
		now := append(before, handed)
		sources.candidates[sources.scope] = now
		sources.account(candidateBytes(now) - candidateBytes(before))
	}
	if sources.pending != nil {
		return sources.pending.deliveredLocked(ctx, handed, false)
	}
	return nil
}

// noteStreamDeliveryLocked records a delivery while a scan may still own a
// snapshot iterator. A refusal ends the scan before native End rolls it back.
func (tx *BadgerTransaction) noteStreamDeliveryLocked(ctx context.Context, value any, properties []string) error {
	if session := tx.mutationSources.pending; session != nil {
		session.delivering = true
		defer func() { session.delivering = false }()
	}
	return tx.noteDeliveredLocked(ctx, value, properties, false)
}

// deliveredNewerLocked reports whether an image that a read hands out is not as the
// snapshot has the entity, and keeps then what was handed out.
func (tx *BadgerTransaction) deliveredNewerLocked(ctx context.Context, key mutationSourceKey, image mutationSourceImage, properties []string, current bool) bool {
	if !current && !tx.reachedMutationSourceLocked(key) || tx.namespaceSnapshotCurrentLocked() {
		return false
	}
	if !tx.engine.writeBehind.holdsEntity(key) {
		if after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key); err == nil && !after {
			return false
		}
	}
	var differing *MutationReadNames
	before, err := tx.mutationSourceAtBeginLocked(ctx, key)
	if err == nil {
		differing = before.differences(image, properties)
	}
	if differing.Empty() {
		return false
	}
	key.newer = true
	sources := &tx.mutationSources
	state, grown := sources.delivered[key], int64(0)
	var used *MutationReadNames
	if state != nil {
		grown = -deliveredBytes(key, state)
		if _, handed := sources.handed[key]; !handed {
			// Only what earlier statements have recorded rests on what was read before.
			recorded, found := sources.entries[key]
			used = recorded.reads
			if !found {
				state = nil
			}
		}
	}
	if state == nil {
		if sources.delivered == nil {
			sources.delivered = make(map[mutationSourceKey]*deliveredState)
		}
		state = deliveredStateOf(image, properties, differing)
		sources.delivered[key] = state
	} else {
		state.join(before, image, slices.Clone(properties), used)
	}
	sources.account(grown + deliveredBytes(key, state))
	return true
}

// recordMutationReadSource makes what reads names of a source, nil for all of it,
// a dependency of the commit, as far as views hand it on, nil for all of it.
func (tx *BadgerTransaction) recordMutationReadSource(ctx context.Context, key mutationSourceKey, reads *MutationReadNames, views []viewedRead) error {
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
		var err error
		reads, err = tx.unionMutationReadNamesLocked(ctx, previous, reads, tx.entityLocks.find(entityWriteLockKey(key.kind, key.id)) == nil)
		if err != nil {
			return err
		}
		if views != nil && source.views != nil {
			views = unionOfViews(source.views, views)
		} else {
			views = nil
		}
	}
	if tx.entityLocks.find(entityWriteLockKey(key.kind, key.id)) != nil {
		// No peer changes it any more: what has not moved by now never does.
		moved, err := tx.mutationSourceConflictsLocked(ctx, key, reads, views)
		if err != nil {
			return err
		}
		if moved {
			return tx.recordMutationReadConflictLocked(key)
		}
		return nil
	}
	if recorded && reads == previous && len(views) == len(source.views) {
		return nil
	}
	if tx.mutationSources.entries == nil {
		tx.mutationSources.entries = make(map[mutationSourceKey]mutationSource, 4)
	}
	source.reads, source.views = reads, views
	tx.mutationSources.entries[key] = source
	return nil
}

// recordMutationReadConflictLocked makes the commit fail for a source that has changed
// since it was read: one of the snapshot's state that names nothing, which any later
// commit of the entity stops.
func (tx *BadgerTransaction) recordMutationReadConflictLocked(key mutationSourceKey) error {
	key.newer = false
	if tx.mutationSources.entries == nil {
		tx.mutationSources.entries = make(map[mutationSourceKey]mutationSource, 4)
	}
	source := tx.mutationSources.entries[key]
	source.reads, source.views = nil, nil
	tx.mutationSources.entries[key] = source
	return nil
}

// unionOfViews are both, each once. some is not changed.
func unionOfViews(some, others []viewedRead) []viewedRead {
	for _, read := range others {
		if !slices.ContainsFunc(some, read.equal) {
			some = append(some[:len(some):len(some)], read)
		}
	}
	return some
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
func (tx *BadgerTransaction) mutationSourceExistedAtBeginLocked(ctx context.Context, key mutationSourceKey) (bool, error) {
	if tx.beginPresence == nil {
		return false, nil
	}
	_, present, err := tx.beginPresence.readBufferedBeginPresence(ctx, key.kind, key.id)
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
		changed, err := tx.mutationReadChangedLocked(ctx, key, sources[key].reads, sources[key].views)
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
	node, edge, err := tx.mutationSourceEntityAtBeginLocked(ctx, key)
	if err != nil {
		return mutationSourceImage{}, err
	}
	return mutationSourceImageOf(node, edge), nil
}

func (tx *BadgerTransaction) mutationSourceEntityAtBeginLocked(ctx context.Context, key mutationSourceKey) (*Node, *Edge, error) {
	defer func(observed bool) { tx.observed = observed }(tx.observed)
	buffered, err := tx.beginPresence.readBufferedBeginState(ctx, key.kind, key.id)
	if err != nil {
		return nil, nil, err
	}
	edge, node := buffered.edge, buffered.node
	switch {
	case buffered.deleted:
		return nil, nil, ErrNotFound
	case buffered.found:
	case key.kind == bufferedEdgeEntity:
		edge, err = readEntityAtWithView(ctx, tx.engine, EdgeID(key.id), tx.readTS, mvccEntityRead{visibility: storedRead}, tx.withSnapshotViewLocked, (*BadgerEngine).getEdgeAtInTxn)
	default:
		node, err = tx.readCommittedNodeAtSnapshotLocked(ctx, NodeID(key.id), false, storedRead)
	}
	return node, edge, err
}

// mutationReadChangedLocked decides whether what a mutation read of a source has
// changed since: a property or label it names has another value than when it was read,
// or the entity is gone. What was read is the state at the transaction's snapshot, or
// for a newer one what was handed out. The caller found a commit of the source
// published after the snapshot, and reads both images under the authority it found that
// commit under. A read of the snapshot's state without names is one of the whole entity,
// which any such commit has changed.
func (tx *BadgerTransaction) mutationReadChangedLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames, views []viewedRead) (bool, error) {
	if reads == nil && !key.newer && len(views) == 0 {
		return true, nil
	}
	state := tx.mutationSources.delivered[key]
	if key.newer && (state == nil || state.moved == nil) {
		return true, nil
	}
	var before mutationSourceImage
	missing := false
	if state == nil || !state.fresh {
		var err error
		before, err = tx.mutationSourceAtBeginLocked(ctx, key)
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrNotVisibleAtSnapshot) {
			if !reads.Empty() {
				return !tx.readsLatestLocked(key.kind, key.id), nil
			}
			missing, err = true, nil
		}
		if err != nil {
			return false, err
		}
	}
	if state != nil {
		before = state.over(before)
	}
	var node *Node
	var edge *Edge
	var err error
	switch {
	case key.kind == bufferedEdgeEntity:
		edge, err = tx.engine.getEdge(ctx, EdgeID(key.id), storedRead)
	case reads == nil || len(views) != 0:
		node, err = tx.engine.getNode(ctx, NodeID(key.id), storedRead)
	default:
		projection := append(make([]string, 0, len(reads.Properties)), reads.Properties...)
		node, err = tx.engine.getNodeProjected(ctx, NodeID(key.id), projection, storedRead)
	}
	if errors.Is(err, ErrNotFound) {
		return true, nil
	}
	if err != nil || missing {
		return false, err
	}
	compared := state.compared()
	if reads != nil && len(views) == 0 {
		known := compared
		compared = make([]string, 0, len(reads.Properties))
		for _, name := range reads.Properties {
			if known == nil || slices.Contains(known, name) {
				compared = append(compared, name)
			}
		}
	}
	changed := before.differences(mutationSourceImageOf(node, edge), compared)
	if changed == nil {
		return true, nil
	}
	if state != nil {
		changed = changed.Union(state.moved)
	}
	if len(views) == 0 {
		return !changed.Empty() && reads.overlaps(changed), nil
	}
	return reads.overlaps(tx.givenLocked(changed, before, state, views, node, edge)), nil
}

// givenLocked is what has changed of a source as far as its user was given it by the
// views that it was read through.
func (tx *BadgerTransaction) givenLocked(changed *MutationReadNames, before mutationSourceImage, state *deliveredState, views []viewedRead, node *Node, edge *Edge) *MutationReadNames {
	node, edge = tx.localImageLocked(node, edge)
	given := &MutationReadNames{Labels: changed.Labels, AllLabels: changed.AllLabels}
	for _, name := range changed.Properties {
		_, had := before.properties[name]
		added := !had && !(state != nil && slices.Contains(state.moved.Properties, name))
		if handsOn(views, name, added, node, edge) {
			given.Properties = append(given.Properties, name)
		}
	}
	return given
}

// localImageLocked is an image under the ID that a view of the namespace knows.
func (tx *BadgerTransaction) localImageLocked(node *Node, edge *Edge) (*Node, *Edge) {
	prefix := tx.namespace + ":"
	if tx.namespace == "" {
		return node, edge
	}
	if node != nil {
		local := *node
		local.ID = NodeID(strings.TrimPrefix(string(node.ID), prefix))
		node = &local
	}
	if edge != nil {
		local := *edge
		local.ID = EdgeID(strings.TrimPrefix(string(edge.ID), prefix))
		edge = &local
	}
	return node, edge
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
func (tx *BadgerTransaction) mutationSourceConflictsLocked(ctx context.Context, key mutationSourceKey, reads *MutationReadNames, views []viewedRead) (bool, error) {
	if tx.namespaceSnapshotCurrentLocked() {
		return false, nil
	}
	if tx.engine.writeBehind != nil {
		// The peer's commit can still be buffered, without a persisted head.
		return tx.mutationReadChangedLocked(ctx, key, reads, views)
	}
	after, err := tx.mutationSourceHeadAfterSnapshotLocked(ctx, key)
	if err != nil || !after {
		return false, err
	}
	return tx.mutationReadChangedLocked(ctx, key, reads, views)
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
		if key.newer {
			// It was read in a state after the snapshot: its head says nothing.
			changed, err := tx.mutationReadChangedLocked(ctx, key, sources[key].reads, sources[key].views)
			if err != nil {
				return &CommitFailureError{Cause: err}
			}
			if changed {
				return tx.mutationSourceConflict(key)
			}
			continue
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
			existedAtBegin, beginErr := tx.mutationSourceExistedAtBeginLocked(ctx, key)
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
			conflict, err = tx.mutationReadChangedLocked(ctx, key, sources[key].reads, sources[key].views)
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
		if key.newer {
			key.newer = false
			if _, both := tx.mutationSources.entries[key]; both {
				continue
			}
		}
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
