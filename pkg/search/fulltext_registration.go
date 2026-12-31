package search

import (
	"errors"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// The life of a full-text index's corpus has one owner, and this file is the only
// place that begins and ends it.
//
// A registration stands for one declaration of an index: not for its name, which the
// next declaration can have too. The copy, its preparation, its record of changes, its
// follower, and what is told of the index (ready, released) all belong to it. It ends
// when the schema does not hold that declaration any more, and what has ended never
// comes back: whoever still has it learns so, and nobody makes a copy for it.

// ErrFulltextIndexChanged tells a read that waited for the corpus of an index that this
// index was dropped, or declared anew, meanwhile. The caller looks the index up again.
var ErrFulltextIndexChanged = errors.New("search: the full-text index was dropped or declared anew")

type fulltextRegistration struct {
	name, definition string
	relationships    bool
	labels           []string
	declaration      any
	declared         func() any
	policy           bool

	// The owner's changes protects the rest.
	projection *fulltextDocumentProjection // the copy, if there is one or it is being made
	status     *FulltextRetentionStatus    // what is told of the copy, once there was one
	// expected says that the service is going to prepare the first copy, served that
	// there was one.
	expected, served bool
	// populating is what was last told of the index (settleLocked).
	populating bool
}

// present reports whether scope belongs to what the schema declares now.
func (scope *FulltextDocumentScope) present() bool {
	return scope.Declared == nil || scope.Declared() == scope.Declaration
}

func (r *fulltextRegistration) of(scope *FulltextDocumentScope) bool {
	return r.declaration == scope.Declaration && r.definition == scope.Definition && r.relationships == scope.Relationships && slices.Equal(r.labels, scope.NodeLabels)
}

// register returns the registration of scope's index under name, after it has ended
// every one whose declaration is gone. It returns nil if that is the case for scope
// itself: such a read answers for itself, and nothing of it is kept.
func (o *fulltextDocumentOwner) register(scope *FulltextDocumentScope, name string) *fulltextRegistration {
	o.changes.Lock()
	defer o.changes.Unlock()
	o.endUndeclaredLocked()
	return o.registerLocked(scope, name)
}

func (o *fulltextDocumentOwner) registerLocked(scope *FulltextDocumentScope, name string) *fulltextRegistration {
	if !scope.present() {
		return nil
	}
	r := o.registrations[name]
	if r != nil && !r.of(scope) {
		o.endLocked(r)
		r = nil
	}
	if r == nil {
		r = &fulltextRegistration{name: name, definition: scope.Definition, relationships: scope.Relationships, labels: slices.Clone(scope.NodeLabels),
			declaration: scope.Declaration, declared: scope.Declared, policy: name != scope.Name}
		o.registrations[name] = r
	}
	return r
}

// populatingLocked reports whether the service prepares the first copy of r, or is about
// to.
func (r *fulltextRegistration) populatingLocked() bool {
	return !r.served && (r.expected || r.projection != nil && r.projection.preparing != nil)
}

// settleLocked is called after each step that can change what is told of r. A list of
// indexes that is kept ends then (FulltextStateRevision). Nothing else does: no search
// has another answer for it.
func (o *fulltextDocumentOwner) settleLocked(r *fulltextRegistration) {
	if populating := r.populatingLocked(); populating != r.populating {
		r.populating = populating
		o.stateRevision++
	}
}

func (o *fulltextDocumentOwner) endUndeclaredLocked() {
	for _, r := range o.registrations {
		o.standsLocked(r)
	}
}

// standsLocked reports whether r has not ended, and ends it if the schema does not hold
// its declaration any more.
func (o *fulltextDocumentOwner) standsLocked(r *fulltextRegistration) bool {
	if o.registrations[r.name] != r {
		return false
	}
	if r.declared != nil && r.declared() != r.declaration {
		o.endLocked(r)
		return false
	}
	return true
}

// holdsLocked reports whether projection is the copy of an index that is still declared.
// One that was taken out may finish the read it is used for, and no more.
func (o *fulltextDocumentOwner) holdsLocked(projection *fulltextDocumentProjection) bool {
	return o.standsLocked(projection.registration) && projection.registration.projection == projection
}

// projectionOf returns the copy of r, a new and empty one if there is none, or nil if r
// has ended.
func (o *fulltextDocumentOwner) projectionOf(r *fulltextRegistration) *fulltextDocumentProjection {
	o.changes.Lock()
	defer o.changes.Unlock()
	if !o.standsLocked(r) {
		return nil
	}
	if r.projection == nil {
		r.projection = &fulltextDocumentProjection{registration: r, lease: make(chan struct{}, 1)}
	}
	return r.projection
}

func (o *fulltextDocumentOwner) endLocked(r *fulltextRegistration) {
	if o.registrations[r.name] != r {
		return
	}
	delete(o.registrations, r.name)
	o.policyOrder = slices.DeleteFunc(o.policyOrder, func(name string) bool { return name == r.name })
	o.detachLocked(r)
}

// detachLocked takes the copy of r out and ends its work, in one step: a preparation is
// cancelled wherever it waits or reads, a round of following ends where it is, and the
// record of changes is closed. A question that holds the lease ends with the documents
// it has.
func (o *fulltextDocumentOwner) detachLocked(r *fulltextRegistration) {
	projection := r.projection
	if projection == nil {
		return
	}
	r.projection = nil
	projection.cancelPreparation()
	o.settleLocked(r)
	if projection.stopFollowing != nil {
		projection.stopFollowing()
	}
	if projection.record != nil {
		projection.record.Close()
		projection.record = nil
	}
}

// forget ends the registration of a copy that failed, so that the next read begins anew.
func (o *fulltextDocumentOwner) forget(projection *fulltextDocumentProjection) {
	o.changes.Lock()
	if o.holdsLocked(projection) {
		o.endLocked(projection.registration)
	}
	o.changes.Unlock()
}

// dropUnprepared takes out a copy that holds no documents and prepares none.
func (o *fulltextDocumentOwner) dropUnprepared(projection *fulltextDocumentProjection) {
	o.changes.Lock()
	if o.holdsLocked(projection) && projection.preparing == nil && projection.generation == 0 {
		o.detachLocked(projection.registration)
	}
	o.changes.Unlock()
}

// ExpectFulltextDocuments follows a change of the declared indexes. The corpora of
// those that are gone end, and the service is going to prepare those of scopes
// (PrepareFulltextDocuments): until then they are not ready.
func (s *Service) ExpectFulltextDocuments(scopes ...FulltextDocumentScope) {
	if !storage.KeepsPublishedChanges(s.engine) {
		scopes = nil
	}
	o := s.knownDocumentOwner()
	if o == nil && len(scopes) > 0 {
		o = s.documentOwner()
	}
	if o == nil {
		return // there was no index, and there is none
	}
	o.changes.Lock()
	defer o.changes.Unlock()
	o.endUndeclaredLocked()
	for i := range scopes {
		if r := o.registerLocked(&scopes[i], scopes[i].Name); r != nil {
			r.expected = !r.served
			o.settleLocked(r)
		}
	}
}

// FulltextStateRevision is a number that advances whenever FulltextDocumentsReady begins
// or ceases to call an index ready. Who keeps what it says reads this number first.
func (s *Service) FulltextStateRevision() uint64 {
	o := s.knownDocumentOwner()
	if o == nil {
		return 0
	}
	o.changes.Lock()
	defer o.changes.Unlock()
	return o.stateRevision
}

// FulltextDocumentsReady reports whether an index is ready, and otherwise how much of
// it is, in per cent. It is not while the service prepares its first corpus, or is
// about to. In every other state it is, because every search has its right answer: with
// a corpus, while a corpus that was lost is read anew, and from storage where none is
// kept, for want of memory or of a record of changes.
func (s *Service) FulltextDocumentsReady(scope FulltextDocumentScope) (ready bool, percent float64) {
	o := s.knownDocumentOwner()
	if o == nil {
		return true, 100
	}
	o.changes.Lock()
	defer o.changes.Unlock()
	r := o.registrations[scope.Name]
	if r == nil || !r.of(&scope) || !r.populatingLocked() {
		return true, 100
	}
	if r.projection != nil && r.projection.preparing != nil {
		return false, r.projection.preparing.share()
	}
	return false, 0
}
