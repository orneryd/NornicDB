package search

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"time"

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

// ErrFulltextIndexChanged tells a read that the index it asks was dropped, or declared anew,
// before it came or while it waited. The caller looks the index up again.
var ErrFulltextIndexChanged = errors.New("search: the full-text index was dropped or declared anew")

const fulltextUnusedAtLeast = time.Second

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
	// users counts the questions that use the copy or wait for it. usedAt is when the last
	// of them was done, or when the copy was made, and cost how long making it took.
	users  int
	usedAt time.Time
	cost   time.Duration
	bytes  int64 // about how much memory the copy holds
	size   *fulltextSize
	// reported says that the operator was told that the copy went, and not yet that one is
	// there again (tellLocked).
	reported bool
	// populating is what was last told of the index (settleLocked).
	populating bool
}

// fulltextSize is about how much memory a full copy of an index takes, as far as it is known.
// It belongs to the index and not to one of its copies: those for limited rights come and go
// with each question while memory is short, and the next one has to know it all the same.
type fulltextSize struct {
	bytes    int64
	declared func() any
}

// fulltextSizeKey names an index: a declaration, and for what needs none its name.
type fulltextSizeKey struct {
	name        string
	declaration any
}

// present reports whether scope belongs to what the schema declares now. The owner looks at
// that when a question comes (hold), when it has waited for the copy (take), and before a
// copy is made for it (makeRoom). Nobody else has to.
func (scope *FulltextDocumentScope) present() bool {
	return scope.Declared == nil || scope.Declared() == scope.Declaration
}

func (r *fulltextRegistration) of(scope *FulltextDocumentScope) bool {
	return r.declaration == scope.Declaration && r.definition == scope.Definition && r.relationships == scope.Relationships && slices.Equal(r.labels, scope.NodeLabels)
}

// register returns the registration of scope's index under name, after it has ended
// every one whose declaration is gone. It returns nil if that is the case for scope
// itself.
func (o *fulltextDocumentOwner) register(scope *FulltextDocumentScope, name string) *fulltextRegistration {
	o.changes.Lock()
	defer o.changes.Unlock()
	o.endUndeclaredLocked()
	return o.registerLocked(scope, name)
}

// hold is register for a question: it takes hold of the copy in the same step, so that
// nobody gives it up in between. done ends that. While memory is short a copy for limited
// rights ends with its last question: nobody else can use it.
func (o *fulltextDocumentOwner) hold(scope *FulltextDocumentScope, name string) (r *fulltextRegistration, done func(), err error) {
	o.changes.Lock()
	defer o.changes.Unlock()
	o.endUndeclaredLocked()
	if r = o.registerLocked(scope, name); r == nil {
		return nil, nil, ErrFulltextIndexChanged
	}
	r.users++
	return r, func() {
		o.changes.Lock()
		r.users--
		r.usedLocked()
		if r.policy {
			o.capPolicyViewsLocked()
		}
		o.changes.Unlock()
		if r.policy {
			o.cache.Look()
		}
	}, nil
}

// take waits until a question has the copy to itself. done ends that (leaveEmpty).
func (o *fulltextDocumentOwner) take(ctx context.Context, scope *FulltextDocumentScope, projection *fulltextDocumentProjection) (done func(), err error) {
	select {
	case projection.lease <- struct{}{}:
	case <-ctx.Done():
		o.leaveEmpty(projection, false)
		return nil, ctx.Err()
	}
	done = func() { o.leaveEmpty(projection, true); <-projection.lease }
	if err = ctx.Err(); err == nil && !scope.present() {
		err = ErrFulltextIndexChanged
	}
	if err != nil {
		done()
		return nil, err
	}
	return done, nil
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
		key := fulltextSizeKey{scope.Name, scope.Declaration}
		if r.size = o.sizes[key]; r.size == nil {
			r.size = &fulltextSize{declared: scope.Declared}
			o.sizes[key] = r.size
		}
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
	maps.DeleteFunc(o.sizes, func(key fulltextSizeKey, size *fulltextSize) bool {
		return size.declared != nil && size.declared() != key.declaration
	})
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
		if r.policy {
			o.capPolicyViewsLocked()
		}
	}
	return r.projection
}

func (o *fulltextDocumentOwner) endLocked(r *fulltextRegistration) {
	if o.registrations[r.name] != r {
		return
	}
	delete(o.registrations, r.name)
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

func (r *fulltextRegistration) usedLocked() { r.usedAt = time.Now() }

// madeLocked notes that the copy of r was made just now, and how long that took.
func (r *fulltextRegistration) madeLocked(took time.Duration) {
	r.cost = took
	r.usedLocked()
}

// sizedLocked notes about how much memory the copy of r holds (fulltextCopyBytes). The shared
// one holds everything, so it tells the size of the index. One for limited rights may hold
// less: it can only show that the index is larger than was known.
func (r *fulltextRegistration) sizedLocked(bytes int64) {
	r.bytes = bytes
	if !r.policy || bytes > r.size.bytes {
		r.size.bytes = bytes
	}
}

// expectLocked notes whether the service is going to prepare the first copy of r.
func (o *fulltextDocumentOwner) expectLocked(r *fulltextRegistration, expected bool) {
	r.expected = expected
	o.settleLocked(r)
}

// mayGoLocked is the one rule for giving up the copy of r, or its preparation ahead of a
// question, when memory is short. It saves memory only if no question uses it. Of those
// that nobody uses at this moment, only the shared copy that was used last (lastUsedLocked)
// is spared for as long as it takes to make it again, and for fulltextUnusedAtLeast: while
// questions come, each of them would need it, and a small copy would come and go with every
// one. Sparing more of them would keep several copies that do not fit together, and a view
// for limited rights is of no use to anybody else. If room is wanted for a corpus that a
// question needs now, or for a request that has its room by that, the spared one goes too.
func (r *fulltextRegistration) mayGoLocked(now time.Time, wanted bool, last *fulltextRegistration) bool {
	return r.projection != nil && r.users == 0 && (wanted || r != last || now.Sub(r.usedAt) > max(r.cost, fulltextUnusedAtLeast))
}

// lastUsedLocked is the shared copy that is in use, or was used last.
func (o *fulltextDocumentOwner) lastUsedLocked() (last *fulltextRegistration) {
	for _, r := range o.registrations {
		if r.projection == nil || r.policy {
			continue
		}
		if last == nil || cmp.Or(min(r.users, 1)-min(last.users, 1), r.usedAt.Compare(last.usedAt)) > 0 {
			last = r
		}
	}
	return last
}

// makeRoom has what nobody uses go before a question has a copy of an index made, shared, for
// limited rights or for this question alone, if there is no room for a full one. As long as
// no copy of the index has told its size (fulltextSize), any room will do. room reports
// whether a copy for limited rights may be kept. It returns ErrFulltextIndexChanged if the
// index is not declared any more by then: no copy is made from an old definition.
func (o *fulltextDocumentOwner) makeRoom(scope *FulltextDocumentScope) (room bool, err error) {
	o.changes.Lock()
	var bytes int64
	if size := o.sizes[fulltextSizeKey{scope.Name, scope.Declaration}]; size != nil {
		bytes = size.bytes
	}
	o.changes.Unlock()
	room = o.cache.MakeRoom(bytes)
	if !scope.present() {
		return false, ErrFulltextIndexChanged
	}
	return room, nil
}

// readOriginal answers a question from a copy that is made for it alone.
func (o *fulltextDocumentOwner) readOriginal(ctx context.Context, acquisition *fulltextAcquisition, scope *FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) error {
	if _, err := o.makeRoom(scope); err != nil {
		return err
	}
	return readFulltextOriginal(ctx, acquisition, *scope, build, read)
}

// forget ends the registration of a copy that failed, so that the next read begins anew.
func (o *fulltextDocumentOwner) forget(projection *fulltextDocumentProjection) {
	o.changes.Lock()
	if o.holdsLocked(projection) {
		o.endLocked(projection.registration)
	}
	o.changes.Unlock()
}

// leaveEmpty takes out a copy that holds nothing and that no other question waits for. The
// caller holds the lease, or never got it: then somebody else has it, and looks itself.
func (o *fulltextDocumentOwner) leaveEmpty(projection *fulltextDocumentProjection, leased bool) {
	if !leased {
		select {
		case projection.lease <- struct{}{}:
			defer func() { <-projection.lease }()
		default:
			return
		}
	}
	if projection.view != nil {
		return
	}
	o.changes.Lock()
	defer o.changes.Unlock()
	if r := projection.registration; r.users <= 1 && o.holdsLocked(projection) {
		if r.policy {
			o.endLocked(r)
		} else {
			o.detachLocked(r)
		}
	}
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
			o.expectLocked(r, !r.served)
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
