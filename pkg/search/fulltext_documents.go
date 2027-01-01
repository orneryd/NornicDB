// Author: Codex implementation lane, 2026-10-26 (NOR-148).
// Author of change relevance: #1683 lane (Claude), 2026-10-30 (NOR-148).
// Author of change relevance: #1683 review-correction lane (DeepSeek), 2026-11-02 (NOR-148).
package search

import (
	"context"
	"errors"
	"iter"
	"maps"
	"slices"
	"strings"
	"sync"
	"weak"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// FulltextDocument is an immutable document supplied by a query dialect. The
// service owns its maintenance; the dialect owns its existing matching/scoring.
// Text is the canonical scoring body, and Value holds the dialect's field view.
type FulltextDocument struct {
	Text   string
	Tokens int
	Value  any
	// MatchFields aliases the immutable normalized field view used by the dialect.
	// Literal exclusion includes these fields as well as Text; exact matching and
	// scoring remain the dialect's responsibility. No copied field map is needed.
	MatchFields map[string]string
	// RetainedBytes forecasts the dialect field representation, including Text.
	// Zero uses the body plus a document header for generic consumers.
	RetainedBytes int64
}

// same reports whether d and other are the same document to every reader. The field
// view must be there to compare a Value by.
func (d *FulltextDocument) same(other *FulltextDocument) bool {
	return d.Text == other.Text && d.Tokens == other.Tokens && maps.Equal(d.MatchFields, other.MatchFields) &&
		(d.MatchFields != nil || d.Value == nil && other.Value == nil)
}

// FulltextDocumentBuilder adapts a stored node or relationship to a dialect's
// document. Exactly one argument is non-nil. A nil result excludes the entity.
type FulltextDocumentBuilder func(*storage.Node, *storage.Edge) *FulltextDocument

// FulltextDocumentScope describes one schema projection and its read view.
// Fresh selects a request-scoped view for time-dependent visibility.
type FulltextDocumentScope struct {
	Name, Definition string
	// PolicyRequest and PolicySource permit a bounded retained projection of
	// this principal's readable corpus. The request itself is never retained.
	PolicyRequest *auth.FineGrainedRequest
	PolicySource  storage.Engine
	// NodeLabels limits population to the union of these label indexes.
	// Membership remains the dialect builder's responsibility.
	NodeLabels []string
	// Properties names what the builder reads. A copy is then prepared from
	// these properties alone; nil reads whole nodes.
	Properties []string
	// QueryNodes returns row metadata without decoding stored chunk vectors.
	QueryNodes    bool
	Relationships bool
	Fresh         bool
	Ordered       bool
	// EntityRows asks for request-scoped output images, independently of the
	// retained scoring representation. Images never survive the request lease.
	EntityRows bool
	// Declaration is what the schema holds of the index, compared by identity, and
	// Declared tells what it holds now: another one after the index was dropped and
	// created again, whatever its definition. A corpus lives no longer than its
	// declaration. Without Declared nobody ends it but its owner.
	Declaration any
	Declared    func() any
	// Candidate reports whether an entity image can be one of the
	// projection's documents; the builder returns nil for every other image.
	// Nil takes every image for one.
	Candidate func(*storage.Node, *storage.Edge) bool
}

type fulltextDocumentView struct {
	engine        storage.Engine
	relationships bool
	queryNodes    bool
	nodeLabels    []string
	build         FulltextDocumentBuilder
	fulltextContents
	prepared      bool // by the service, which alone does what goes over all documents (tidy)
	graph         uint64
	publication   storage.PublishedEntityCut
	events        uint64
	initialized   bool
	order         []string
	orderDirty    bool
	images        map[*FulltextDocument]fulltextDocumentChange
	captureImages bool
}

// fulltextContents is the documents of a view and all that is derived from them. It is
// always complete: a change of one document is done or not (replace), and work over all
// of them is done beside it and put in as a whole (tidy). Whatever ends such work, the
// next question finds every document.
type fulltextContents struct {
	rows      []*FulltextDocument
	documents map[string]*FulltextDocument
	// frequencies holds only the most recent requested term set's body
	// document counts, so its size is one query's unique terms. Any document
	// replacement or reset drops it.
	frequencies   []fulltextFrequency
	literals      *fulltextLiteralIndex
	tokens        int64
	bodyBytes     int64
	retiredWeight int64
	retainedBytes int64
}

// FulltextDocuments presents either leased complete statistics or an ordered
// acquisition for this request. The service owns the read context it accepts
// and supplies it to the read callback; callers must not retain this value or
// mutate documents.
type FulltextDocuments struct {
	view          *fulltextDocumentView
	acquisition   fulltextAcquisition
	snapshot      storage.EntityReadSnapshot
	policyGraph   storage.GraphMutationVersionProvider
	policyVersion uint64
}

// Count and AverageLength describe the complete scoped corpus, before limits
// and eligibility filtering, as required by the dialect's score calculation.
func (d FulltextDocuments) Count() int { return d.view.documentCount() }
func (d FulltextDocuments) AverageLength() float64 {
	if d.Count() == 0 {
		return 100
	}
	return float64(d.view.tokens) / float64(d.Count())
}

// Each supplies every scoring document to the dialect's existing evaluator on
// the caller's context, and returns its cancellation or the visit's error.
// Body counts are never a substitute for the evaluator's field population.
func (d FulltextDocuments) Each(ctx context.Context, visit func(string, *FulltextDocument) error) error {
	return untilCancelled(ctx, d.view.scoringDocuments(), visit)
}

// scoringDocuments enumerates the view's representation: temporary rows, the
// retained corpus in its original order, or the retained map after an
// incremental change, whose order is no longer known. An ID in the original
// order may have lost its document during population.
func (v *fulltextDocumentView) scoringDocuments() iter.Seq2[string, *FulltextDocument] {
	if !v.temporary() && v.orderDirty {
		return maps.All(v.documents)
	}
	return func(yield func(string, *FulltextDocument) bool) {
		for i, id := range v.order {
			doc := v.documents[id]
			if v.temporary() {
				doc = v.rows[i]
			}
			if doc != nil && !yield(id, doc) {
				return
			}
		}
	}
}

// VisitNodes and VisitEdges carry the caller's context and stop directly into
// the issued native/fallback reader.
func (d FulltextDocuments) VisitNodes(ctx context.Context, visit func(*storage.Node) error) error {
	return d.acquisition.visitNodes(ctx, visit)
}
func (d FulltextDocuments) VisitEdges(ctx context.Context, visit func(*storage.Edge) error) error {
	return d.acquisition.visitEdges(ctx, visit)
}

// fulltextFrequency is one requested term's body document frequency.
type fulltextFrequency struct {
	term  string
	count int
}

// BodyDocumentFrequencies counts the scoring documents whose body literally
// contains each requested term, exactly as the release's strings.Contains
// predicate does. Retained literal signatures narrow possible bodies before
// that exact check; small/request-local corpora use one shared counting pass.
// Short and empty terms retain the same predicate. Every visited document and
// posting block observes cancellation. A failure returns no counts at all.
//
// The view keeps the most recent term set's counts, bounded by one query's
// unique terms, and reuses them only for exactly that term set. The returned
// map belongs to the caller; the retained copy is private, and changing the
// result never changes it.
func (d FulltextDocuments) BodyDocumentFrequencies(ctx context.Context, terms []string) (map[string]int, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	requested, counts := make([]string, 0, len(terms)), make(map[string]int, len(terms))
	for _, term := range terms {
		if _, duplicate := counts[term]; duplicate {
			continue
		}
		counts[term] = 0
		requested = append(requested, term)
	}
	if len(d.view.frequencies) == len(requested) {
		sameTerms := true
		for _, entry := range d.view.frequencies {
			if _, exists := counts[entry.term]; !exists {
				sameTerms = false
				break
			}
		}
		if sameTerms {
			for _, entry := range d.view.frequencies {
				counts[entry.term] = entry.count
			}
			return counts, nil
		}
	}
	if d.view.temporary() || len(d.view.documents) < 128 {
		if err := untilCancelled(ctx, d.view.scoringDocuments(), func(_ string, document *FulltextDocument) error {
			for _, term := range requested {
				if strings.Contains(document.Text, term) {
					counts[term]++
				}
			}
			return nil
		}); err != nil {
			return nil, err
		}
	} else {
		for _, term := range requested {
			selector := FulltextLiteralSelector{Op: FulltextLiteral, Text: term}
			if err := ReadFulltextCandidates(ctx, d, selector, FulltextLiteralTree{}, func(_ string, document *FulltextDocument) error {
				if strings.Contains(document.Text, term) {
					counts[term]++
				}
				return nil
			}); err != nil {
				return nil, err
			}
		}
	}

	// Retain the counts only with a view this service keeps, and clone the terms
	// so that set never keeps a larger query buffer alive.
	if !d.view.temporary() {
		frequencies := make([]fulltextFrequency, 0, len(requested))
		for _, term := range requested {
			frequencies = append(frequencies, fulltextFrequency{term: strings.Clone(term), count: counts[term]})
		}
		d.view.frequencies = frequencies
	}
	return counts, nil
}

// fulltextFrequencyBytes estimates a retained frequency set: one entry per term
// (a string header and a count) plus the cloned term text.
func fulltextFrequencyBytes(frequencies []fulltextFrequency) int64 {
	var bytes int64
	for _, entry := range frequencies {
		bytes += int64(len(entry.term)) + 24
	}
	return bytes
}

// temporary reports a request-scoped view: rows in order, with no retained
// documents.
func (v *fulltextContents) temporary() bool { return v.documents == nil }

// documentCount is the number of documents of either representation.
func (v *fulltextContents) documentCount() int {
	if v.temporary() {
		return len(v.rows)
	}
	return len(v.documents)
}

func (v *fulltextContents) replace(ctx context.Context, id string, doc *FulltextDocument) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.literals != nil {
		if err := v.literals.replace(ctx, id, doc, nil); err != nil {
			return err
		}
	}
	// Every replacement changes the corpus, so any retained term set described
	// the previous corpus and is not these documents' counts.
	v.frequencies = nil
	if previous := v.documents[id]; previous != nil {
		v.retainedBytes -= fulltextDocumentBytes(previous)
		v.tokens -= int64(previous.Tokens)
		v.bodyBytes -= int64(len(previous.Text))
		v.retiredWeight += int64(len(previous.Text)) + 1
		delete(v.documents, id)
	}
	if doc == nil {
		return nil
	}
	if v.temporary() {
		v.rows = append(v.rows, doc)
	} else {
		v.documents[id] = doc
	}
	v.tokens += int64(doc.Tokens)
	v.retainedBytes += fulltextDocumentBytes(doc)
	v.bodyBytes += int64(len(doc.Text))
	return nil
}

type fulltextDocumentProjection struct {
	// A projection lease is cancellable and never serializes another index's
	// population. Only its holder accesses view, history and corpus.
	lease   chan struct{}
	view    *fulltextDocumentView
	history *storage.PublishedEntityChanges
	corpus  fulltextCorpusScope
	// registration is the index it is the copy of.
	registration *fulltextRegistration

	// The owner's changes protects the rest. It is used where storage keeps a record
	// of the published changes (readRecordedFulltextDocuments).
	generation uint64 // counts the installed copies
	preparing  *fulltextPreparation
	// record is history, for the owner to ask how many changes wait. From
	// fulltextFollowFrom on the service follows them itself (following), so that
	// no question finds the work of an hour.
	record *storage.PublishedEntityChanges
	// again says that the service has to look once more after this round.
	following, again bool
	// stopFollowing ends the round under way when the copy is taken out.
	stopFollowing context.CancelFunc
}

type fulltextDocumentOwner struct {
	// Retention needs shutdown observation and reporting, not access to the
	// service's independently owned mutable vector-serving state.
	closed           <-chan struct{}
	reportTransition func(FulltextRetentionStatus, bool)
	follow           func(*fulltextDocumentProjection) bool
	transitions      []fulltextRetentionTransition
	reporting        bool
	cache            *memory.RetainedCache
	// changes protects the registrations (fulltext_registration.go) and what belongs to
	// them. No storage scan or query evaluation runs under this mutex.
	changes       sync.Mutex
	registrations map[string]*fulltextRegistration
	policyOrder   []string
	stateRevision uint64 // FulltextStateRevision
	// events counts the delivered storage events, and namespaceReset is the last
	// one that emptied a namespace: a view from before it is of no use.
	events           uint64
	namespaceReset   uint64
	subscribed       bool
	subscriptionOnce sync.Once
}

func newFulltextDocumentOwner() *fulltextDocumentOwner {
	return &fulltextDocumentOwner{registrations: make(map[string]*fulltextRegistration)}
}

func (o *fulltextDocumentOwner) subscribe(engine storage.Engine) {
	o.subscriptionOnce.Do(func() {
		// Storage subscriptions outlive a retired service. They must not retain its
		// documents or its storage view after the database drops that service.
		ref := weak.Make(o)
		// A retired owner (nil) ignores every event.
		live := func(apply func(*fulltextDocumentOwner)) {
			if owner := ref.Value(); owner != nil {
				apply(owner)
			}
		}
		changed := func() { live((*fulltextDocumentOwner).observe) }
		o.subscribed = storage.SubscribeEvents(engine, storage.EventHandlers{
			NodeCreated: func(*storage.Node) { changed() }, NodeUpdated: func(*storage.Node) { changed() }, NodeDeleted: func(storage.NodeID) { changed() },
			EdgeCreated: func(*storage.Edge) { changed() }, EdgeUpdated: func(*storage.Edge) { changed() }, EdgeDeleted: func(storage.EdgeID) { changed() },
			NamespaceReset: func(string) { live((*fulltextDocumentOwner).observeReset) },
		}) == nil
	})
}

// observe counts a storage change of either kind. Now and then it looks at how many
// changes wait for each index, by the record that knows which of them concern it.
func (o *fulltextDocumentOwner) observe() {
	o.changes.Lock()
	defer o.changes.Unlock()
	o.events++
	if o.events%fulltextFollowLook != 0 {
		return
	}
	for _, r := range o.registrations {
		if projection := r.projection; projection != nil && !projection.following && projection.preparing == nil && projection.behindLocked() {
			o.followLocked(projection, false)
		}
	}
}

// behindLocked reports whether the service has to bring the copy up to date by itself:
// much has changed, or the record does not reach back to it any more, however little
// that is.
func (p *fulltextDocumentProjection) behindLocked() bool {
	if p.record == nil {
		return false
	}
	pending, covered := p.record.Pending()
	return !covered || pending >= fulltextFollowFrom
}

// followLocked has the service follow a copy that is there, unless it is at it. Then it
// looks once more if it must, because nothing else tells it.
func (o *fulltextDocumentOwner) followLocked(projection *fulltextDocumentProjection, must bool) {
	switch {
	case projection.generation == 0 || projection.preparing != nil:
	case projection.following:
		projection.again = projection.again || must
	default:
		projection.following = o.follow(projection)
	}
}

// followSoon has the service look at a copy that nothing else tells it of: no record
// reaches back to it any more, or a question has found it untidy.
func (o *fulltextDocumentOwner) followSoon(projection *fulltextDocumentProjection) {
	o.changes.Lock()
	if o.holdsLocked(projection) {
		o.followLocked(projection, true)
	}
	o.changes.Unlock()
}

// observeReset invalidates every view, and what is being prepared: the namespace lost
// its entities. The service prepares anew the copies that were there.
func (o *fulltextDocumentOwner) observeReset() {
	o.changes.Lock()
	o.events++
	o.namespaceReset = o.events
	for _, r := range o.registrations {
		if r.projection != nil {
			r.projection.cancelPreparation()
			o.settleLocked(r)
			o.followLocked(r.projection, true)
		}
	}
	o.changes.Unlock()
}

// ReadFulltextDocuments serves a named fulltext projection from this search
// service, maintaining it from storage changes independently of query text.
// Definition is the schema's identity, including ordered fields and scope;
// changing or recreating a named index replaces its old projection.
//
// Only a committed view of the service's own database (storage.SameEventView:
// the same publisher, namespace and rows, reached only through forwarders) has a
// retained corpus, whichever view built the service. Every other view, and a
// scope with dynamic visibility, is request-scoped.
//
// Where storage records the published changes (storage.KeepsPublishedChanges), a
// read works at one snapshot: the retained corpus is brought to the snapshot's cut
// by the entities that changed since the corpus's own cut, and the rows come from
// the same snapshot (readRecordedFulltextDocuments). A store with a write-behind
// buffer has no such record. There documents come from the view's own readers, and
// an equal graph revision certifies that they may be reused; after any write the
// next read populates again.
//
// read receives the read context this service accepted for it, so cancellation
// and shutdown stay owned here and reach every follow-up read the consumer
// issues on these documents.
func (s *Service) ReadFulltextDocuments(ctx context.Context, engine storage.Engine, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) error {
	ctx, release, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	defer release()
	// Ordered consumers own a traversal, not complete corpus statistics. Their
	// stop must reach acquisition on every call, including fresh/buffered views.
	if scope.Ordered {
		return deliverFulltextDocuments(ctx, read, FulltextDocuments{acquisition: fulltextAcquisition{engine: engine, relationships: scope.Relationships, queryNodes: scope.QueryNodes, nodeLabels: scope.NodeLabels}})
	}
	acquisition := fulltextAcquisition{engine: engine, relationships: scope.Relationships, queryNodes: scope.QueryNodes, nodeLabels: scope.NodeLabels}
	if scope.PolicyRequest != nil && !scope.Fresh && scope.PolicySource != nil && storage.SameEventView(scope.PolicySource, s.engine) {
		if served, err := s.readPolicyFulltextDocuments(ctx, &acquisition, scope, build, read); served {
			return err
		}
	}
	provider, versioned := engine.(graphMutationVersionProvider)
	if scope.Fresh || !versioned || !storage.SameEventView(engine, s.engine) {
		return readFulltextOriginal(ctx, &acquisition, scope, build, read)
	}
	o := s.documentOwner()
	if o == nil {
		return storage.ErrStorageClosed
	}
	registration := o.register(&scope, scope.Name)
	if registration == nil {
		return readFulltextOriginal(ctx, &acquisition, scope, build, read)
	}
	if storage.KeepsPublishedChanges(s.engine) {
		return s.readRecordedFulltextDocuments(ctx, o, registration, &acquisition, scope, build, read)
	}
	projection := o.projectionOf(registration)
	if projection == nil {
		return readFulltextOriginal(ctx, &acquisition, scope, build, read)
	}
	defer func() {
		o.changes.Lock()
		// Cancellation may win before the lease, or immediately after it.
		// Do not pin journal history for a projection that published nothing.
		if projection.view == nil && o.holdsLocked(projection) {
			o.detachLocked(registration)
		}
		o.changes.Unlock()
	}()
	select {
	case projection.lease <- struct{}{}:
		defer func() { <-projection.lease }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The events are those of the service's own view. They cover a query view
	// only when storage proves both expose the same events, IDs and rows.
	// Only the service's own engine is ever subscribed, so a transient wrapper
	// never leaves a permanent weak callback record in storage.
	retained := !scope.Fresh && versioned && storage.SameEventView(engine, s.engine)
	budget, permitsRetention := o.cache.Admission(0, o.released(registration))
	if !permitsRetention {
		o.releaseDocuments(budget)
	}
	o.changes.Lock()
	registered := o.holdsLocked(projection)
	o.changes.Unlock()
	retained = retained && permitsRetention && registered
	if retained {
		o.subscribe(s.engine)
	}
	if !retained || !o.subscribed {
		o.changes.Lock()
		if projection.view == nil && o.holdsLocked(projection) {
			o.detachLocked(registration)
		}
		o.changes.Unlock()
		return readFulltextOriginal(ctx, &acquisition, scope, build, read)
	}
	view := projection.view
	if view == nil || !storage.SameEventView(view.engine, engine) || view.queryNodes != scope.QueryNodes {
		view = newFulltextDocumentView(scope.Relationships, build)
		view.engine = engine
		projection.view = view
	}
	graph, graphOK := provider.GraphMutationVersion()

	view.queryNodes = scope.QueryNodes
	view.nodeLabels = slices.Clone(scope.NodeLabels)
	view.captureImages = scope.EntityRows
	defer func() { view.images = nil }()
	o.changes.Lock()
	events, reset := o.events, o.namespaceReset
	o.changes.Unlock()
	atGraph := func() bool {
		end, ok := provider.GraphMutationVersion()
		return ok && end == graph
	}
	stable := graphOK && atGraph()
	unchanged := stable && storage.ReadPublicationSettled(engine) && view.initialized && reset <= view.events && graph == view.graph
	// The canonical capture is request-local. A short revision certificate
	// admits retained scoring inputs for it; no timestamp or entity survives
	// this read. Full populations still use the original native/fallback reader.
	var snapshot storage.EntityReadSnapshot
	if scope.EntityRows && unchanged {
		var err error
		snapshot, err = storage.OpenEntityReadSnapshot(ctx, engine, scope.Relationships)
		if err != nil {
			o.forget(projection)
			if errors.Is(err, storage.ErrReadSnapshotUnsupported) {
				return readFulltextOriginal(ctx, &acquisition, scope, build, read)
			}
			return err
		}
		defer snapshot.Close()
	}
	// A commit during capture selects one original population immediately;
	// it never turns population into a wait for a corpus-length quiet interval.
	if snapshot != nil && (!storage.ReadPublicationSettled(engine) || !atGraph()) {
		unchanged = false
	}

	deliver := func() error {
		view.graph, view.events, view.initialized = graph, events, stable
		if err := ctx.Err(); err != nil {
			return err
		}
		return deliverFulltextDocuments(ctx, read, FulltextDocuments{view: view, snapshot: snapshot})
	}
	if unchanged {
		err = deliver()
	} else {
		err = view.populateAnd(ctx, &acquisition, false, deliver)
	}
	if err == errFulltextRowUnavailable {
		// A selected body that the captured reader cannot supply invalidates
		// reuse. One original population produces the outcome, with no retry
		// loop or new point-reader error policy in the public procedure.
		view.initialized = false
		o.forget(projection)
		return readFulltextOriginal(ctx, &acquisition, scope, build, read)
	}
	if err == nil {
		o.admitDocuments(projection, view)
	} else {
		o.forget(projection)
	}
	return err
}

func readFulltextOriginal(ctx context.Context, acquisition *fulltextAcquisition, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) error {
	view := newFulltextDocumentView(scope.Relationships, build)
	view.queryNodes = scope.QueryNodes
	view.nodeLabels = slices.Clone(scope.NodeLabels)
	view.captureImages = scope.EntityRows
	return view.populateAnd(ctx, acquisition, true, func() error {
		return deliverFulltextDocuments(ctx, read, FulltextDocuments{view: view})
	})
}

// deliverFulltextDocuments hands docs and the accepted read context to read. A
// read error is returned as is; a read that returns normally still reports the
// query's cancellation.
func deliverFulltextDocuments(ctx context.Context, read func(context.Context, FulltextDocuments) error, docs FulltextDocuments) error {
	if err := read(ctx, docs); err != nil {
		return err
	}
	return ctx.Err()
}

// populateAnd reads the whole view from the acquisition (local: as temporary rows)
// and delivers it.
func (v *fulltextDocumentView) populateAnd(ctx context.Context, acquisition *fulltextAcquisition, local bool, deliver func() error) error {
	if err := v.populate(ctx, acquisition, local); err != nil {
		return err
	}
	return deliver()
}

func newFulltextDocumentView(relationships bool, build FulltextDocumentBuilder) *fulltextDocumentView {
	return &fulltextDocumentView{relationships: relationships, build: build}
}

func (v *fulltextDocumentView) populate(ctx context.Context, acquisition *fulltextAcquisition, local bool) error {
	v.initialized = false
	v.images = nil
	v.resetDocuments(0, !local)
	v.order, v.orderDirty = nil, false
	return acquisition.each(ctx, func(node *storage.Node, edge *storage.Edge) error {
		id := ""
		if node != nil {
			id = string(node.ID)
		} else {
			id = string(edge.ID)
		}
		doc := v.build(node, edge)
		if err := v.replace(ctx, id, doc); err != nil {
			return err
		}
		if doc != nil {
			v.order = append(v.order, id)
			v.captureImage(doc, id, node, edge)
		}
		return nil
	})
}

func (v *fulltextDocumentView) refresh(ctx context.Context, changes []fulltextDocumentChange) error {
	err := untilCancelled(ctx, slices.All(changes), func(_ int, change fulltextDocumentChange) error {
		var doc *FulltextDocument
		if fulltextImageExists(change.node, change.edge) {
			doc = v.build(change.node, change.edge)
		}
		// Most writes leave the indexed text alone. The document stays then, and
		// with it everything that is derived from the corpus.
		previous := v.documents[change.id]
		if doc == nil && previous == nil {
			return nil
		}
		if doc != nil && previous != nil && previous.same(doc) {
			v.captureImage(previous, change.id, change.node, change.edge)
			return nil
		}
		v.orderDirty = true
		v.order = nil
		if err := v.replace(ctx, change.id, doc); err != nil {
			return err
		}
		if doc != nil {
			v.captureImage(doc, change.id, change.node, change.edge)
		}
		return nil
	})
	return err
}

// compacted releases hash-table capacity left by removed or replaced documents: it
// returns the same documents in a table of their own, and leaves these as they are.
// Retired work bounds the deletions; rebuilding after four resident weights
// keeps capacity proportional to resident data, including when a fixed-size
// corpus changes its vocabulary repeatedly. It reuses the sole representation
// writer and never rebuilds fields or reads storage, so the admitted rows,
// score inputs and order are unchanged. A retained frequency set describes the
// documents it counted, so this rebuild drops it and the next counting read
// fills it again.
func (v *fulltextContents) compacted(ctx context.Context) (compact fulltextContents, err error) {
	compact.resetDocuments(len(v.documents), true)
	err = untilCancelled(ctx, maps.All(v.documents), func(id string, document *FulltextDocument) error {
		return compact.replace(ctx, id, document)
	})
	return compact, err
}

func (v *fulltextContents) sparse() bool {
	return v.retiredWeight >= 4*(int64(len(v.documents))+v.bodyBytes+1)
}

// tidy does the work over all documents that a copy needs besides the documents
// themselves: it is compacted when much of it was replaced, and has its literal index.
// That is the service's work, on its own context, as reading the documents is. A question
// that finds it undone (untidy) asks the service for it, and goes without. The view
// keeps what it has until all of it is done.
func (v *fulltextDocumentView) tidy(ctx context.Context) error {
	contents := v.fulltextContents
	if contents.sparse() {
		compact, err := contents.compacted(ctx)
		if err != nil {
			return err
		}
		contents = compact
	}
	if err := contents.buildLiterals(ctx); err != nil {
		return err
	}
	v.fulltextContents = contents
	return nil
}

func (v *fulltextDocumentView) untidy() bool {
	return v.sparse() || v.literals == nil && v.literalsPay()
}

func (v *fulltextContents) resetDocuments(capacity int, retained bool) {
	v.rows, v.documents = nil, nil
	if retained {
		v.documents = make(map[string]*FulltextDocument, capacity)
	}
	v.frequencies = nil
	v.literals = nil
	v.tokens, v.bodyBytes, v.retiredWeight = 0, 0, 0
	v.retainedBytes = 0
}

// fulltextImageExists reports whether a change carries an entity image; a
// change without one is a deletion.
func fulltextImageExists(node *storage.Node, edge *storage.Edge) bool {
	return node != nil || edge != nil
}
