package search

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A retained full-text corpus over a store that records its published changes.
//
// The corpus is always exactly what one published cut of the store holds. It is
// read whole from a snapshot at its first cut, and every later read brings it to
// the cut of its own snapshot by reading the entities the record names between the
// two. Commits that are published meanwhile belong to the next cut, so neither a
// read nor a preparation waits for a quiet moment or is lost to a write.
//
// Reading a whole corpus is the service's work and not a request's: a request that
// finds no usable corpus waits for it, within its own limit. So is all other work over
// every document of a corpus (tidy).

const (
	// fulltextPreparationStep is after how many entities a preparation tells how far
	// it is.
	fulltextPreparationStep = 1024
	// fulltextReadAttempts is how often a read looks for a corpus: one that is there,
	// one it waited for, and one more after a preparation that was retired.
	fulltextReadAttempts = 3
	// fulltextChangeStep is how many changed entities are read before they are
	// applied, which bounds the bodies held at a time.
	fulltextChangeStep = 1024
	// fulltextPreparationRounds and fulltextPreparationClose end the catching up
	// of a new corpus: what is left then is the next read's ordinary work.
	fulltextPreparationRounds = 8
	fulltextPreparationClose  = 256
	// fulltextFollowFrom is how many changes the service leaves to the next
	// question. They take it some tens of milliseconds.
	fulltextFollowFrom = 1024
	// fulltextFollowLook is after how many storage events it looks.
	fulltextFollowLook = 64
	// fulltextFollowPause is the least pause between two rounds of following an
	// index; the pause is as long as the round before it. Each index is followed by
	// itself, so several of them can be at work at a time.
	fulltextFollowPause = 250 * time.Millisecond
)

var (
	errFulltextRetired      = errors.New("search: the full-text corpus is no longer wanted")
	errFulltextRecordPassed = errors.New("search: more entities changed than the record of changes holds")
)

// fulltextPreparation is one whole read of a corpus. err may be read after done.
type fulltextPreparation struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	// read counts the entities that were read, of about expected.
	read, expected atomic.Int64
}

// retired reports whether the preparation, which has ended, was ended by its owner: its
// copy was taken out (fulltextDocumentOwner.detachLocked), or is to be read anew.
func (p *fulltextPreparation) retired() bool {
	return errors.Is(p.err, errFulltextRetired) || errors.Is(p.err, context.Canceled)
}

// share is how much of the work is done, in per cent.
func (p *fulltextPreparation) share() float64 {
	read, expected := p.read.Load(), p.expected.Load()
	if expected <= 0 {
		return 0
	}
	return min(99, 100*float64(read)/float64(expected))
}

// fulltextCorpusScope is what a corpus is prepared from: the scope without the
// request it came with.
type fulltextCorpusScope struct {
	name          string
	relationships bool
	labels        []string
	properties    []string
	candidate     func(*storage.Node, *storage.Edge) bool
	build         FulltextDocumentBuilder
}

func (s *Service) readRecordedFulltextDocuments(ctx context.Context, o *fulltextDocumentOwner, registration *fulltextRegistration, acquisition *fulltextAcquisition, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) error {
	original := func() error { return readFulltextOriginal(ctx, acquisition, scope, build, read) }
	// The event queue is asked only for the reset of a namespace, which removes
	// entities without naming them.
	o.subscribe(s.engine)
	if !o.subscribed {
		return original()
	}
	for range fulltextReadAttempts {
		if budget, permitted := o.cache.Admission(0, o.released(registration)); !permitted {
			o.releaseDocuments(budget)
			return original()
		}
		projection := o.projectionOf(registration)
		if projection == nil {
			return ErrFulltextIndexChanged
		}
		served, generation, err := s.serveRecordedCorpus(ctx, o, projection, acquisition, &scope, read)
		if err == errFulltextRowUnavailable || errors.Is(err, storage.ErrReadSnapshotUnsupported) {
			return original()
		}
		if served || err != nil {
			o.dropUnprepared(projection)
			return err
		}
		preparation := s.prepareFulltextCorpus(o, projection, generation, corpusOf(&scope, build))
		if preparation == nil {
			continue // the copy was taken out meanwhile, or the service stops
		}
		waiting := time.Now()
		select {
		case <-preparation.done:
			index, _ := fulltextRetentionIdentity(scope.Name)
			queryprofile.Access(ctx, queryprofile.KindFulltextIndexWait, fmt.Sprintf("%s: waited %d ms until the index was prepared", index, time.Since(waiting).Milliseconds())).Add(0, 0)
		case <-ctx.Done():
			return ctx.Err()
		}
		if preparation.err != nil && (!preparation.retired() || o.released(registration)) {
			// This read meets the same failure, and reports it, or it answers. What was
			// released for want of memory is not read again for it either.
			return original()
		}
	}
	// What was prepared was of no use any more each time. This read answers for
	// itself, and the next one asks again.
	return original()
}

// countCandidates is about how many entities a preparation reads. A count that fails
// leaves the share of the work unknown, and nothing else.
func countCandidates(ctx context.Context, engine storage.Engine, scope fulltextCorpusScope) (count int64) {
	add := func(n int64, err error) {
		if err == nil {
			count += n
		}
	}
	switch {
	case scope.relationships: // all of them are read
		add(engine.EdgeCount(ctx))
	case len(scope.labels) == 0:
		add(engine.NodeCount(ctx))
	default:
		counter, ok := engine.(storage.LabelStatsEngine)
		for _, label := range scope.labels {
			if ok {
				add(counter.NodeCountByLabel(ctx, label))
			}
		}
	}
	return count
}

// StorageEngine is the storage of the database this service searches.
func (s *Service) StorageEngine() storage.Engine { return s.engine }

// PrepareFulltextDocuments has the service read the corpus of scope before anybody
// asks for it, and returns when it is ready. It does nothing where the corpus is there,
// where the store keeps no record of its changes, where the index is not declared any
// more, and while memory is short: a corpus that was released waits for a question.
func (s *Service) PrepareFulltextDocuments(ctx context.Context, scope FulltextDocumentScope, build FulltextDocumentBuilder) error {
	ctx, release, err := s.beginRead(ctx)
	if err != nil {
		return err
	}
	defer release()
	o := s.documentOwner()
	if o == nil {
		return storage.ErrStorageClosed
	}
	registration := o.register(&scope, scope.Name)
	if registration == nil {
		return nil
	}
	defer func() {
		// A caller that gives up has settled nothing: the service still comes to it.
		if ctx.Err() == nil {
			o.changes.Lock()
			registration.expected = false
			o.settleLocked(registration)
			o.changes.Unlock()
		}
	}()
	if !storage.KeepsPublishedChanges(s.engine) {
		return nil
	}
	if o.subscribe(s.engine); !o.subscribed {
		return nil
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, permitted := o.cache.Admission(0, o.released(registration)); !permitted || o.released(registration) {
			return nil
		}
		projection := o.projectionOf(registration)
		if projection == nil {
			return nil
		}
		o.changes.Lock()
		generation := projection.generation
		o.changes.Unlock()
		if generation > 0 {
			return nil
		}
		preparation := s.prepareFulltextCorpus(o, projection, generation, corpusOf(&scope, build))
		if preparation == nil {
			o.dropUnprepared(projection)
			return nil
		}
		select {
		case <-preparation.done:
			// One that was ended begins anew if the index still wants it: the database
			// was emptied meanwhile.
			if !preparation.retired() {
				return preparation.err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func corpusOf(scope *FulltextDocumentScope, build FulltextDocumentBuilder) fulltextCorpusScope {
	return fulltextCorpusScope{
		name: scope.Name, relationships: scope.Relationships,
		labels: slices.Clone(scope.NodeLabels), properties: slices.Clone(scope.Properties), candidate: scope.Candidate, build: build,
	}
}

// cancelPreparation ends the preparation under way. Whoever waits for it is told, and
// looks again (readRecordedFulltextDocuments). It is called with changes held.
func (p *fulltextDocumentProjection) cancelPreparation() {
	if p.preparing != nil {
		p.preparing.cancel()
		p.preparing = nil
	}
}

// passed drops a corpus the record does not reach back to, and says so if the copy
// is still held. The record goes on from now, so that it neither keeps old
// changes for nobody nor has to begin anew. The caller holds the lease.
func (s *Service) passed(o *fulltextDocumentOwner, projection *fulltextDocumentProjection) {
	o.changes.Lock()
	held := o.holdsLocked(projection)
	o.changes.Unlock()
	if held {
		s.reportFulltextRecordPassed(projection.registration.name, projection.view.documentCount())
		projection.history.Advance(projection.history.Cut())
	}
	projection.view, projection.history = nil, nil
}

// serveRecordedCorpus answers from the retained corpus at a snapshot of its own. It
// reports false when there is no corpus that can be brought to that snapshot, and
// which generation of the projection it saw.
func (s *Service) serveRecordedCorpus(ctx context.Context, o *fulltextDocumentOwner, projection *fulltextDocumentProjection, acquisition *fulltextAcquisition, scope *FulltextDocumentScope, read func(context.Context, FulltextDocuments) error) (served bool, generation uint64, err error) {
	select {
	case projection.lease <- struct{}{}:
		defer func() { <-projection.lease }()
	case <-ctx.Done():
		return false, 0, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return false, 0, err
	}
	snapshot, err := storage.OpenPublishedEntitySnapshot(ctx, acquisition.engine, scope.Relationships)
	if err != nil {
		return false, 0, err
	}
	defer snapshot.Close()
	o.changes.Lock()
	held, namespaceReset := o.holdsLocked(projection), o.namespaceReset
	generation = projection.generation
	o.changes.Unlock()
	view, history := projection.view, projection.history
	if view == nil {
		return false, generation, nil
	}
	if !held || namespaceReset > view.events {
		projection.view, projection.history = nil, nil
		return false, generation, nil
	}
	nodes, edges, complete := history.Between(view.publication, snapshot.PublishedCut())
	if !complete {
		s.passed(o, projection)
		return false, generation, nil
	}
	view.queryNodes = scope.QueryNodes
	// From here on the copy is another one, whatever becomes of this read: its memory is
	// accounted for at the end, and the service is asked now for what the changes need.
	defer o.admitDocuments(projection, view)
	err = view.catchUp(ctx, s.lifecycleCtx, snapshot, scope.Candidate, nodes, edges)
	if view.untidy() {
		o.followSoon(projection)
	}
	if err != nil {
		return false, generation, err
	}
	view.publication = snapshot.PublishedCut()
	history.Advance(view.publication)
	if err := deliverFulltextDocuments(ctx, read, FulltextDocuments{view: view, acquisition: *acquisition, snapshot: snapshot}); err != nil {
		return false, generation, err
	}
	return true, generation, nil
}

// catchUp applies the changed entities as the snapshot has them. They are read for
// ctx and applied for the owner of the view, so that a request that gives up leaves
// every document whole. What it applied before that is applied once more by the next
// read, because the view's cut has not moved.
func (v *fulltextDocumentView) catchUp(ctx, owner context.Context, snapshot storage.PublishedEntitySnapshot, candidate func(*storage.Node, *storage.Edge) bool, nodes []storage.NodeID, edges []storage.EdgeID) error {
	acquisition := fulltextAcquisition{snapshot: snapshot, relationships: v.relationships}
	for len(nodes)+len(edges) > 0 {
		nodeStep, edgeStep := nodes[:min(len(nodes), fulltextChangeStep)], edges[:min(len(edges), fulltextChangeStep)]
		nodes, edges = nodes[len(nodeStep):], edges[len(edgeStep):]
		changes, err := acquisition.acquireChanges(ctx, nodeStep, edgeStep)
		if err != nil {
			return err
		}
		changes = slices.DeleteFunc(changes, func(change fulltextDocumentChange) bool {
			return v.documents[change.id] == nil && (!fulltextImageExists(change.node, change.edge) || candidate != nil && !candidate(change.node, change.edge))
		})
		if err := v.refresh(owner, changes); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// prepareFulltextCorpus returns the preparation of projection's corpus: the one
// under way, or a new one. A caller that saw an older generation than there is now
// gets a finished one, because a corpus was installed since it looked. It returns nil
// when the copy was taken out, or the service stops.
func (s *Service) prepareFulltextCorpus(o *fulltextDocumentOwner, projection *fulltextDocumentProjection, seen uint64, scope fulltextCorpusScope) *fulltextPreparation {
	o.changes.Lock()
	defer o.changes.Unlock()
	if !o.holdsLocked(projection) {
		return nil
	}
	if projection.preparing != nil {
		return projection.preparing
	}
	if projection.generation != seen {
		done := make(chan struct{})
		close(done)
		return &fulltextPreparation{done: done}
	}
	ctx, cancel := context.WithCancel(s.lifecycleCtx)
	preparation := &fulltextPreparation{cancel: cancel, done: make(chan struct{})}
	if !s.RunBackgroundTask(func() {
		defer cancel()
		preparation.err = s.readFulltextCorpus(ctx, o, projection, preparation, scope)
		o.changes.Lock()
		if projection.preparing == preparation {
			projection.preparing = nil
			o.settleLocked(projection.registration)
		}
		o.changes.Unlock()
		close(preparation.done)
		o.dropUnprepared(projection)
	}) {
		cancel()
		return nil
	}
	projection.preparing = preparation
	o.settleLocked(projection.registration)
	return preparation
}

// readFulltextCorpus reads a whole corpus at one cut, brings it near the present and
// installs it.
func (s *Service) readFulltextCorpus(ctx context.Context, o *fulltextDocumentOwner, projection *fulltextDocumentProjection, preparation *fulltextPreparation, scope fulltextCorpusScope) error {
	history, err := storage.NewPublishedEntityChanges(s.engine, scope.relationships, scope.labels...)
	if err != nil {
		return err
	}
	if history == nil {
		return storage.ErrReadSnapshotUnsupported
	}
	history.Hold(true)
	installed := false
	defer func() {
		if history.Hold(false); !installed {
			history.Close()
		}
	}()
	if err := history.WaitCovered(ctx); err != nil {
		return err
	}
	view := newFulltextDocumentView(scope.relationships, scope.build)
	view.engine, view.nodeLabels = s.engine, scope.labels
	o.changes.Lock()
	view.events = o.events
	o.changes.Unlock()
	view.resetDocuments(0, true)
	view.orderDirty, view.prepared = true, true
	preparation.expected.Store(countCandidates(ctx, s.engine, scope))
	if err := view.readWhole(ctx, scope, func(read int) { preparation.read.Store(int64(read)) }); err != nil {
		return err
	}
	for range fulltextPreparationRounds {
		changed, err := view.follow(ctx, s.engine, history, scope)
		if err == errFulltextRecordPassed {
			s.reportFulltextRecordPassed(scope.name, view.documentCount())
		}
		if err != nil {
			return err
		}
		if changed < fulltextPreparationClose {
			break
		}
	}
	select {
	case projection.lease <- struct{}{}:
		defer func() { <-projection.lease }()
	case <-ctx.Done():
		return ctx.Err()
	}
	o.changes.Lock()
	installed = o.holdsLocked(projection) && projection.preparing == preparation
	if installed {
		projection.generation++
		if projection.record != nil {
			projection.record.Close()
		}
		projection.record, projection.preparing = history, nil
		history.OnLost(func() { o.followSoon(projection) })
		projection.registration.expected, projection.registration.served = false, true
		o.settleLocked(projection.registration)
	}
	o.changes.Unlock()
	if !installed {
		return errFulltextRetired
	}
	projection.view, projection.history, projection.corpus = view, history, scope
	o.admitDocuments(projection, view)
	return nil
}

// readWhole fills an empty view with the documents of one published cut.
func (v *fulltextDocumentView) readWhole(ctx context.Context, scope fulltextCorpusScope, progress func(read int)) error {
	snapshot, err := storage.OpenPublishedEntitySnapshot(ctx, v.engine, v.relationships)
	if err != nil {
		return err
	}
	defer snapshot.Close()
	acquisition := fulltextAcquisition{snapshot: snapshot, relationships: v.relationships, nodeLabels: scope.labels, properties: scope.properties}
	seen := 0
	err = acquisition.each(ctx, func(node *storage.Node, edge *storage.Edge) error {
		if seen++; seen%fulltextPreparationStep == 0 {
			progress(seen)
		}
		id := ""
		if node != nil {
			id = string(node.ID)
		} else {
			id = string(edge.ID)
		}
		return v.replace(ctx, id, v.build(node, edge))
	})
	if err != nil {
		return err
	}
	v.publication = snapshot.PublishedCut()
	return nil
}

// follow brings the view to the present and reports how many entities it read. It is the
// service's round, for a new copy and for one in use, and leaves the view tidy.
func (v *fulltextDocumentView) follow(ctx context.Context, engine storage.Engine, history *storage.PublishedEntityChanges, scope fulltextCorpusScope) (int, error) {
	snapshot, err := storage.OpenPublishedEntitySnapshot(ctx, engine, v.relationships)
	if err != nil {
		return 0, err
	}
	defer snapshot.Close()
	nodes, edges, complete := history.Between(v.publication, snapshot.PublishedCut())
	if !complete {
		return 0, errFulltextRecordPassed
	}
	if err := v.catchUp(ctx, ctx, snapshot, scope.candidate, nodes, edges); err != nil {
		return 0, err
	}
	v.publication = snapshot.PublishedCut()
	history.Advance(v.publication)
	return len(nodes) + len(edges), v.tidy(ctx)
}

// followFulltextCorpus brings projection's corpus up to date in rounds, without a
// question, until few changes are left. It reports whether the service took it on, and is
// called with the owner's changes held.
func (s *Service) followFulltextCorpus(o *fulltextDocumentOwner, projection *fulltextDocumentProjection) bool {
	ctx, stop := context.WithCancel(s.lifecycleCtx)
	accepted := s.RunBackgroundTask(func() {
		defer stop()
		for {
			start := time.Now()
			followed := s.followOnce(ctx, o, projection)
			o.changes.Lock()
			held, again := o.holdsLocked(projection), projection.again
			projection.again = false
			if held && again {
				o.changes.Unlock()
				continue
			}
			if !followed || !held || !projection.behindLocked() {
				projection.following = false
				o.changes.Unlock()
				return
			}
			o.changes.Unlock()
			select {
			case <-time.After(max(fulltextFollowPause, time.Since(start))):
			case <-ctx.Done():
				return
			}
		}
	})
	if !accepted {
		stop()
		return false
	}
	projection.stopFollowing = stop
	return true
}

// followOnce is one round. A corpus whose changes the record does not hold any more, or
// from before the namespace was emptied, is prepared anew at once. A failed read leaves the corpus at its cut, for the next
// round or question.
func (s *Service) followOnce(ctx context.Context, o *fulltextDocumentOwner, projection *fulltextDocumentProjection) bool {
	select {
	case projection.lease <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	o.changes.Lock()
	held, namespaceReset, generation := o.holdsLocked(projection), o.namespaceReset, projection.generation
	o.changes.Unlock()
	view, scope := projection.view, projection.corpus
	if view == nil || !held {
		<-projection.lease
		return false
	}
	if namespaceReset > view.events {
		projection.view, projection.history = nil, nil
		<-projection.lease
		s.prepareFulltextCorpus(o, projection, generation, scope)
		return false
	}
	_, err := view.follow(ctx, s.engine, projection.history, scope)
	if err == errFulltextRecordPassed {
		s.passed(o, projection)
	} else {
		o.admitDocuments(projection, view)
	}
	<-projection.lease
	if err == errFulltextRecordPassed {
		s.prepareFulltextCorpus(o, projection, generation, scope)
	}
	return err == nil
}

func (s *Service) reportFulltextRecordPassed(name string, documents int) {
	index, relationships := fulltextRetentionIdentity(name)
	s.logEvent(context.Background(), slog.LevelWarn, localization.SearchOperatorEvent(
		"Full-text corpus given up: database=%q index=%q relationships=%t documents=%d; more nodes or relationships changed since its last use than the record of changes holds, so it is read again as a whole, and searches on this index wait for that",
		s.fulltextDatabase(), index, relationships, documents))
}
