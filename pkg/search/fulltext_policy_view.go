package search

import (
	"cmp"
	"context"
	"encoding/hex"
	"slices"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// Keep only a few complete policy views. Each view is also subject to the
// rule for unused copies when memory is short (mayGoLocked); the cap prevents a
// large number of principals from retaining one whole corpus apiece.
const fulltextPolicyViewLimit = 4

// capPolicyViewsLocked ends the views that were used longest ago beyond
// fulltextPolicyViewLimit, before one is made, and when one is done: with more than that in
// use the surplus can only go then. One that is in use stays until its reader is done.
func (o *fulltextDocumentOwner) capPolicyViewsLocked() {
	var views []*fulltextRegistration
	for _, r := range o.registrations {
		if r.policy && r.projection != nil {
			views = append(views, r)
		}
	}
	slices.SortFunc(views, func(a, b *fulltextRegistration) int {
		return cmp.Or(min(a.users, 1)-min(b.users, 1), a.usedAt.Compare(b.usedAt))
	})
	for i := 0; i < len(views)-fulltextPolicyViewLimit && views[i].users == 0; i++ {
		o.endLocked(views[i])
	}
}

// readPolicyFulltextDocuments retains a projected corpus only for a stable
// policy and graph revision. A scoped graph is not a SameEventView of the raw
// graph because its rows differ, so the ordinary journal cannot refresh it.
// A changed graph revision instead rebuilds this policy's view from the scoped
// reader. Returned entities are always hydrated through the current request, also after
// a rebuild: their images would be the whole corpus a second time. Where there is no room for
// a view the question leaves it at once and reads for itself, as others do that come then.
func (o *fulltextDocumentOwner) readPolicyFulltextDocuments(ctx context.Context, acquisition *fulltextAcquisition, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) error {
	served, err := o.readPolicyView(ctx, acquisition, scope, build, read)
	if served || err != nil {
		return err
	}
	return o.readOriginal(ctx, acquisition, &scope, build, read)
}

// readPolicyView answers from a view that is kept. It reports false where none can be, for
// want of room too, and when the graph moved on under it.
func (o *fulltextDocumentOwner) readPolicyView(ctx context.Context, acquisition *fulltextAcquisition, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) (served bool, err error) {
	request := scope.PolicyRequest
	if request.Fingerprint == "" || request.DatabaseID == nil || !searchVisibilityCacheSafe(scope.PolicySource) {
		return false, nil
	}
	provider, ok := scope.PolicySource.(storage.GraphMutationVersionProvider)
	if !ok {
		return false, nil
	}
	hash, err := request.AccessHash()
	if err != nil {
		return true, err
	}
	registration, done, err := o.hold(&scope, scope.Name+"\x00fgac:"+request.Fingerprint+":"+hex.EncodeToString(hash[:]))
	if err != nil {
		return true, err
	}
	defer done()
	projection := o.projectionOf(registration)
	if projection == nil {
		return false, nil
	}
	leave, err := o.take(ctx, &scope, projection)
	if err != nil {
		return true, err
	}
	defer leave()
	graph, supported := provider.GraphMutationVersion()
	stable := func() bool {
		current, ok := provider.GraphMutationVersion()
		return ok && supported && current == graph && storage.ReadPublicationSettled(scope.PolicySource)
	}
	view := projection.view
	rebuild := view == nil || !view.initialized || view.graph != graph ||
		!storage.SameEventView(view.engine, scope.PolicySource) || view.queryNodes != scope.QueryNodes
	if rebuild {
		projection.view, view = nil, nil
		// Rows that are not to be kept never hang on the owner: cut off from there while the
		// collector marks, all of them would count as alive once more.
		if room, err := o.makeRoom(&scope); err != nil || !room {
			return err != nil, err
		}
	}
	if !stable() {
		return false, nil
	}
	if rebuild {
		view = newFulltextDocumentView(scope.Relationships, build)
		view.engine = scope.PolicySource
		view.queryNodes = scope.QueryNodes
		view.nodeLabels = slices.Clone(scope.NodeLabels)
		projection.view = view
	}
	deliver := func() error {
		if !stable() {
			return errFulltextRowUnavailable
		}
		return deliverFulltextDocuments(ctx, read, FulltextDocuments{
			view: view, acquisition: *acquisition, policyGraph: provider, policyVersion: graph,
		})
	}
	if rebuild {
		start := time.Now()
		err = view.populateAnd(ctx, acquisition, false, func() error {
			o.changes.Lock()
			registration.madeLocked(time.Since(start))
			o.changes.Unlock()
			return deliver()
		})
	} else {
		err = deliver()
	}
	if err == errFulltextRowUnavailable || err == nil && !stable() {
		projection.view = nil
		return false, nil
	}
	if err != nil {
		projection.view = nil
		return true, err
	}
	view.graph, view.initialized = graph, true
	o.accountDocuments(projection, view)
	return true, nil
}
