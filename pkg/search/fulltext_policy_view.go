package search

import (
	"context"
	"encoding/hex"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// Keep only a few complete policy views. Each view is also subject to the
// search service's existing retained-memory admission; the cap prevents a
// large number of principals from retaining one whole corpus apiece.
const fulltextPolicyViewLimit = 4

// readPolicyFulltextDocuments retains a projected corpus only for a stable
// policy and graph revision. A scoped graph is not a SameEventView of the raw
// graph because its rows differ, so the ordinary journal cannot refresh it.
// A changed graph revision instead rebuilds this policy's view from the scoped
// reader. Returned entities are always hydrated through the current request.
func (s *Service) readPolicyFulltextDocuments(ctx context.Context, acquisition *fulltextAcquisition, scope FulltextDocumentScope, build FulltextDocumentBuilder, read func(context.Context, FulltextDocuments) error) (bool, error) {
	request := scope.PolicyRequest
	if request.Fingerprint == "" || request.DatabaseID == nil || !searchVisibilityCacheSafe(scope.PolicySource) {
		return false, nil
	}
	provider, ok := scope.PolicySource.(storage.GraphMutationVersionProvider)
	if !ok {
		return false, nil
	}
	graph, supported := provider.GraphMutationVersion()
	if !supported || !storage.ReadPublicationSettled(scope.PolicySource) {
		return false, nil
	}
	hash, err := request.AccessHash()
	if err != nil {
		return true, err
	}
	key := scope.Name + "\x00fgac:" + request.Fingerprint + ":" + hex.EncodeToString(hash[:])
	o := s.documentOwner()
	if o == nil {
		return true, storage.ErrStorageClosed
	}
	registration := o.register(&scope, key)
	if registration == nil {
		return false, nil
	}
	projection := o.projectionOf(registration)
	if projection == nil {
		return false, nil
	}
	o.changes.Lock()
	if o.standsLocked(registration) {
		o.policyOrder = append(slices.DeleteFunc(o.policyOrder, func(name string) bool { return name == key }), key)
		if len(o.policyOrder) > fulltextPolicyViewLimit {
			o.endLocked(o.registrations[o.policyOrder[0]])
		}
	}
	o.changes.Unlock()
	defer func() {
		if projection.view == nil {
			o.forget(projection)
		}
	}()
	select {
	case projection.lease <- struct{}{}:
		defer func() { <-projection.lease }()
	case <-ctx.Done():
		return true, ctx.Err()
	}
	budget, allowed := o.cache.Admission(0, false)
	if !allowed {
		o.releaseDocuments(budget)
		return false, nil
	}
	stable := func() bool {
		current, ok := provider.GraphMutationVersion()
		return ok && current == graph && storage.ReadPublicationSettled(scope.PolicySource)
	}
	if !stable() {
		return false, nil
	}
	view := projection.view
	rebuild := view == nil || !view.initialized || view.graph != graph ||
		!storage.SameEventView(view.engine, scope.PolicySource) || view.queryNodes != scope.QueryNodes
	if rebuild {
		view = newFulltextDocumentView(scope.Relationships, build)
		view.engine = scope.PolicySource
		view.queryNodes = scope.QueryNodes
		view.nodeLabels = slices.Clone(scope.NodeLabels)
		projection.view = view
	}
	view.captureImages = scope.EntityRows
	defer func() { view.images = nil }()
	deliver := func() error {
		if !stable() {
			return errFulltextRowUnavailable
		}
		return deliverFulltextDocuments(ctx, read, FulltextDocuments{
			view: view, acquisition: *acquisition, policyGraph: provider, policyVersion: graph,
		})
	}
	if rebuild {
		err = view.populateAnd(ctx, acquisition, false, deliver)
	} else {
		err = deliver()
	}
	if err == errFulltextRowUnavailable || err == nil && !stable() {
		o.forget(projection)
		return false, nil
	}
	if err != nil {
		o.forget(projection)
		return true, err
	}
	view.graph, view.initialized = graph, true
	if budget, allowed := o.cache.Admission(0, false); !allowed {
		o.releaseDocuments(budget)
	}
	return true, nil
}
