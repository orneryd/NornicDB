package storage

import (
	"context"
	"unsafe"
)

func (session *MutationPendingSession) checkedUseLocked(ctx context.Context, handle MutationPendingUse) (*mutationPendingUse, error) {
	if err := session.validLocked(ctx); err != nil {
		return nil, err
	}
	binding := handle.binding
	if binding == nil || binding.observation.source.session != session || session.observations[binding.observation.marker] != binding.observation || handle.site < 0 || handle.site >= len(binding.uses) {
		return nil, ErrInvalidData
	}
	return &binding.uses[handle.site], nil
}

// ActivateDirect records actual direct consumption irreversibly. A stale
// captured decision installs the canonical COMMIT guard and does not return
// ErrConflict early. Later derived resolution cannot remove this activation.
func (session *MutationPendingSession) ActivateDirect(ctx context.Context, handle MutationPendingUse) error {
	return session.activateDirect(ctx, handle, true)
}

// PreservePendingRead retains the original guard for an uncertified use.
// A hand-out the canonical row filter already dropped has no guard to retain.
func (session *MutationPendingSession) PreservePendingRead(ctx context.Context, handle MutationPendingUse) error {
	return session.activateDirect(ctx, handle, false)
}

func (session *MutationPendingSession) activateDirect(ctx context.Context, handle MutationPendingUse, restoreDropped bool) error {
	tx := session.tx
	if err := session.lock(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	use, err := session.checkedUseLocked(ctx, handle)
	if err != nil {
		return err
	}
	if use.state == mutationPendingDerived {
		return session.abortLocked(ErrInvalidData)
	}
	if use.state == mutationPendingDirect {
		return nil
	}
	observation := handle.binding.observation
	if !restoreDropped && observation.marker.state == readDropped {
		use.state = mutationPendingDiscarded
		return nil
	}
	use.state = mutationPendingDirect
	if !observation.own && !use.settled {
		// A row may have dropped its legacy handout after producing a scalar.
		// Its later actual direct consumption restores the native source guard;
		// it does not rely on a surviving row count or a future settlement.
		names := observation.source.manifests[handle.binding.manifest].Selected[handle.site].Names
		owned, err := tx.importMutationReadNamesLocked(ctx, names, func(bytes int64) error { return session.reserveOnlyLocked(ctx, bytes) })
		if err != nil {
			return err
		}
		return tx.recordMutationReadSource(ctx, observation.marker.key, owned, tx.mutationSources.viewsOf(observation.marker.key))
	}
	if use.moved {
		return tx.recordMutationReadConflictLocked(handle.binding.observation.marker.key)
	}
	return nil
}

// ResolvePendingRead accepts an already computed query certificate while this
// native comparison cut is alive. Call after WithPhase returns, never inside
// its callback. The query owns eligibility and comparison semantics; Native
// only resolves this exact capability and never clears another use's guard.
func (comparison *MutationReadComparison) ResolvePendingRead(ctx context.Context, handle MutationPendingUse, equal bool) error {
	comparison.mu.Lock()
	defer comparison.mu.Unlock()
	tx := comparison.owner
	if tx == nil || comparison.reader == nil {
		return ErrTransactionClosed
	}
	if comparison.failure != nil {
		return comparison.failure
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		comparison.failure = err
		return err
	}
	defer tx.mu.Unlock()
	session := tx.mutationSources.pending
	if session == nil {
		return ErrInvalidData
	}
	use, err := session.checkedUseLocked(ctx, handle)
	if err == nil && !handle.binding.observation.source.complete {
		err = ErrInvalidData
	}
	if err == nil && use.state == mutationPendingDirect {
		err = ErrInvalidData
	}
	if err == nil && !equal {
		err = ErrConflict
	}
	if err != nil {
		comparison.failure = err
		return session.abortLocked(err)
	}
	use.state = mutationPendingDerived
	return nil
}

// ResolvePendingDomain resolves a completed producer's population certificate,
// including an empty/rejected domain. A set of point receipts is insufficient.
// As with ResolvePendingRead, call after WithPhase returns on this same cut.
func (comparison *MutationReadComparison) ResolvePendingDomain(ctx context.Context, source *MutationPendingSource, equal bool) error {
	comparison.mu.Lock()
	defer comparison.mu.Unlock()
	tx := comparison.owner
	if tx == nil || comparison.reader == nil {
		return ErrTransactionClosed
	}
	if comparison.failure != nil {
		return comparison.failure
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		comparison.failure = err
		return err
	}
	defer tx.mu.Unlock()
	session := tx.mutationSources.pending
	if session == nil || source == nil || source.session != session {
		return ErrInvalidData
	}
	err := session.validLocked(ctx)
	if err == nil && (!source.domain || !source.complete) {
		err = ErrInvalidData
	}
	if err == nil && !equal {
		err = ErrConflict
	}
	if err != nil {
		comparison.failure = err
		return session.abortLocked(err)
	}
	source.resolved, source.legacyDomain = true, false
	return nil
}

// remainingScopesLocked preserves all unexplained handout multiplicity. Only
// an actually admitted current handout may replace one count of its exact
// original scope. This is count partitioning, never property-name subtraction.
func (session *MutationPendingSession) remainingScopesLocked(ctx context.Context, key mutationSourceKey, entry handedOut, atEnd bool) ([]*MutationReadScope, int64, error) {
	capacity := 1 + len(entry.more)
	for observation := session.byKey[key]; observation != nil; observation = observation.next {
		binding := observation.binding
		if binding == nil || observation.own || observation.marker.key != key || binding.parked {
			continue
		}
		manifest := observation.source.manifests[binding.manifest]
		if mutationPendingHasScope(observation.marker, manifest.Scope) {
			capacity += len(manifest.Mandatory) + len(manifest.Selected)
		}
	}
	bytes := int64(capacity) * (int64(unsafe.Sizeof((*MutationReadScope)(nil))) + int64(unsafe.Sizeof(handedOut{})))
	// Caller has already checked its context; reservation failure closes via the
	// canonical transaction owner before any replacement becomes observable.
	if err := session.reserveLocked(ctx, bytes); err != nil {
		return nil, 0, err
	}
	scopes := make([]*MutationReadScope, 0, capacity)
	appendScope := func(scope *MutationReadScope, count int) {
		selected := 0
		for observation := session.byKey[key]; observation != nil; observation = observation.next {
			binding := observation.binding
			if binding == nil || observation.own || observation.marker.key != key || binding.parked {
				continue
			}
			manifest := observation.source.manifests[binding.manifest]
			if manifest.Scope != scope || !mutationPendingHasScope(observation.marker, scope) {
				continue
			}
			selected++
			scopes = append(scopes, manifest.Mandatory...)
			if atEnd {
				for i, use := range binding.uses {
					if use.state == mutationPendingDirect {
						scopes = append(scopes, manifest.Selected[i])
					}
				}
			}
		}
		if count > selected {
			scopes = append(scopes, scope)
		}
	}
	if entry.count > 0 {
		appendScope(entry.scope, entry.count)
	}
	for _, more := range entry.more {
		if more.count > 0 {
			appendScope(more.scope, more.count)
		}
	}
	return scopes, bytes, nil
}

func (session *MutationPendingSession) releaseTemporaryLocked(bytes int64) {
	if session.closed {
		return
	}
	session.bytes -= bytes
	if session.release != nil {
		session.release(bytes)
	}
}

func (session *MutationPendingSession) captureSplitLocked(ctx context.Context, binding *mutationPendingBinding, site int, scopes []*MutationReadScope, held bool, split func([]*MutationReadScope, bool) MutationReadSplit) error {
	use := &binding.uses[site]
	part := split(scopes, held)
	key := binding.observation.marker.key
	moved, err := session.tx.handedOutMovedLocked(ctx, key, part.Decided, session.tx.mutationSources.viewsOf(key))
	if err != nil {
		return err
	}
	use.moved = use.moved || moved
	use.settled = true
	// Imported descriptors survive statement scopes. The original Later scopes
	// are retained only until End, for another actual settlement boundary.
	var empty MutationReadNames
	later := &empty
	var temporary int64
	defer func() { session.releaseTemporaryLocked(temporary) }()
	for _, scope := range part.Later {
		var backing int64
		later, backing, err = later.UnionReserved(scope.Names, func(bytes int64) error { return session.reserveLocked(ctx, bytes) })
		temporary += backing
		if err != nil {
			return err
		}
	}
	if len(part.Later) != 0 {
		later, err = session.tx.importMutationReadNamesLocked(ctx, later, func(bytes int64) error { return session.reserveOnlyLocked(ctx, bytes) })
		if err != nil {
			return err
		}
	}
	bytes := int64(len(part.Later)) * int64(unsafe.Sizeof((*MutationReadScope)(nil)))
	if err := session.reserveLocked(ctx, bytes); err != nil {
		return err
	}
	oldBytes := int64(cap(use.laterScopes)) * int64(unsafe.Sizeof((*MutationReadScope)(nil)))
	use.laterScopes = make([]*MutationReadScope, len(part.Later))
	copy(use.laterScopes, part.Later)
	session.releaseTemporaryLocked(oldBytes)
	use.later, use.hasLater = later, len(part.Later) != 0
	if !use.hasLater {
		use.later = nil
	}
	if use.state == mutationPendingDirect && use.moved {
		return session.tx.recordMutationReadConflictLocked(key)
	}
	return nil
}

// settleLocked runs only at the original SettleMutationRead call. The query's
// metadata splitter is invoked now, under the original held/phase authority,
// and is never stored for future execution.
func (session *MutationPendingSession) settleLocked(ctx context.Context, key mutationSourceKey, held bool, split func([]*MutationReadScope, bool) MutationReadSplit) error {
	for observation := session.byKey[key]; observation != nil; observation = observation.next {
		observation.settled = true
		binding := observation.binding
		if binding == nil || observation.own || observation.marker.key != key {
			continue
		}
		manifest := observation.source.manifests[binding.manifest]
		if !binding.parked && !mutationPendingHasScope(observation.marker, manifest.Scope) {
			continue
		}
		for site := range binding.uses {
			use := &binding.uses[site]
			if binding.parked {
				if len(use.laterScopes) == 0 {
					continue
				}
				if err := session.captureSplitLocked(ctx, binding, site, use.laterScopes, held, split); err != nil {
					return err
				}
			} else {
				one := [1]*MutationReadScope{manifest.Selected[site]}
				if err := session.captureSplitLocked(ctx, binding, site, one[:], held, split); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (session *MutationPendingSession) markParkedLocked(key mutationSourceKey) {
	for observation := session.byKey[key]; observation != nil; observation = observation.next {
		binding := observation.binding
		if binding == nil || observation.own || observation.marker.key != key || binding.parked {
			continue
		}
		if mutationPendingHasScope(observation.marker, observation.source.manifests[binding.manifest].Scope) {
			binding.parked = true
		}
	}
}

func (session *MutationPendingSession) endLocked(ctx context.Context) error {
	if err := session.validLocked(ctx); err != nil {
		return session.abortLocked(err)
	}
	if err := session.unresolvedLocked(); err != nil {
		return session.abortLocked(err)
	}
	tx := session.tx
	for key, entry := range tx.mutationSources.handed {
		scopes, bytes, err := session.remainingScopesLocked(ctx, key, entry, true)
		if err != nil {
			return session.abortLocked(err)
		}
		_ = bytes
		remains := handedOut{loose: entry.loose, more: make([]handedOut, 0, max(0, len(scopes)-1))}
		for _, scope := range scopes {
			remains.add(scope, 1)
		}
		if len(scopes) == 0 {
			delete(tx.mutationSources.handed, key)
		} else {
			tx.mutationSources.handed[key] = remains
		}
	}
	for _, observation := range session.observations {
		binding := observation.binding
		if binding == nil || observation.own || !binding.parked {
			continue
		}
		for _, use := range binding.uses {
			if use.state != mutationPendingDirect {
				continue
			}
			if use.moved {
				if err := tx.recordMutationReadConflictLocked(observation.marker.key); err != nil {
					return err
				}
			}
			if use.hasLater {
				if err := tx.recordMutationReadSource(ctx, observation.marker.key, use.later, tx.mutationSources.viewsOf(observation.marker.key)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
