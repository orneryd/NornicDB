package storage

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"unsafe"
)

// MutationPendingManifest is a closed compiler-site partition of one binding
// scope. Selected entries identify separate potential uses, even when their
// Names overlap. Mandatory is the independent residual, not a Names subtraction.
// Scope and all projections are immutable until canonical EndMutationReads.
// The query binding-admission owner supplies this manifest; entity tags do not.
type MutationPendingManifest struct {
	Scope     *MutationReadScope
	Selected  []*MutationReadScope
	Mandatory []*MutationReadScope
}

// MutationPendingSession owns opt-in physical delivery receipts and pending
// semantic contributions for exactly one native mutation-read statement.
// It grants no graph access. Create it after BeginMutationReads and before
// source reads; canonical EndMutationReads or transaction close releases it.
type MutationPendingSession struct {
	tx           *BadgerTransaction
	first        *MutationPendingSource
	observations map[*MutationRead]*mutationPendingObservation
	byKey        map[mutationSourceKey]*mutationPendingObservation
	reserve      func(int64) error
	release      func(int64)
	bytes        int64
	closed       bool
	failed       atomic.Bool
	delivering   bool
	deliveryErr  error
}

// MutationPendingSource is one admitted producer invocation. A source token is
// never reusable in another statement or transaction. Source identity is not
// an actual semantic use: Admit at the real binding boundary is also required.
type MutationPendingSource struct {
	session            *MutationPendingSession
	next               *MutationPendingSource
	manifests          []MutationPendingManifest
	domain             bool
	complete           bool
	resolved           bool
	deliveries         uint64
	readScope          *MutationReadScope
	populationDeferred bool
	legacyDomain       bool
}

type mutationPendingSourceKey struct{}

type mutationPendingObservation struct {
	source  *MutationPendingSource
	next    *mutationPendingObservation
	marker  *MutationRead
	ordinal uint64
	own     bool
	settled bool // admission is closed at the original native settlement boundary
	binding *mutationPendingBinding
}

// MutationPendingObservation is a native-issued current-delivery capability.
// Copies of the delivered image preserve it through their existing handout
// carrier. Neither an old caller image nor equal IDs/scopes can mint one.
type MutationPendingObservation struct{ observation *mutationPendingObservation }

// MutationPendingBinding proves that the query's canonical binding admission
// registered this real delivery against a closed source manifest.
type MutationPendingBinding struct{ binding *mutationPendingBinding }

type mutationPendingBinding struct {
	observation *mutationPendingObservation
	manifest    int
	uses        []mutationPendingUse
	parked      bool
}

type mutationPendingUse struct {
	state       uint8
	settled     bool
	moved       bool
	later       *MutationReadNames
	laterScopes []*MutationReadScope
	hasLater    bool
}

const (
	mutationPendingUnresolved uint8 = iota
	mutationPendingDirect
	mutationPendingDerived
	mutationPendingDiscarded
)

// MutationPendingUse is one potential compiler site of an admitted binding.
// Activation, not construction, records an actual direct semantic consumption.
type MutationPendingUse struct {
	binding *mutationPendingBinding
	site    int
}

// BeginPendingMutationReads opts an active mutation-read statement into exact
// pending contributions. reserve/release own its metadata lease; reserve runs
// before allocation under tx.mu and must not call the transaction. For example,
// a query statement's resident lease can provide its grow/give methods.
func (tx *BadgerTransaction) BeginPendingMutationReads(ctx context.Context, reserve func(int64) error, release func(int64)) (*MutationPendingSession, error) {
	if err := tx.mu.LockContext(ctx); err != nil {
		return nil, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return nil, err
	}
	if !tx.mutationSources.tracking || tx.mutationSources.pending != nil {
		return nil, ErrInvalidData
	}
	bytes := int64(unsafe.Sizeof(MutationPendingSession{}))
	if reserve != nil {
		if err := reserve(bytes); err != nil {
			if cleanupErr := tx.abortMutationReadLocked(err); cleanupErr != nil {
				return nil, errors.Join(err, cleanupErr)
			}
			return nil, err
		}
	}
	session := &MutationPendingSession{tx: tx, reserve: reserve, release: release, bytes: bytes}
	tx.mutationSources.pending = session
	return session, nil
}

func (session *MutationPendingSession) lock(ctx context.Context) error {
	if err := session.tx.mu.LockContext(ctx); err != nil {
		session.failed.Store(true)
		return err
	}
	return nil
}

func (session *MutationPendingSession) validLocked(ctx context.Context) error {
	if session.closed || session.tx.mutationSources.pending != session || !session.tx.mutationSources.tracking {
		return ErrTransactionClosed
	}
	if !session.delivering {
		// The outer storage read already admitted delivery under tx.mu.
		// Rechecking its snapshot lifetime inside the visitor could close a
		// snapshot that still owns an iterator.
		if err := session.tx.ensureOperationAllowedLocked(transactionRead); err != nil {
			return err
		}
	}
	if session.deliveryErr != nil {
		return session.abortLocked(session.deliveryErr)
	}
	if err := ctx.Err(); err != nil {
		return session.abortLocked(err)
	}
	if session.failed.Load() {
		return session.abortLocked(ErrInvalidData)
	}
	return nil
}

func (session *MutationPendingSession) reserveOnlyLocked(ctx context.Context, bytes int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if session.reserve != nil {
		if err := session.reserve(bytes); err != nil {
			return err
		}
	}
	session.bytes += bytes
	return nil
}

func (session *MutationPendingSession) reserveLocked(ctx context.Context, bytes int64) error {
	if err := session.reserveOnlyLocked(ctx, bytes); err != nil {
		return session.abortLocked(err)
	}
	return nil
}

func (session *MutationPendingSession) abortLocked(err error) error {
	if session.delivering {
		// A streaming delivery can still hold a native Badger iterator.
		// Let the reader unwind before End discards its snapshot. The
		// pending session continues to bar publication in the meantime.
		if session.deliveryErr == nil {
			session.deliveryErr = err
		}
		return session.deliveryErr
	}
	if cleanupErr := session.tx.abortMutationReadLocked(err); cleanupErr != nil {
		return errors.Join(err, cleanupErr)
	}
	return err
}

// BeginSource seals a potential-site partition before the producer's reads.
// domain requires explicit completed-domain certification, including an empty
// or rejected population; point observation counts are never that certificate.
func (session *MutationPendingSession) BeginSource(ctx context.Context, manifests []MutationPendingManifest, domain bool) (context.Context, *MutationPendingSource, error) {
	tx := session.tx
	if err := session.lock(ctx); err != nil {
		return ctx, nil, err
	}
	defer tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return ctx, nil, err
	}
	bytes := int64(unsafe.Sizeof(MutationPendingSource{})) + int64(len(manifests))*int64(unsafe.Sizeof(MutationPendingManifest{})) + 3*int64(unsafe.Sizeof(any(nil)))
	for _, manifest := range manifests {
		if manifest.Scope == nil || len(manifest.Selected) == 0 {
			return ctx, nil, ErrInvalidData
		}
		for _, scope := range manifest.Selected {
			if scope == nil {
				return ctx, nil, ErrInvalidData
			}
		}
		for _, scope := range manifest.Mandatory {
			if scope == nil {
				return ctx, nil, ErrInvalidData
			}
		}
		bytes += int64(len(manifest.Selected)+len(manifest.Mandatory)) * int64(unsafe.Sizeof((*MutationReadScope)(nil)))
	}
	if err := session.reserveLocked(ctx, bytes); err != nil {
		return ctx, nil, err
	}
	source := &MutationPendingSource{session: session, next: session.first, domain: domain, readScope: MutationReadScopeOf(ctx), manifests: make([]MutationPendingManifest, len(manifests))}
	for i, manifest := range manifests {
		source.manifests[i] = manifest
		source.manifests[i].Selected = make([]*MutationReadScope, len(manifest.Selected))
		copy(source.manifests[i].Selected, manifest.Selected)
		source.manifests[i].Mandatory = make([]*MutationReadScope, len(manifest.Mandatory))
		copy(source.manifests[i].Mandatory, manifest.Mandatory)
	}
	session.first = source
	return context.WithValue(ctx, mutationPendingSourceKey{}, source), source, nil
}

func (session *MutationPendingSession) deliveredLocked(ctx context.Context, marker *MutationRead, own bool) error {
	source, _ := ctx.Value(mutationPendingSourceKey{}).(*MutationPendingSource)
	if source == nil || source.session != session {
		return nil
	} // unregistered reads stay mandatory
	if err := session.validLocked(ctx); err != nil {
		return err
	}
	if source.complete {
		return session.abortLocked(ErrInvalidData)
	}
	// A domain-only producer has no point claim to authenticate. Keep the
	// canonical native handout and avoid calling its serial metadata lease.
	if len(source.manifests) == 0 {
		return nil
	}
	bytes := int64(unsafe.Sizeof(mutationPendingObservation{})) + 2*int64(unsafe.Sizeof((*MutationRead)(nil))) + 16
	if len(session.observations) == 0 {
		bytes += 48
	}
	if session.byKey[marker.key] == nil {
		bytes += int64(unsafe.Sizeof(marker.key)) + int64(unsafe.Sizeof((*mutationPendingObservation)(nil))) + 16
		if len(session.byKey) == 0 {
			bytes += 48
		}
	}
	if err := session.reserveLocked(ctx, bytes); err != nil {
		return err
	}
	if session.observations == nil {
		session.observations = make(map[*MutationRead]*mutationPendingObservation)
	}
	source.deliveries++
	if session.byKey == nil {
		session.byKey = make(map[mutationSourceKey]*mutationPendingObservation)
	}
	observation := &mutationPendingObservation{source: source, marker: marker, ordinal: source.deliveries, own: own, next: session.byKey[marker.key]}
	session.observations[marker] = observation
	session.byKey[marker.key] = observation
	return nil
}

func (tx *BadgerTransaction) notePendingOwnDeliveryLocked(ctx context.Context, value any, properties []string) error {
	session := tx.mutationSources.pending
	if session == nil {
		return nil
	}
	source, _ := ctx.Value(mutationPendingSourceKey{}).(*MutationPendingSource)
	if source == nil || source.session != session {
		return nil
	}
	if err := session.validLocked(ctx); err != nil {
		return err
	}
	if source.complete {
		return session.abortLocked(ErrInvalidData)
	}
	if len(source.manifests) == 0 {
		return nil
	}
	var marker *MutationRead
	switch entity := value.(type) {
	case *Node:
		if err := session.reserveLocked(ctx, int64(unsafe.Sizeof(nodeHandOut{}))); err != nil {
			return err
		}
		read := &nodeHandOut{MutationRead: MutationRead{key: mutationSourceKey{kind: bufferedNodeEntity, id: string(entity.ID)}, observationOnly: true}}
		entity.setHandOut(read, properties != nil)
		marker = &read.MutationRead
	case *Edge:
		if err := session.reserveLocked(ctx, int64(unsafe.Sizeof(MutationRead{}))); err != nil {
			return err
		}
		marker = &MutationRead{key: mutationSourceKey{kind: bufferedEdgeEntity, id: string(entity.ID)}, observationOnly: true}
		entity.handed = marker
	default:
		return ErrInvalidData
	}
	return session.deliveredLocked(ctx, marker, true)
}

// Observation authenticates the physical marker against this live session's
// actual native deliveries. It does not register a use or accept matching keys.
func (session *MutationPendingSession) Observation(ctx context.Context, node *Node, edge *Edge) (MutationPendingObservation, error) {
	tx := session.tx
	if err := session.lock(ctx); err != nil {
		return MutationPendingObservation{}, err
	}
	defer tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return MutationPendingObservation{}, err
	}
	observation := session.observations[mutationPhysicalReadOf(node, edge)]
	if observation == nil {
		return MutationPendingObservation{}, ErrInvalidData
	}
	return MutationPendingObservation{observation}, nil
}

// Admit is called only by the canonical query binding-admission owner, with its
// compiler-issued manifest index. A physical marker alone never parks a guard.
func (source *MutationPendingSource) Admit(ctx context.Context, receipt MutationPendingObservation, manifest int) (MutationPendingBinding, error) {
	session := source.session
	tx := session.tx
	if err := session.lock(ctx); err != nil {
		return MutationPendingBinding{}, err
	}
	defer tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return MutationPendingBinding{}, err
	}
	observation := receipt.observation
	if observation == nil || observation.source != source || session.observations[observation.marker] != observation || observation.binding != nil || observation.settled || source.complete || manifest < 0 || manifest >= len(source.manifests) {
		return MutationPendingBinding{}, ErrInvalidData
	}
	original := source.manifests[manifest].Scope
	if !observation.own && (!observation.marker.held || !mutationPendingHasScope(observation.marker, original)) {
		return MutationPendingBinding{}, ErrInvalidData
	}
	count := len(source.manifests[manifest].Selected)
	if err := session.reserveLocked(ctx, int64(unsafe.Sizeof(mutationPendingBinding{}))+int64(count)*int64(unsafe.Sizeof(mutationPendingUse{}))); err != nil {
		return MutationPendingBinding{}, err
	}
	binding := &mutationPendingBinding{observation: observation, manifest: manifest, uses: make([]mutationPendingUse, count)}
	observation.binding = binding
	return MutationPendingBinding{binding}, nil
}

func mutationPendingHasScope(marker *MutationRead, scope *MutationReadScope) bool {
	if marker.state == readDropped || marker.observationOnly {
		return false
	}
	if len(marker.bound) == 0 {
		return marker.scope == scope
	}
	for _, known := range marker.bound {
		if known == scope {
			return true
		}
	}
	return false
}

// Use selects one distinct potential compiler site; it does not activate it.
func (binding MutationPendingBinding) Use(site int) (MutationPendingUse, error) {
	if binding.binding == nil {
		return MutationPendingUse{}, ErrInvalidData
	}
	session := binding.binding.observation.source.session
	session.tx.mu.Lock()
	defer session.tx.mu.Unlock()
	if session.closed {
		return MutationPendingUse{}, ErrTransactionClosed
	}
	if site < 0 || site >= len(binding.binding.uses) {
		return MutationPendingUse{}, ErrInvalidData
	}
	return MutationPendingUse{binding.binding, site}, nil
}

// Complete records the actual producer completion (including stopped/empty).
// It never resolves a domain or infers a certificate from delivery count.
func (source *MutationPendingSource) Complete(ctx context.Context, _ bool) error {
	session := source.session
	tx := session.tx
	if err := session.lock(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return err
	}
	if source.complete {
		return ErrInvalidData
	}
	source.complete = true
	return nil
}

func (session *MutationPendingSession) closeLocked() {
	if session == nil || session.closed {
		return
	}
	session.closed = true
	for source := session.first; source != nil; {
		next := source.next
		source.manifests = nil
		source.readScope = nil
		source.next = nil
		source = next
	}
	for _, observation := range session.observations {
		if binding := observation.binding; binding != nil {
			binding.uses = nil
		}
		observation.marker = nil
		observation.next = nil
	}
	session.first, session.observations, session.byKey = nil, nil, nil
	session.deliveryErr = nil
	if session.release != nil {
		session.release(session.bytes)
	}
	session.bytes, session.reserve, session.release = 0, nil, nil
}

func (session *MutationPendingSession) unresolvedLocked() error {
	for source := session.first; source != nil; source = source.next {
		if !source.complete || source.domain && (!source.resolved || source.legacyDomain && session.tx.mutationReadCutAdvancedLocked()) {
			return fmt.Errorf("unresolved mutation read source: %w", ErrInvalidData)
		}
	}
	for _, observation := range session.observations {
		if observation.binding == nil {
			continue
		} // unadmitted delivery retains the legacy guard
		for _, use := range observation.binding.uses {
			if use.state == mutationPendingUnresolved ||
				use.state == mutationPendingDiscarded && observation.marker.state != readDropped {
				return fmt.Errorf("unresolved mutation read use: %w", ErrInvalidData)
			}
		}
	}
	return nil
}

// DeferPopulation parks the selected producer's complete population obligation
// before a canonical population validator would reject it. The query calls it
// only for its compiler-eligible complete domain; domain=false is the mandatory
// default. Unknown/inherited scopes return false and keep the original guard.
// No predicate callback is stored or evaluated here, including for empty input.
func (source *MutationPendingSource) DeferPopulation(ctx context.Context) (bool, error) {
	session := source.session
	if err := session.lock(ctx); err != nil {
		return false, err
	}
	defer session.tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return false, err
	}
	actual, _ := ctx.Value(mutationPendingSourceKey{}).(*MutationPendingSource)
	if !source.domain || actual != source || MutationReadScopeOf(ctx) != source.readScope {
		return false, nil
	}
	if source.complete {
		return false, session.abortLocked(ErrInvalidData)
	}
	source.populationDeferred = true
	return true, nil
}

// KeepLegacyNoAdvance retires only domain bookkeeping when the canonical
// native cut has not advanced and every admitted potential site is either a
// direct obligation or belongs to a discarded hand-out. A false result
// requests normal fresh-cut certification.
// A later write-authority advance invalidates this decision at native End.
func (source *MutationPendingSource) KeepLegacyNoAdvance(ctx context.Context) (bool, error) {
	session := source.session
	if err := session.lock(ctx); err != nil {
		return false, err
	}
	defer session.tx.mu.Unlock()
	if err := session.validLocked(ctx); err != nil {
		return false, err
	}
	if !source.complete {
		return false, ErrInvalidData
	}
	if session.tx.mutationReadCutAdvancedLocked() {
		return false, nil
	}
	for _, observation := range session.observations {
		if observation.source != source || observation.binding == nil {
			continue
		}
		for _, use := range observation.binding.uses {
			if use.state == mutationPendingDiscarded && observation.marker.state == readDropped {
				continue
			}
			if use.state != mutationPendingDirect {
				return false, ErrInvalidData
			}
		}
	}
	source.resolved, source.legacyDomain = true, true
	return true, nil
}
