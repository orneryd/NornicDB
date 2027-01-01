package storage

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMutationReadHandOutCanBeHeldWhileBound(t *testing.T) {
	engine := newTestEngine(t)
	ctx := t.Context()
	const size = 32
	for i := range size {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("test:source-%d", i))})
		require.NoError(t, err)
	}
	tx := beginAdjacencyTransaction(t, engine, false)
	end := tx.BeginMutationReads(nil)
	readScope := &MutationReadScope{Name: "source"}
	boundScope := &MutationReadScope{Name: "alias"}
	nodes := make([]*Node, 0, size)
	for i := range size {
		node, err := tx.GetNode(WithMutationReadScope(ctx, readScope), NodeID(fmt.Sprintf("test:source-%d", i)))
		require.NoError(t, err)
		require.NotNil(t, MutationReadOf(node, nil))
		nodes = append(nodes, node)
	}
	start := make(chan struct{})
	var workers sync.WaitGroup
	workers.Go(func() {
		<-start
		for _, node := range nodes {
			tx.BindMutationRead(node, nil, boundScope, readScope)
		}
	})
	workers.Go(func() {
		<-start
		for _, node := range nodes {
			tx.HoldMutationRead(node, nil)
		}
	})
	close(start)
	workers.Wait()
	require.NoError(t, end(ctx))
}

type pendingReadFixture struct {
	engine  *BadgerEngine
	tx      *BadgerTransaction
	end     func(context.Context) error
	session *MutationPendingSession
	source  *MutationPendingSource
	reads   context.Context
	scope   *MutationReadScope
	node    *Node
	use     MutationPendingUse
	binding MutationPendingBinding
	charged int64
	phase   *MutationReadPhase
}

func newPendingReadFixture(t *testing.T, mandatory bool, sites ...int) *pendingReadFixture {
	t.Helper()
	f := &pendingReadFixture{engine: newTestEngine(t)}
	_, err := f.engine.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"score": int64(0)}})
	require.NoError(t, err)
	f.tx = beginAdjacencyTransaction(t, f.engine, false)
	f.end = f.tx.BeginMutationReads(nil)
	f.session, err = f.tx.BeginPendingMutationReads(t.Context(), func(bytes int64) error { f.charged += bytes; return nil }, func(bytes int64) { f.charged -= bytes; require.GreaterOrEqual(t, f.charged, int64(0)) })
	require.NoError(t, err)
	f.scope = &MutationReadScope{Names: &MutationReadNames{Properties: []string{"score"}}}
	count := 1
	if len(sites) != 0 {
		count = sites[0]
	}
	selected := make([]*MutationReadScope, count)
	for i := range selected {
		selected[i] = f.scope
	}
	manifest := MutationPendingManifest{Scope: f.scope, Selected: selected}
	if mandatory {
		manifest.Mandatory = []*MutationReadScope{f.scope}
	}
	f.reads, f.source, err = f.session.BeginSource(WithMutationReadScope(t.Context(), f.scope), []MutationPendingManifest{manifest}, false)
	require.NoError(t, err)
	f.node, err = f.tx.GetNode(f.reads, "test:source")
	require.NoError(t, err)
	f.tx.BindMutationRead(f.node, nil, f.scope, f.scope)
	observation, err := f.session.Observation(t.Context(), f.node, nil)
	require.NoError(t, err)
	binding, err := f.source.Admit(t.Context(), observation, 0)
	require.NoError(t, err)
	f.binding = binding
	f.use, err = binding.Use(0)
	require.NoError(t, err)
	f.phase, err = f.tx.CaptureMutationReadPhase(t.Context(), []string{"score"}, []string{}, nil, nil)
	require.NoError(t, err)
	t.Cleanup(f.phase.Close)
	return f
}

func (f *pendingReadFixture) peer(t *testing.T, score int64) {
	t.Helper()
	peer := beginAdjacencyTransaction(t, f.engine, false)
	node, err := peer.GetNode(t.Context(), "test:source")
	require.NoError(t, err)
	node.Properties["score"] = score
	require.NoError(t, peer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.NoError(t, peer.Commit())
}

func pendingAllScopes(scopes []*MutationReadScope, _ bool) MutationReadSplit {
	names := &MutationReadNames{}
	for _, scope := range scopes {
		names = names.Union(scope.Names)
	}
	return MutationReadSplit{Decided: names}
}

func (f *pendingReadFixture) settle(t *testing.T) {
	t.Helper()
	_, err := f.tx.LockNodeForWrite(t.Context(), "test:source")
	require.NoError(t, err)
	require.NoError(t, f.tx.SettleMutationRead(t.Context(), "test:source", "", pendingAllScopes))
}

func (f *pendingReadFixture) compare(t *testing.T, coarsePredicate bool) error {
	t.Helper()
	predicate := func(score int64) bool {
		if coarsePredicate {
			return score < 10
		}
		return score == 0
	}
	before := predicate(f.node.Properties["score"].(int64))
	return f.tx.WithMutationReadComparison(t.Context(), nil, nil, func(comparison *MutationReadComparison) error {
		var after bool
		if err := comparison.WithPhase(t.Context(), f.phase, func(reader *BadgerTransaction) error {
			node, err := reader.GetNode(t.Context(), "test:source")
			if err != nil {
				return err
			}
			after = predicate(node.Properties["score"].(int64))
			return nil
		}); err != nil {
			return err
		}
		return comparison.ResolvePendingRead(t.Context(), f.use, before == after)
	})
}

func TestMutationPendingOriginalBoundaryAndDirectActivation(t *testing.T) {
	for _, resolution := range []string{"direct", "derived_equal", "derived_changed", "unresolved"} {
		t.Run(resolution, func(t *testing.T) {
			f := newPendingReadFixture(t, false)
			f.peer(t, 5)
			f.settle(t)
			require.Empty(t, f.tx.mutationSources.entries, "potential read must not install irreversible coarse poison")
			_, err := f.tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
			require.NoError(t, err)
			require.NoError(t, f.source.Complete(t.Context(), false))
			switch resolution {
			case "direct":
				require.NoError(t, f.session.ActivateDirect(t.Context(), f.use), "direct staleness remains a COMMIT error")
				require.NoError(t, f.end(t.Context()))
				require.ErrorIs(t, f.tx.Commit(), ErrConflict)
			case "derived_equal":
				require.NoError(t, f.compare(t, true))
				require.NoError(t, f.end(t.Context()))
				require.NoError(t, f.tx.Commit())
			case "derived_changed":
				require.ErrorIs(t, f.compare(t, false), ErrConflict)
				require.Error(t, f.tx.Commit(), "ignoring certification failure cannot publish")
			default:
				require.Error(t, f.end(t.Context()))
				require.Error(t, f.tx.Commit())
			}
			require.Zero(t, f.charged)
			_, err = f.engine.GetNode(t.Context(), "test:effect")
			if resolution == "derived_equal" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, ErrNotFound)
			}
			require.ErrorIs(t, f.tx.Rollback(), ErrTransactionClosed)
			require.Zero(t, f.charged)
		})
	}
}

func TestMutationPendingMandatoryAndEarlierPoisonSurvive(t *testing.T) {
	for _, kind := range []string{"same_property_residual", "unregistered_same_scope", "opaque", "previous_poison"} {
		t.Run(kind, func(t *testing.T) {
			f := newPendingReadFixture(t, kind == "same_property_residual")
			if kind == "unregistered_same_scope" {
				_, err := f.tx.GetNode(WithMutationReadScope(t.Context(), f.scope), "test:source")
				require.NoError(t, err)
			}
			if kind == "opaque" {
				_, err := f.tx.GetNode(t.Context(), "test:source")
				require.NoError(t, err)
			}
			f.peer(t, 5)
			if kind == "previous_poison" {
				// This real native recorder installs its guard before pending settlement.
				require.NoError(t, f.tx.RecordMutationReadNode(t.Context(), "test:source", nil))
			}
			f.settle(t)
			require.NoError(t, f.source.Complete(t.Context(), false))
			require.NoError(t, f.compare(t, true))
			_, err := f.tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
			require.NoError(t, err)
			require.NoError(t, f.end(t.Context()))
			require.ErrorIs(t, f.tx.Commit(), ErrConflict)
			require.Zero(t, f.charged)
			_, err = f.engine.GetNode(t.Context(), "test:effect")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

func TestMutationPendingDeliveryAuthority(t *testing.T) {
	f := newPendingReadFixture(t, false)
	// A copied genuine delivery is valid; a constructed value with matching ID
	// and a foreign transaction's same scope/ID are not.
	observation, err := f.session.Observation(t.Context(), CopyNode(f.node), nil)
	require.NoError(t, err)
	_, err = f.session.Observation(t.Context(), &Node{ID: f.node.ID, Properties: f.node.Properties}, nil)
	require.ErrorIs(t, err, ErrInvalidData)
	foreign := beginAdjacencyTransaction(t, f.engine, false)
	foreignEnd := foreign.BeginMutationReads(nil)
	foreignNode, err := foreign.GetNode(WithMutationReadScope(t.Context(), f.scope), "test:source")
	require.NoError(t, err)
	_, err = f.session.Observation(t.Context(), foreignNode, nil)
	require.ErrorIs(t, err, ErrInvalidData)
	require.NoError(t, foreignEnd(t.Context()))
	otherCtx, other, err := f.session.BeginSource(WithMutationReadScope(t.Context(), f.scope), []MutationPendingManifest{{Scope: f.scope, Selected: []*MutationReadScope{f.scope}}}, false)
	require.NoError(t, err)
	_, err = other.Admit(otherCtx, observation, 0)
	require.ErrorIs(t, err, ErrInvalidData)
	require.NoError(t, other.Complete(t.Context(), false))
	require.NoError(t, f.session.ActivateDirect(t.Context(), f.use))
	require.NoError(t, f.source.Complete(t.Context(), false))
	require.NoError(t, f.end(t.Context()))
	require.Zero(t, f.charged)
	old := f.node
	nextEnd := f.tx.BeginMutationReads(nil)
	next, err := f.tx.BeginPendingMutationReads(t.Context(), nil, nil)
	require.NoError(t, err)
	_, err = next.Observation(t.Context(), old, nil)
	require.ErrorIs(t, err, ErrInvalidData, "old same-transaction handout is not a current statement receipt")
	_, err = f.session.Observation(t.Context(), old, nil)
	require.ErrorIs(t, err, ErrTransactionClosed)
	require.NoError(t, nextEnd(t.Context()))
}

func TestMutationPendingOwnMarkerPreservesLegacyHandouts(t *testing.T) {
	engine := newTestEngine(t)
	tx := beginAdjacencyTransaction(t, engine, false)
	_, err := tx.CreateNode(t.Context(), &Node{ID: "test:own", Properties: map[string]any{"score": int64(7)}})
	require.NoError(t, err)
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:end"})
	require.NoError(t, err)
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:r", StartNode: "test:own", EndNode: "test:end", Type: "R"}))
	end := tx.BeginMutationReads(nil)
	session, err := tx.BeginPendingMutationReads(t.Context(), nil, nil)
	require.NoError(t, err)
	scope := &MutationReadScope{Names: &MutationReadNames{Properties: []string{"score"}}}
	ctx, source, err := session.BeginSource(WithMutationReadScope(t.Context(), scope), []MutationPendingManifest{{Scope: scope, Selected: []*MutationReadScope{scope}}}, false)
	require.NoError(t, err)
	node, err := tx.GetNode(ctx, "test:own")
	require.NoError(t, err)
	node = NewNamespacedEngine(engine, "test").toUserNode(node, nodeUserView{})
	edge, err := tx.GetEdge(ctx, "test:r")
	require.NoError(t, err)
	require.True(t, node.IsWriteOwnedReadOrigin())
	require.True(t, edge.IsWriteOwnedReadOrigin())
	for _, copy := range []*Node{node, CopyNode(node)} {
		copy.MarkPartialImage()
		require.Nil(t, MutationReadOf(copy, nil))
		tx.HoldMutationRead(copy, nil)
		tx.BindMutationRead(copy, nil, scope, scope)
		tx.RejectMutationCandidate(copy, nil, true)
		observation, err := session.Observation(t.Context(), copy, nil)
		require.NoError(t, err)
		if copy == node {
			binding, err := source.Admit(t.Context(), observation, 0)
			require.NoError(t, err)
			use, err := binding.Use(0)
			require.NoError(t, err)
			require.NoError(t, session.ActivateDirect(t.Context(), use))
		}
	}
	require.Nil(t, MutationReadOf(nil, edge))
	require.Nil(t, MutationReadOf(nil, CopyEdge(edge)))
	observation, err := session.Observation(t.Context(), nil, CopyEdge(edge))
	require.NoError(t, err)
	binding, err := source.Admit(t.Context(), observation, 0)
	require.NoError(t, err)
	use, err := binding.Use(0)
	require.NoError(t, err)
	require.NoError(t, session.ActivateDirect(t.Context(), use))
	require.Empty(t, tx.mutationSources.handed, "physical-only markers cannot change legacy scope counts")
	require.NoError(t, source.Complete(t.Context(), false))
	require.NoError(t, end(t.Context()))
	require.NoError(t, tx.Commit())
	_, err = session.Observation(t.Context(), node, nil)
	require.ErrorIs(t, err, ErrTransactionClosed)
}

func TestMutationPendingQuotaCancellationAndEnd(t *testing.T) {
	for _, kind := range []string{"delivery_quota", "stream_delivery_quota", "cancel_activation", "ignored_end", "unresolved_domain"} {
		t.Run(kind, func(t *testing.T) {
			engine := newTestEngine(t)
			_, err := engine.CreateNode(t.Context(), &Node{ID: "test:source", Labels: []string{"Source"}})
			require.NoError(t, err)
			tx := beginAdjacencyTransaction(t, engine, false)
			end := tx.BeginMutationReads(nil)
			var charged int64
			refuse := false
			quota := errors.New("pending quota")
			session, err := tx.BeginPendingMutationReads(t.Context(), func(bytes int64) error {
				if refuse {
					return quota
				}
				charged += bytes
				return nil
			}, func(bytes int64) { charged -= bytes; require.GreaterOrEqual(t, charged, int64(0)) })
			require.NoError(t, err)
			scope := &MutationReadScope{Names: &MutationReadNames{}}
			ctx, source, err := session.BeginSource(WithMutationReadScope(t.Context(), scope), []MutationPendingManifest{{Scope: scope, Selected: []*MutationReadScope{scope}}}, kind == "unresolved_domain")
			require.NoError(t, err)
			_, err = tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
			require.NoError(t, err)
			if kind == "delivery_quota" {
				refuse = true
				_, err = tx.GetNode(ctx, "test:source")
				require.ErrorIs(t, err, quota)
			} else if kind == "stream_delivery_quota" {
				refuse = true
				err = tx.StreamNodesWithOptions(ctx, StreamNodesOptions{Label: "Source", QueryNodes: true}, func(*Node) error {
					t.Fatal("a refused observation must not reach the visitor")
					return nil
				})
				require.ErrorIs(t, err, quota)
				require.ErrorIs(t, end(t.Context()), quota)
				require.True(t, tx.MutationReadAborted())
			} else if kind == "cancel_activation" {
				node, err := tx.GetNode(ctx, "test:source")
				require.NoError(t, err)
				tx.BindMutationRead(node, nil, scope, scope)
				obs, err := session.Observation(t.Context(), node, nil)
				require.NoError(t, err)
				binding, err := source.Admit(t.Context(), obs, 0)
				require.NoError(t, err)
				use, err := binding.Use(0)
				require.NoError(t, err)
				canceled, cancel := context.WithCancel(t.Context())
				cancel()
				require.ErrorIs(t, session.ActivateDirect(canceled, use), context.Canceled)
				require.Error(t, source.Complete(t.Context(), false))
				require.NoError(t, end(t.Context()))
			} else if kind == "unresolved_domain" {
				require.NoError(t, source.Complete(t.Context(), false))
				require.Error(t, end(t.Context()), "empty point list cannot resolve a population")
			}
			require.Error(t, tx.Commit(), "ignored failure/End cannot publish")
			require.Zero(t, charged)
			require.ErrorIs(t, tx.Rollback(), ErrTransactionClosed)
			require.Zero(t, charged)
			_, err = engine.GetNode(t.Context(), "test:effect")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

func TestMutationPendingEmptyDomainRequiresComparison(t *testing.T) {
	engine := newTestEngine(t)
	tx := beginAdjacencyTransaction(t, engine, false)
	end := tx.BeginMutationReads(nil)
	session, err := tx.BeginPendingMutationReads(t.Context(), nil, nil)
	require.NoError(t, err)
	_, source, err := session.BeginSource(t.Context(), nil, true)
	require.NoError(t, err)
	require.NoError(t, source.Complete(t.Context(), true))
	require.NoError(t, tx.WithMutationReadComparison(t.Context(), nil, nil, func(comparison *MutationReadComparison) error {
		return comparison.ResolvePendingDomain(t.Context(), source, true)
	}))
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
	require.NoError(t, err)
	require.NoError(t, end(t.Context()))
	require.NoError(t, tx.Commit())
}

func TestMutationPendingDirectRestoresDroppedHandout(t *testing.T) {
	for _, peerFirst := range []bool{false, true} {
		name := "peer_after_activation"
		if peerFirst {
			name = "peer_before_activation"
		}
		t.Run(name, func(t *testing.T) {
			f := newPendingReadFixture(t, false)
			f.tx.DropMutationRead(MutationReadOf(f.node, nil))
			require.Empty(t, f.tx.mutationSources.handed)
			if peerFirst {
				f.peer(t, 5)
			}
			require.NoError(t, f.session.ActivateDirect(t.Context(), f.use))
			if !peerFirst {
				f.peer(t, 5)
			}
			require.NoError(t, f.source.Complete(t.Context(), false))
			_, err := f.tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
			require.NoError(t, err)
			require.NoError(t, f.end(t.Context()))
			require.ErrorIs(t, f.tx.Commit(), ErrConflict)
			require.Zero(t, f.charged)
		})
	}
}

func TestMutationPendingSameNamesKeepDistinctUses(t *testing.T) {
	f := newPendingReadFixture(t, false, 2)
	other, err := f.binding.Use(1)
	require.NoError(t, err)
	f.peer(t, 5)
	f.settle(t)
	require.NoError(t, f.source.Complete(t.Context(), false))
	require.NoError(t, f.compare(t, true))
	require.NoError(t, f.session.ActivateDirect(t.Context(), other))
	require.NoError(t, f.end(t.Context()))
	require.ErrorIs(t, f.tx.Commit(), ErrConflict)
	require.Zero(t, f.charged)
}

func TestMutationPendingLaterUsesOriginalSettlementPhase(t *testing.T) {
	f := newPendingReadFixture(t, false)
	f.peer(t, 5)
	_, err := f.tx.LockNodeForWrite(t.Context(), "test:source")
	require.NoError(t, err)
	phase, calls := 1, 0
	split := func(scopes []*MutationReadScope, held bool) MutationReadSplit {
		calls++
		require.True(t, held)
		require.Len(t, scopes, 1)
		if phase == 1 {
			return MutationReadSplit{Decided: &MutationReadNames{}, Later: scopes}
		}
		require.Equal(t, 2, phase, "split callback must never be retained beyond its actual boundary")
		return MutationReadSplit{Decided: scopes[0].Names}
	}
	require.NoError(t, f.tx.SettleMutationRead(t.Context(), "test:source", "", split))
	require.Empty(t, f.tx.mutationSources.entries)
	phase = 2
	require.NoError(t, f.tx.SettleMutationRead(t.Context(), "test:source", "", split))
	require.Empty(t, f.tx.mutationSources.entries)
	require.Equal(t, 2, calls)
	phase = 99
	require.NoError(t, f.session.ActivateDirect(t.Context(), f.use))
	require.NoError(t, f.source.Complete(t.Context(), false))
	require.NoError(t, f.end(t.Context()))
	require.Equal(t, 2, calls)
	require.ErrorIs(t, f.tx.Commit(), ErrConflict)
	require.Zero(t, f.charged)
}

func TestMutationPendingPopulationHandoffIsExact(t *testing.T) {
	engine := newTestEngine(t)
	tx := beginAdjacencyTransaction(t, engine, false)
	end := tx.BeginMutationReads(nil)
	session, err := tx.BeginPendingMutationReads(t.Context(), nil, nil)
	require.NoError(t, err)
	scope := &MutationReadScope{Names: &MutationReadNames{Labels: []string{"Counted"}}}
	ctx, source, err := session.BeginSource(WithMutationReadScope(t.Context(), scope), nil, true)
	require.NoError(t, err)
	other := &MutationReadScope{Names: scope.Names}
	parked, err := source.DeferPopulation(WithMutationReadScope(ctx, other))
	require.NoError(t, err)
	require.False(t, parked, "equal demand does not identify the admitted population")
	parked, err = source.DeferPopulation(WithMutationReadScope(t.Context(), scope))
	require.NoError(t, err)
	require.False(t, parked, "a scope without its native producer context is not authority")
	parked, err = source.DeferPopulation(ctx)
	require.NoError(t, err)
	require.True(t, parked)
	require.Zero(t, source.deliveries, "empty population still has a domain obligation")
	require.NoError(t, source.Complete(t.Context(), false))
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
	require.NoError(t, err)
	require.Error(t, end(t.Context()), "unresolved deferred population fails closed")
	require.True(t, tx.MutationReadAborted())
	require.Error(t, tx.Commit())
}

func TestMutationPendingNoAdvanceKeepsNativeGuards(t *testing.T) {
	f := newPendingReadFixture(t, false)
	require.NoError(t, f.session.ActivateDirect(t.Context(), f.use))
	require.NoError(t, f.source.Complete(t.Context(), false))
	kept, err := f.source.KeepLegacyNoAdvance(t.Context())
	require.NoError(t, err)
	require.True(t, kept)
	f.peer(t, 5)
	_, err = f.tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
	require.NoError(t, err)
	require.NoError(t, f.end(t.Context()))
	require.ErrorIs(t, f.tx.Commit(), ErrConflict, "unlocked direct source changed after evaluation still conflicts")
	require.Zero(t, f.charged)
}

func TestMutationPendingNoAdvanceDomainRechecksLaterLock(t *testing.T) {
	engine := newTestEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"score": int64(0)}})
	require.NoError(t, err)
	tx := beginAdjacencyTransaction(t, engine, false)
	_, err = tx.GetNode(t.Context(), "test:source")
	require.NoError(t, err)
	end := tx.BeginMutationReads(nil)
	session, err := tx.BeginPendingMutationReads(t.Context(), nil, nil)
	require.NoError(t, err)
	_, source, err := session.BeginSource(t.Context(), nil, true)
	require.NoError(t, err)
	require.NoError(t, source.Complete(t.Context(), false))
	kept, err := source.KeepLegacyNoAdvance(t.Context())
	require.NoError(t, err)
	require.True(t, kept)
	peer := beginAdjacencyTransaction(t, engine, false)
	node, err := peer.GetNode(t.Context(), "test:source")
	require.NoError(t, err)
	node.Properties["score"] = int64(5)
	require.NoError(t, peer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.NoError(t, peer.Commit())
	_, err = tx.LockNodeForWrite(t.Context(), "test:source")
	require.NoError(t, err)
	kept, err = source.KeepLegacyNoAdvance(t.Context())
	require.NoError(t, err)
	require.False(t, kept)
	require.Error(t, end(t.Context()), "a later authority advance cannot reuse an earlier no-advance retirement")
	require.True(t, tx.MutationReadAborted())
	require.Error(t, tx.Commit())
}

func TestMutationPendingLateAdmissionKeepsLegacyGuard(t *testing.T) {
	f := newPendingReadFixture(t, false)
	reads, source, err := f.session.BeginSource(WithMutationReadScope(t.Context(), f.scope), []MutationPendingManifest{{Scope: f.scope, Selected: []*MutationReadScope{f.scope}}}, false)
	require.NoError(t, err)
	node, err := f.tx.GetNode(reads, "test:source")
	require.NoError(t, err)
	f.tx.BindMutationRead(node, nil, f.scope, f.scope)
	observation, err := f.session.Observation(t.Context(), node, nil)
	require.NoError(t, err)
	f.peer(t, 5)
	f.settle(t)
	_, err = source.Admit(t.Context(), observation, 0)
	require.ErrorIs(t, err, ErrInvalidData)
	require.NoError(t, source.Complete(t.Context(), false))
	require.NoError(t, f.source.Complete(t.Context(), false))
	require.NoError(t, f.compare(t, true))
	require.NoError(t, f.end(t.Context()))
	require.ErrorIs(t, f.tx.Commit(), ErrConflict)
	require.Zero(t, f.charged)
}
