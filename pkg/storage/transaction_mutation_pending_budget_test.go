package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// The failure position is relative to the actual public operation, so each
// reserving boundary is refused without guessing a particular byte quota or
// mutating native state. Setup and all cleanup use the real native lifecycle.
func TestMutationPendingEveryReservationRefusesIgnoredCommit(t *testing.T) {
	for _, stage := range []string{"session", "source", "delivery", "own_delivery", "binding", "direct_names", "settlement_later", "end_replacement"} {
		t.Run(stage, func(t *testing.T) {
			run := func(t *testing.T, failAt int) int {
				t.Helper()
				engine := newTestEngine(t)
				_, err := engine.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"score": int64(0)}})
				require.NoError(t, err)
				tx := beginAdjacencyTransaction(t, engine, false)
				end := tx.BeginMutationReads(nil)
				_, err = tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
				require.NoError(t, err)
				var held int64
				calls, refusedAt := 0, 0
				quota := errors.New("pending boundary quota")
				reserve := func(bytes int64) error {
					calls++
					if refusedAt != 0 && calls == refusedAt {
						return quota
					}
					held += bytes
					return nil
				}
				release := func(bytes int64) { held -= bytes; require.GreaterOrEqual(t, held, int64(0)) }
				var session *MutationPendingSession
				var source *MutationPendingSource
				var reads context.Context
				scope := &MutationReadScope{Names: &MutationReadNames{Properties: []string{"score"}}}
				manifests := []MutationPendingManifest{{Scope: scope, Selected: []*MutationReadScope{scope}}}
				begin := func() error {
					var err error
					session, err = tx.BeginPendingMutationReads(t.Context(), reserve, release)
					return err
				}
				producer := func() error {
					var err error
					reads, source, err = session.BeginSource(WithMutationReadScope(t.Context(), scope), manifests, false)
					return err
				}
				var node *Node
				deliver := func() error { var err error; node, err = tx.GetNode(reads, "test:source"); return err }
				var observation MutationPendingObservation
				var binding MutationPendingBinding
				var use MutationPendingUse
				admit := func() error {
					var err error
					binding, err = source.Admit(t.Context(), observation, 0)
					if err == nil {
						use, err = binding.Use(0)
					}
					return err
				}
				var operation func() error
				if stage == "session" {
					operation = begin
				} else {
					require.NoError(t, begin())
					if stage == "source" {
						operation = producer
					} else {
						require.NoError(t, producer())
						switch stage {
						case "delivery":
							operation = deliver
						case "own_delivery":
							operation = func() error { _, err := tx.GetNode(reads, "test:effect"); return err }
						default:
							require.NoError(t, deliver())
							tx.BindMutationRead(node, nil, scope, scope)
							observation, err = session.Observation(t.Context(), node, nil)
							require.NoError(t, err)
							if stage == "binding" {
								operation = admit
							} else {
								require.NoError(t, admit())
								switch stage {
								case "direct_names":
									operation = func() error { return session.ActivateDirect(t.Context(), use) }
								case "settlement_later":
									_, err = tx.LockNodeForWrite(t.Context(), "test:source")
									require.NoError(t, err)
									later := []*MutationReadScope{{Names: &MutationReadNames{Properties: []string{"a"}}}, {Names: &MutationReadNames{Properties: []string{"b"}}}}
									operation = func() error {
										return tx.SettleMutationRead(t.Context(), "test:source", "", func([]*MutationReadScope, bool) MutationReadSplit {
											return MutationReadSplit{Decided: &MutationReadNames{}, Later: later}
										})
									}
								case "end_replacement":
									require.NoError(t, session.ActivateDirect(t.Context(), use))
									require.NoError(t, source.Complete(t.Context(), false))
									operation = func() error { return end(t.Context()) }
								}
							}
						}
					}
				}
				require.NotNil(t, operation)
				before := calls
				if failAt != 0 {
					refusedAt = before + failAt
				}
				err = operation()
				made := calls - before
				if failAt == 0 {
					require.NoError(t, err)
					require.Positive(t, made, "operation must exercise real metadata reservation")
					require.NoError(t, tx.Rollback())
				} else {
					require.ErrorIs(t, err, quota)
					require.True(t, tx.MutationReadAborted(), "reservation refusal must confirm native abort")
					_ = end(t.Context()) // Caller ignores the operation failure and finalizes anyway.
					require.Error(t, tx.Commit())
					require.ErrorIs(t, tx.Rollback(), ErrTransactionClosed)
				}
				require.Zero(t, held)
				_, err = engine.GetNode(t.Context(), "test:effect")
				require.ErrorIs(t, err, ErrNotFound)
				return made
			}
			count := run(t, 0)
			for nth := 1; nth <= count; nth++ {
				t.Run(string(rune('A'+nth-1)), func(t *testing.T) { run(t, nth) })
			}
		})
	}
}

func TestMutationPendingDerivedThenDirectRefusesCommit(t *testing.T) {
	f := newPendingReadFixture(t, false)
	f.peer(t, 5)
	f.settle(t)
	require.NoError(t, f.source.Complete(t.Context(), false))
	require.NoError(t, f.compare(t, true))
	_, err := f.tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
	require.NoError(t, err)
	require.ErrorIs(t, f.session.ActivateDirect(t.Context(), f.use), ErrInvalidData)
	require.True(t, f.tx.MutationReadAborted())
	_ = f.end(t.Context())
	require.Error(t, f.tx.Commit())
	require.Zero(t, f.charged)
	_, err = f.engine.GetNode(t.Context(), "test:effect")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestMutationPendingDomainOnlyKeepsNativePointAuthority(t *testing.T) {
	for _, mode := range []string{"peer_after_read", "canceled", "completed", "closed"} {
		t.Run(mode, func(t *testing.T) {
			engine := newTestEngine(t)
			_, err := engine.CreateNode(t.Context(), &Node{ID: "test:source", Properties: map[string]any{"score": int64(0)}})
			require.NoError(t, err)
			tx := beginAdjacencyTransaction(t, engine, false)
			end := tx.BeginMutationReads(nil)
			var held int64
			reservations := 0
			session, err := tx.BeginPendingMutationReads(t.Context(), func(bytes int64) error { reservations++; held += bytes; return nil }, func(bytes int64) { held -= bytes; require.GreaterOrEqual(t, held, int64(0)) })
			require.NoError(t, err)
			scope := &MutationReadScope{Names: &MutationReadNames{Properties: []string{"score"}}}
			reads, source, err := session.BeginSource(WithMutationReadScope(t.Context(), scope), nil, true)
			require.NoError(t, err)
			_, err = tx.CreateNode(t.Context(), &Node{ID: "test:effect"})
			require.NoError(t, err)
			beforeCalls, beforeHeld := reservations, held
			node, err := tx.GetNode(reads, "test:source")
			require.NoError(t, err)
			require.NotNil(t, MutationReadOf(node, nil), "domain cannot suppress the normal point handout")
			own, err := tx.GetNode(reads, "test:effect")
			require.NoError(t, err)
			require.Nil(t, mutationPhysicalReadOf(own, nil), "no potential point site means no OWN observation marker")
			require.Empty(t, session.observations)
			require.Empty(t, session.byKey)
			require.Equal(t, beforeCalls, reservations)
			require.Equal(t, beforeHeld, held)
			_, err = session.Observation(t.Context(), node, nil)
			require.ErrorIs(t, err, ErrInvalidData)
			switch mode {
			case "peer_after_read":
				peer := beginAdjacencyTransaction(t, engine, false)
				changed, err := peer.GetNode(t.Context(), "test:source")
				require.NoError(t, err)
				changed.Properties["score"] = int64(5)
				require.NoError(t, peer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: changed, Policy: ClientNodeEdits}))
				require.NoError(t, peer.Commit())
				require.NoError(t, source.Complete(t.Context(), false))
				require.NoError(t, tx.WithMutationReadComparison(t.Context(), nil, nil, func(c *MutationReadComparison) error { return c.ResolvePendingDomain(t.Context(), source, true) }))
				require.NoError(t, end(t.Context()))
				require.ErrorIs(t, tx.Commit(), ErrConflict)
			case "canceled":
				canceled, cancel := context.WithCancel(reads)
				cancel()
				_, err = tx.GetNode(canceled, "test:effect")
				require.ErrorIs(t, err, context.Canceled)
				_, err = source.DeferPopulation(canceled)
				require.ErrorIs(t, err, context.Canceled)
				require.Error(t, end(t.Context()))
				require.Error(t, tx.Commit())
			case "completed":
				require.NoError(t, source.Complete(t.Context(), false))
				_, err = tx.GetNode(reads, "test:effect")
				require.ErrorIs(t, err, ErrInvalidData)
				require.Error(t, tx.Commit())
			case "closed":
				require.NoError(t, tx.Rollback())
				_, err = tx.GetNode(reads, "test:effect")
				require.ErrorIs(t, err, ErrTransactionClosed)
				_, err = source.DeferPopulation(reads)
				require.ErrorIs(t, err, ErrTransactionClosed)
			}
			if tx.Status == TxStatusActive {
				require.NoError(t, tx.Rollback())
			}
			require.Zero(t, held)
			_, err = engine.GetNode(t.Context(), "test:effect")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}
