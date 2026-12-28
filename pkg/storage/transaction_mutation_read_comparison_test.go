package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMutationReadPhaseChargesOnlyChangedStagedImages(t *testing.T) {
	ctx := t.Context()
	tx := beginAdjacencyTransaction(t, newTestEngine(t), false)
	for i := range 64 {
		_, err := tx.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("test:node-%d", i)), Labels: []string{"Staged"}})
		require.NoError(t, err)
	}
	var charged int64
	reserve := func(bytes int64) error { charged += bytes; return nil }
	release := func(bytes int64) { charged -= bytes }
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, reserve, release)
	require.NoError(t, err)
	defer phase.Close()
	require.Less(t, charged, int64(1024), "capture must not copy the 64 unchanged staged nodes")

	node, err := tx.GetNode(ctx, "test:node-0")
	require.NoError(t, err)
	node.Labels = []string{"Changed"}
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.Less(t, charged, int64(2048), "one replacement retains one historical image")

	require.NoError(t, tx.WithMutationReadComparison(ctx, reserve, release, func(comparison *MutationReadComparison) error {
		return comparison.WithPhase(ctx, phase, func(reader *BadgerTransaction) error {
			nodes, err := reader.GetNodesByLabel(ctx, "Staged")
			require.NoError(t, err)
			require.Len(t, nodes, 64)
			return nil
		})
	}))
	phase.Close()
	require.Zero(t, charged)
}

func TestMutationReadPhaseKeepsRecreatedEdgeTombstone(t *testing.T) {
	ctx := t.Context()
	fixture := newTwoNodeNamespaceTransactionFixture(t)
	edge := &Edge{ID: "test:replacement", StartNode: "test:a", EndNode: "test:b", Type: "R"}
	require.NoError(t, fixture.engine.CreateEdge(ctx, edge))
	tx := fixture.begin(t)
	before, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer before.Close()
	require.NoError(t, tx.DeleteEdge(ctx, edge.ID))
	deleted, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer deleted.Close()
	edge.Type = "Replacement"
	require.NoError(t, tx.CreateEdge(ctx, edge))
	after, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer after.Close()
	require.NoError(t, tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
		for _, tc := range []struct {
			phase *MutationReadPhase
			kind  string
		}{{before, "R"}, {deleted, ""}, {after, "Replacement"}} {
			require.NoError(t, comparison.WithPhase(ctx, tc.phase, func(reader *BadgerTransaction) error {
				got, err := reader.GetEdge(ctx, edge.ID)
				if tc.kind == "" {
					require.ErrorIs(t, err, ErrNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.kind, got.Type)
				}
				return nil
			}))
		}
		return nil
	}))
}

func TestMutationReadPhaseKeepsItsOwnNodeCreation(t *testing.T) {
	ctx := t.Context()
	tx := beginAdjacencyTransaction(t, newTestEngine(t), false)
	var charged int64
	reserve := func(bytes int64) error { charged += bytes; return nil }
	release := func(bytes int64) { charged -= bytes }
	capture := func() *MutationReadPhase {
		phase, err := tx.CaptureMutationReadPhase(ctx, []string{"score"}, nil, reserve, release)
		require.NoError(t, err)
		t.Cleanup(phase.Close)
		return phase
	}
	before := capture()
	phaseBytes := charged
	const id = "test:staged"
	_, err := tx.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"score": int64(0)}})
	require.NoError(t, err)
	require.Equal(t, phaseBytes, charged, "a later CREATE must not allocate an absence record in the older phase")
	created := capture()
	node, err := tx.GetNode(ctx, id)
	require.NoError(t, err)
	node.Properties["score"] = int64(1)
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.Equal(t, 1, tx.OperationCount(), "the write still coalesces into its staged CREATE")
	updated := capture()
	require.NoError(t, tx.DeleteGraphNode(ctx, id, CascadeEdges))
	deleted := capture()
	_, err = tx.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"score": int64(2)}})
	require.NoError(t, err)
	recreated := capture()

	require.NoError(t, tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
		for _, tc := range []struct {
			phase *MutationReadPhase
			score int64
		}{{before, -1}, {created, 0}, {updated, 1}, {deleted, -1}, {recreated, 2}} {
			require.NoError(t, comparison.WithPhase(ctx, tc.phase, func(reader *BadgerTransaction) error {
				node, err := reader.GetNodeProjected(ctx, id, []string{"score"})
				if tc.score < 0 {
					require.ErrorIs(t, err, ErrNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.score, node.Properties["score"])
				}
				return nil
			}))
		}
		return nil
	}))
}

func TestMutationReadComparisonKeepsOneCommittedCut(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		name := "physical"
		if buffered {
			name = "buffered_then_drained"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{synchronous: !buffered})
			if buffered {
				engine.writeBehind.SetDelayBounds(time.Hour, time.Hour)
			}
			write := func(score int64, extra bool) {
				bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
					node, err := tx.GetNode(ctx, "test:a")
					if errors.Is(err, ErrNotFound) {
						_, err = tx.CreateNode(ctx, &Node{ID: "test:a", Labels: []string{"Counted"}, Properties: map[string]any{"score": score}})
						if err != nil {
							return err
						}
						_, err = tx.CreateNode(ctx, &Node{ID: "test:b", Labels: []string{"End"}})
						if err != nil {
							return err
						}
						return tx.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R", Properties: map[string]any{"score": score}})
					}
					if err != nil {
						return err
					}
					node.Properties["score"] = score
					if err = tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}); err != nil {
						return err
					}
					edge, err := tx.GetEdge(ctx, "test:r")
					if err != nil {
						return err
					}
					before := CopyEdge(edge)
					edge.Properties["score"] = score
					if err = tx.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: edge}); err != nil {
						return err
					}
					if extra {
						_, err = tx.CreateNode(ctx, &Node{ID: "test:later", Labels: []string{"Counted"}})
					}
					return err
				})
			}
			write(0, false)
			original, err := engine.BeginTransaction(ctx, OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = original.Rollback() })
			require.NoError(t, original.SetNamespace("test"))
			pinned, err := original.GetNode(ctx, "test:a")
			require.NoError(t, err)
			require.Equal(t, int64(0), pinned.Properties["score"])
			phase, err := original.CaptureMutationReadPhase(ctx, []string{"score"}, []string{"score"}, nil, nil)
			require.NoError(t, err)
			defer phase.Close()
			write(5, false)
			var escaped *MutationReadComparison
			err = original.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
				escaped = comparison
				write(9, true)
				if buffered {
					require.NoError(t, engine.FlushWriteBehind(ctx))
				}
				for range 2 {
					err := comparison.WithPhase(ctx, phase, func(reader *BadgerTransaction) error {
						node, err := reader.GetNodeProjected(ctx, "test:a", []string{"score"})
						require.NoError(t, err)
						require.Equal(t, int64(5), node.Properties["score"])
						edge, err := reader.GetEdge(ctx, "test:r")
						require.NoError(t, err)
						require.Equal(t, int64(5), edge.Properties["score"])
						nodes, err := reader.GetNodesByLabel(ctx, "Counted")
						require.NoError(t, err)
						require.Len(t, nodes, 1)
						require.Equal(t, NodeID("test:a"), nodes[0].ID)
						edges, err := reader.GetEdgesByType(ctx, "R")
						require.NoError(t, err)
						require.Len(t, edges, 1)
						require.Equal(t, int64(5), edges[0].Properties["score"])
						adjacent, err := reader.IncidentEdges(ctx, "test:a")
						require.NoError(t, err)
						require.Len(t, adjacent, 1)
						require.Equal(t, EdgeID("test:r"), adjacent[0].ID)
						_, err = reader.GetNode(ctx, "test:later")
						require.ErrorIs(t, err, ErrNotFound)
						return nil
					})
					require.NoError(t, err)
				}
				return nil
			})
			require.NoError(t, err)
			require.ErrorIs(t, escaped.WithPhase(ctx, phase, func(*BadgerTransaction) error { t.Fatal("closed comparison invoked callback"); return nil }), ErrTransactionClosed)
			live, err := engine.GetNode(ctx, "test:a")
			require.NoError(t, err)
			require.Equal(t, int64(9), live.Properties["score"])
		})
	}
}

func TestMutationReadPhaseOwnImagesAndCoalescing(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	var charged int64
	reserve := func(bytes int64) error { charged += bytes; return nil }
	release := func(bytes int64) { charged -= bytes; require.GreaterOrEqual(t, charged, int64(0)) }
	empty, err := tx.CaptureMutationReadPhase(ctx, []string{"score"}, []string{}, reserve, release)
	require.NoError(t, err)
	defer empty.Close()
	_, err = tx.CreateNode(ctx, &Node{ID: "test:own", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(0), "unrelated": make([]byte, 64<<10)}})
	require.NoError(t, err)
	created, err := tx.CaptureMutationReadPhase(ctx, []string{"score"}, []string{}, reserve, release)
	require.NoError(t, err)
	defer created.Close()
	require.Less(t, charged, int64(16<<10), "projected OWN phases must not copy the unrelated 64 KiB body")
	for i := int64(1); i <= 20; i++ {
		node, err := tx.GetNode(ctx, "test:own")
		require.NoError(t, err)
		node.Properties["score"] = i
		require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	}
	require.Equal(t, 1, tx.OperationCount(), "read phases must not disable CREATE/SET coalescing")
	updated, err := tx.CaptureMutationReadPhase(ctx, []string{"score"}, []string{}, reserve, release)
	require.NoError(t, err)
	defer updated.Close()
	err = tx.WithMutationReadComparison(ctx, reserve, release, func(comparison *MutationReadComparison) error {
		for _, tc := range []struct {
			phase  *MutationReadPhase
			score  int64
			exists bool
		}{{empty, 0, false}, {created, 0, true}, {updated, 20, true}} {
			require.NoError(t, comparison.WithPhase(ctx, tc.phase, func(reader *BadgerTransaction) error {
				node, err := reader.GetNodeProjected(ctx, "test:own", []string{"score"})
				if !tc.exists {
					require.ErrorIs(t, err, ErrNotFound)
					return nil
				}
				require.NoError(t, err)
				require.Equal(t, tc.score, node.Properties["score"])
				require.NotContains(t, node.Properties, "unrelated")
				return nil
			}))
		}
		return nil
	})
	require.NoError(t, err)
	empty.Close()
	created.Close()
	updated.Close()
	require.Zero(t, charged)
	require.NoError(t, tx.Commit())
	stored, err := engine.GetNode(ctx, "test:own")
	require.NoError(t, err)
	require.Equal(t, int64(20), stored.Properties["score"])
	require.Len(t, stored.Properties["unrelated"], 64<<10)
}

func TestMutationReadComparisonFailureAbortsIgnoredCertification(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	_, err = tx.CreateNode(ctx, &Node{ID: "test:must-not-publish"})
	require.NoError(t, err)
	var charged int64
	reserve := func(bytes int64) error { charged += bytes; return nil }
	release := func(bytes int64) { charged -= bytes }
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, reserve, release)
	require.NoError(t, err)
	err = tx.WithMutationReadComparison(ctx, reserve, release, func(comparison *MutationReadComparison) error {
		_ = comparison.WithPhase(ctx, phase, func(*BadgerTransaction) error { return ErrConflict })
		return nil // a caller ignoring the callback error cannot certify success
	})
	require.ErrorIs(t, err, ErrConflict)
	require.Error(t, tx.Commit())
	require.Zero(t, charged)
	_, err = engine.GetNode(ctx, "test:must-not-publish")
	require.ErrorIs(t, err, ErrNotFound)
	phase.Close()
	require.Zero(t, charged)
}

func TestMutationReadComparisonRejectsMutation(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer phase.Close()
	require.NoError(t, tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
		return comparison.WithPhase(ctx, phase, func(reader *BadgerTransaction) error {
			_, err := reader.CreateNode(ctx, &Node{ID: "test:no"})
			require.ErrorIs(t, err, ErrHistoricalReadOnly)
			_, err = reader.LockNodeForWrite(ctx, "test:no")
			require.ErrorIs(t, err, ErrHistoricalReadOnly)
			reader.mu.Lock()
			err = reader.advanceSnapshotLocked(ctx, true)
			reader.mu.Unlock()
			require.ErrorIs(t, err, ErrHistoricalReadOnly)
			return nil
		})
	}))
	_, err = engine.GetNode(ctx, "test:no")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestMutationReadPhaseKeepsNegativeOwnShadows(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	for _, node := range []*Node{{ID: "test:a", Labels: []string{"Counted"}}, {ID: "test:b", Labels: []string{"End"}}} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	node, err := tx.GetNode(ctx, "test:a")
	require.NoError(t, err)
	before, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer before.Close()
	node.Labels = []string{"Other"}
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	edge, err := tx.GetEdge(ctx, "test:r")
	require.NoError(t, err)
	oldEdge := CopyEdge(edge)
	edge.Type = "S"
	require.NoError(t, tx.UpdateEdge(ctx, EdgeUpdateRequest{Before: oldEdge, After: edge}))
	after, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer after.Close()
	require.NoError(t, tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
		for _, cell := range []struct {
			phase       *MutationReadPhase
			label, kind string
		}{{before, "Counted", "R"}, {after, "Other", "S"}, {before, "Counted", "R"}} {
			require.NoError(t, comparison.WithPhase(ctx, cell.phase, func(reader *BadgerTransaction) error {
				for _, label := range []string{"Counted", "Other"} {
					nodes, err := reader.GetNodesByLabel(ctx, label)
					require.NoError(t, err)
					if label == cell.label {
						require.Len(t, nodes, 1)
						require.Equal(t, NodeID("test:a"), nodes[0].ID)
					} else {
						require.Empty(t, nodes)
					}
				}
				for _, kind := range []string{"R", "S"} {
					edges, err := reader.GetEdgesByType(ctx, kind)
					require.NoError(t, err)
					if kind == cell.kind {
						require.Len(t, edges, 1)
						require.Equal(t, EdgeID("test:r"), edges[0].ID)
					} else {
						require.Empty(t, edges)
					}
				}
				return nil
			}))
		}
		return nil
	}))
}

func TestMutationReadPhaseKeepsDeferredDeleteEndpointVisibility(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	for _, node := range []*Node{{ID: "test:a", Labels: []string{"Counted"}}, {ID: "test:b"}} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", RejectConnected))
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, nil, nil)
	require.NoError(t, err)
	defer phase.Close()
	// Later removal must not change the earlier pending DELETE read phase.
	require.NoError(t, tx.DeleteEdge(ctx, "test:r"))
	require.NoError(t, tx.WithMutationReadComparison(ctx, nil, nil, func(comparison *MutationReadComparison) error {
		return comparison.WithPhase(ctx, phase, func(reader *BadgerTransaction) error {
			node, err := reader.GetNode(ctx, "test:a")
			require.NoError(t, err)
			require.Equal(t, NodeID("test:a"), node.ID)
			visible, answered := reader.RelationshipEndpointVisible("test:a")
			require.True(t, answered)
			require.True(t, visible)
			nodes, err := reader.GetNodesByLabel(ctx, "Counted")
			require.NoError(t, err)
			require.Empty(t, nodes)
			edges, err := reader.IncidentEdges(ctx, "test:a")
			require.NoError(t, err)
			require.Len(t, edges, 1)
			require.Equal(t, EdgeID("test:r"), edges[0].ID)
			return nil
		})
	}))
}

func TestMutationReadComparisonPendingIndexLease(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := tx.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "test:r", StartNode: "test:a", EndNode: "test:b", Type: "R"}))
	var charged int64
	reserve := func(bytes int64) error { charged += bytes; return nil }
	release := func(bytes int64) { charged -= bytes; require.GreaterOrEqual(t, charged, int64(0)) }
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{}, []string{}, reserve, release)
	require.NoError(t, err)
	phaseBytes := charged
	require.NoError(t, tx.WithMutationReadComparison(ctx, reserve, release, func(comparison *MutationReadComparison) error {
		comparisonBytes := charged
		require.NoError(t, comparison.WithPhase(ctx, phase, func(reader *BadgerTransaction) error {
			require.Greater(t, charged, comparisonBytes)
			require.Len(t, reader.pendingAdjacency, 2)
			require.Len(t, reader.pendingBetween, 1)
			edges, err := reader.IncidentEdges(ctx, "test:a")
			require.NoError(t, err)
			require.Len(t, edges, 1)
			require.Equal(t, EdgeID("test:r"), edges[0].ID)
			require.Empty(t, reader.snapshotEdgeByID)
			require.Empty(t, reader.snapshotLabelNodes)
			return nil
		}))
		require.Equal(t, comparisonBytes, charged)
		return nil
	}))
	require.Equal(t, phaseBytes, charged)
	phase.Close()
	require.Zero(t, charged)
	phase.Close()
	require.Zero(t, charged)
}

func TestMutationReadComparisonRetainsProducerLeaseThroughClose(t *testing.T) {
	ctx := t.Context()
	engine, policy := pr1655PresenceLifetimeEngine(t)
	pr1655PresenceLifetimeCreate(t, engine, "test:buffered")
	original := pr1655PresenceLifetimeReader(t, engine)
	generation := original.beginPresence.active
	reserved := policy.Reserved()
	require.Positive(t, reserved)
	var charged int64
	err := original.WithMutationReadComparison(ctx,
		func(bytes int64) error { charged += bytes; return nil },
		func(bytes int64) { charged -= bytes; require.GreaterOrEqual(t, charged, int64(0)) },
		func(comparison *MutationReadComparison) error {
			require.Contains(t, comparison.generations, generation)
			require.NoError(t, engine.FlushWriteBehind(context.Background()))
			require.True(t, generation.queueRetired.Load())
			require.False(t, generation.leasesReleased.Load())
			require.Equal(t, reserved, policy.Reserved())
			// No WithPhase callback or original mutex is held. Real engine close
			// may retire all registered transaction presences synchronously.
			require.NoError(t, engine.Close())
			require.Equal(t, int64(1), generation.beginPins.Load(), "comparison owns the final canonical generation pin")
			require.False(t, generation.leasesReleased.Load())
			require.Equal(t, reserved, policy.Reserved(), "borrowed bodies stay charged to their original producer lease")
			state := comparison.buffered[mutationSourceKey{kind: bufferedNodeEntity, id: "test:buffered"}]
			require.NotNil(t, state.node)
			require.Equal(t, "buffered presence", state.node.Properties["body"])
			return ErrStorageClosed
		})
	require.ErrorIs(t, err, ErrStorageClosed)
	require.Zero(t, generation.beginPins.Load())
	require.True(t, generation.leasesReleased.Load())
	require.Zero(t, policy.Reserved())
	require.Zero(t, charged)
}

func TestMutationReadPhaseSelectedTypedListBudget(t *testing.T) {
	ctx := t.Context()
	engine := newTestEngine(t)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	_, err = tx.CreateNode(ctx, &Node{ID: "test:vector", Properties: map[string]any{"value": make([]float32, 1<<18)}})
	require.NoError(t, err)
	refused := errors.New("phase metadata quota")
	var requested int64
	phase, err := tx.CaptureMutationReadPhase(ctx, []string{"value"}, []string{}, func(bytes int64) error {
		requested = bytes
		if bytes > 64<<10 {
			return refused
		}
		return nil
	}, func(int64) {})
	require.NoError(t, err, "marking a phase does not copy an unchanged staged image")
	defer phase.Close()
	err = tx.DeleteGraphNode(ctx, "test:vector", CascadeEdges)
	require.ErrorIs(t, err, refused)
	require.GreaterOrEqual(t, requested, int64(1<<20), "selected typed list backing is owned by the phase")
	require.Error(t, tx.Commit(), "ignoring a refused phase must not publish its earlier create")
	_, err = engine.GetNode(ctx, "test:vector")
	require.ErrorIs(t, err, ErrNotFound)
}
