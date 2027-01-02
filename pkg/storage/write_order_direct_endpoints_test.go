package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestDirectWritesOrderAfterBufferedEndpoints: a direct relationship delete,
// a direct relationship move and a direct node delete read and write the
// relationship's endpoints (their labels for the positional counts, their
// adjacency). A relabel of such an endpoint the write-behind buffer
// acknowledged before the write is applied first, so the write sees the new
// labels and no replay runs under it; the counts end exact.
func TestDirectWritesOrderAfterBufferedEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name     string
		relabel  NodeID
		write    func(b *BadgerEngine) error
		start    map[string]int64
		end      map[string]int64
		typeLeft int64
	}{
		{
			name:    "relationship delete over a relabelled start",
			relabel: "test:n0",
			write:   func(b *BadgerEngine) error { return b.DeleteEdge(t.Context(), "test:r0") },
			start:   map[string]int64{"A": 0, "C": 0},
			end:     map[string]int64{"B": 0},
		},
		{
			name:    "relationship move off a relabelled start",
			relabel: "test:n0",
			write: func(b *BadgerEngine) error {
				return b.UpdateEdge(t.Context(), EdgeUpdateRequest{After: &Edge{ID: "test:r0", StartNode: "test:n2", EndNode: "test:n1", Type: "LINK"}})
			},
			start:    map[string]int64{"A": 0, "C": 0, "D": 1},
			end:      map[string]int64{"B": 1},
			typeLeft: 1,
		},
		{
			name:    "node delete cascading to a relabelled far end",
			relabel: "test:n1",
			write:   func(b *BadgerEngine) error { return b.DeleteNode(t.Context(), "test:n0") },
			start:   map[string]int64{"A": 0},
			end:     map[string]int64{"B": 0, "C": 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newWriteBehindTestEngine(t, time.Hour)
			for id, label := range map[NodeID]string{"test:n0": "A", "test:n1": "B", "test:n2": "D"} {
				_, err := b.CreateNode(t.Context(), &Node{ID: id, Labels: []string{label}})
				require.NoError(t, err)
			}
			require.NoError(t, b.CreateEdge(t.Context(), &Edge{ID: "test:r0", StartNode: "test:n0", EndNode: "test:n1", Type: "LINK"}))
			require.NoError(t, b.FlushWriteBehind(context.Background()))

			buffered, err := implicitWrite(b, func(tx *BadgerTransaction) error {
				return tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: tc.relabel, Labels: []string{"C"}}, Policy: ClientNodeEdits})
			})
			require.NoError(t, err)
			require.True(t, buffered, "the relabel is acknowledged, not yet applied")

			require.NoError(t, tc.write(b), "a direct write over an endpoint's acknowledged commit is refused")
			held, holdErr := b.writeBehind.holdsEntities(t.Context(), writtenEntities{nodes: []NodeID{tc.relabel}})
			require.NoError(t, holdErr)
			require.False(t, held,
				"the direct write ran before the endpoint's acknowledged relabel was applied")
			require.NoError(t, b.FlushWriteBehind(context.Background()))

			for label, want := range tc.start {
				got, err := b.EdgeCountByStartLabelInNamespace(context.Background(), "test", label, "LINK")
				require.NoError(t, err)
				require.Equal(t, want, got, "relationships starting at %s", label)
			}
			for label, want := range tc.end {
				got, err := b.EdgeCountByEndLabelInNamespace(context.Background(), "test", label, "LINK")
				require.NoError(t, err)
				require.Equal(t, want, got, "relationships ending at %s", label)
			}
			total, err := b.EdgeCountByTypeInNamespace(context.Background(), "test", "LINK")
			require.NoError(t, err)
			require.Equal(t, tc.typeLeft, total)
		})
	}
}

func TestDirectNodeWritesDrainOnlyChangedLabelIncidence(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after []string
		drained       bool
	}{
		{"properties only", []string{"B"}, []string{"B"}, false},
		{"label order only", []string{"B", "D"}, []string{"D", "B"}, false},
		{"changed label", []string{"B"}, []string{"C"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newWriteBehindTestEngine(t, time.Hour)
			ctx := t.Context()
			_, err := b.CreateNode(ctx, &Node{ID: "test:start", Labels: []string{"A"}})
			require.NoError(t, err)
			_, err = b.CreateNode(ctx, &Node{ID: "test:end", Labels: tc.before})
			require.NoError(t, err)
			buffered, err := implicitWrite(b, func(tx *BadgerTransaction) error {
				return tx.CreateEdge(ctx, &Edge{ID: "test:pending", StartNode: "test:start", EndNode: "test:end", Type: "LINK"})
			})
			require.NoError(t, err)
			require.True(t, buffered)
			require.Positive(t, b.writeBehind.PendingOps(), "the relationship is acknowledged but unapplied")
			node, err := b.GetNode(ctx, "test:end")
			require.NoError(t, err)
			node.Labels = tc.after
			node.Properties = map[string]interface{}{"changed": true}
			require.NoError(t, b.UpdateNode(ctx, NodeUpdateRequest{After: node}))
			if tc.drained {
				require.Zero(t, b.writeBehind.PendingOps(), "a physical relabel follows the incidence's acknowledgement")
			} else {
				require.Positive(t, b.writeBehind.PendingOps(), "a property write must not force an adjacency drain")
			}
			require.NoError(t, b.FlushWriteBehind(ctx))
			for _, label := range []string{"B", "C", "D"} {
				var want int64
				for _, current := range tc.after {
					if current == label {
						want = 1
					}
				}
				got, err := b.EdgeCountByEndLabelInNamespace(ctx, "test", label, "LINK")
				require.NoError(t, err)
				require.Equal(t, want, got, label)
			}
			stored, err := b.GetNode(ctx, "test:end")
			require.NoError(t, err)
			require.Equal(t, tc.after, stored.Labels)
			require.Equal(t, true, stored.Properties["changed"])
		})
	}
}

// Exercise more than one group of positional endpoint reads against both
// persisted and acknowledged nodes, plus a node created in the same commit.
func TestBufferedPositionalCountsKeepAuthoritativeEndpointLabels(t *testing.T) {
	t.Run("relationship only", func(t *testing.T) { checkBufferedPositionalCounts(t, false) })
	t.Run("staged endpoint", func(t *testing.T) { checkBufferedPositionalCounts(t, true) })
}

func checkBufferedPositionalCounts(t *testing.T, withStagedNode bool) {
	b := newWriteBehindTestEngine(t, time.Hour)
	ctx := t.Context()
	const storedTargets = 140

	_, err := b.CreateNode(ctx, &Node{ID: "test:start", Labels: []string{"Start"}})
	require.NoError(t, err)
	edges := make([]*Edge, 0, storedTargets+1)
	for i := 0; i < storedTargets; i++ {
		end := NodeID(fmt.Sprintf("test:end-%03d", i))
		_, err = b.CreateNode(ctx, &Node{ID: end, Labels: []string{"Old"}})
		require.NoError(t, err)
		edges = append(edges, &Edge{ID: EdgeID(fmt.Sprintf("test:link-%03d", i)), StartNode: "test:start", EndNode: end, Type: "LINK"})
	}
	require.NoError(t, b.FlushWriteBehind(ctx))

	buffered, err := implicitWrite(b, func(tx *BadgerTransaction) error {
		for _, index := range []int{0, storedTargets - 1} {
			node, err := tx.GetNode(ctx, edges[index].EndNode)
			if err != nil {
				return err
			}
			node.Labels = []string{"Relabelled"}
			if err := tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, buffered)

	buffered, err = implicitWrite(b, func(tx *BadgerTransaction) error {
		if withStagedNode {
			if _, err := tx.CreateNode(ctx, &Node{ID: "test:fresh", Labels: []string{"Own"}}); err != nil {
				return err
			}
			edges = append(edges, &Edge{ID: "test:link-fresh", StartNode: "test:start", EndNode: "test:fresh", Type: "LINK"})
		}
		return tx.BulkCreateEdges(ctx, edges)
	})
	require.NoError(t, err)
	require.True(t, buffered)
	wantLabels := map[string]int64{"Old": storedTargets - 2, "Relabelled": 2, "Own": 0}
	if withStagedNode {
		wantLabels["Own"] = 1
	}
	check := func() {
		for label, want := range wantLabels {
			got, err := b.EdgeCountByEndLabelInNamespace(ctx, "test", label, "LINK")
			require.NoError(t, err)
			require.Equal(t, want, got, "label %s", label)
		}
		total, err := b.EdgeCountByStartLabelInNamespace(ctx, "test", "Start", "LINK")
		require.NoError(t, err)
		require.Equal(t, int64(len(edges)), total)
	}
	check()
	require.NoError(t, b.FlushWriteBehind(ctx))
	check()

	buffered, err = implicitWrite(b, func(tx *BadgerTransaction) error {
		for _, edge := range edges {
			changed := *edge
			changed.Properties = map[string]any{"rank": int64(7)}
			if err := tx.UpdateEdge(ctx, EdgeUpdateRequest{After: &changed}); err != nil {
				return err
			}
		}
		return nil
	})
	require.NoError(t, err)
	require.True(t, buffered)
	check()
	require.NoError(t, b.FlushWriteBehind(ctx))
	check()
	stored, err := b.GetEdge(ctx, edges[len(edges)-1].ID)
	require.NoError(t, err)
	require.EqualValues(t, 7, stored.Properties["rank"])
}
