package storage

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/stretchr/testify/require"
)

// Each read that a wrapper passes on gives the nodes that the way without it gives, which is
// GetNode: an ordinary one and an outdated version, but none that is suppressed by hand or
// has faded, and none of another database. Direct and buffered.
func TestPassedReadsHideWhatGetNodeHides(t *testing.T) {
	for name, buffered := range map[string]bool{"direct": false, "buffered": true} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			raw, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour}))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, raw.Close()) })
			schema := raw.GetSchemaForNamespace("one")
			require.NoError(t, schema.AddConstraint(Constraint{Name: "time", Type: ConstraintTemporal, Label: "Version", Properties: []string{"key", "from", "to"}}))
			require.NoError(t, schema.CreateDecayProfileBundle(knowledgepolicy.DecayProfileBundle{Name: "fades", Scope: knowledgepolicy.ScopeNode, Function: knowledgepolicy.DecayFunctionExponential,
				HalfLifeSeconds: 3600, VisibilityThreshold: 0.5, ScoreFrom: knowledgepolicy.ScoreFromVersion, Enabled: true, DecayEnabled: true}))
			require.NoError(t, schema.CreateDecayProfileBinding(knowledgepolicy.DecayProfileBinding{Name: "fading", TargetLabels: []string{"Fading"}, ProfileRef: "fades"}))
			raw.SetDecayEnabled(true)
			journal, err := NewWAL(t.TempDir(), nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, journal.Close()) })
			server := NewWALEngine(raw, journal)
			view := NewNamespacedEngine(server, "one")
			stale := time.Now().Add(-100 * time.Hour)
			ids := []NodeID{"ordinary", "outdated", "suppressed", "faded", "elsewhere"}
			for _, id := range ids {
				node := &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"title": string(id)}, ChunkEmbeddings: [][]float32{{1, 0}}, EmbedMeta: map[string]any{"chunk_count": 1}}
				engine := view
				switch id {
				case "outdated":
					node.Labels = []string{"Doc", "Version"}
					node.Properties["key"], node.Properties["from"], node.Properties["to"] = "k", stale.AddDate(-2, 0, 0), stale.AddDate(-1, 0, 0)
				case "faded":
					node.Labels, node.CreatedAt, node.UpdatedAt = []string{"Doc", "Fading"}, stale, stale
				case "elsewhere":
					engine = NewNamespacedEngine(server, "two")
				}
				_, err := engine.CreateNode(ctx, node)
				require.NoError(t, err)
			}
			require.NoError(t, view.SetManualSuppression(ctx, StoredEntityNodeKind, "suppressed", true))
			var want []NodeID
			for _, id := range ids {
				if _, err := view.GetNode(ctx, id); err == nil {
					want = append(want, id)
				} else {
					require.ErrorIs(t, err, ErrNotFound)
				}
			}
			require.Equal(t, []NodeID{"ordinary", "outdated"}, want)

			reads := PassedReads{view}
			single := func(read func(context.Context, NodeID) (*Node, error)) (found []NodeID) {
				for _, id := range ids {
					node, err := read(ctx, id)
					if errors.Is(err, ErrNotFound) {
						continue
					}
					require.NoError(t, err)
					require.Equal(t, id, node.ID)
					require.Equal(t, string(id), node.Properties["title"])
					found = append(found, id)
				}
				return found
			}
			walk := func(read func(visit func(*Node) error) error) (found []NodeID) {
				require.NoError(t, read(func(node *Node) error { found = append(found, node.ID); return nil }))
				slices.Sort(found)
				return found
			}
			require.Equal(t, want, single(reads.GetQueryNode))
			require.Equal(t, want, single(reads.GetNodeWithoutEmbeddings))
			require.Equal(t, want, single(reads.GetNodeLatestEffective))
			require.Equal(t, want, single(func(ctx context.Context, id NodeID) (*Node, error) {
				return reads.GetNodeProjected(ctx, id, []string{"title"})
			}))
			require.Equal(t, want, single(func(ctx context.Context, id NodeID) (*Node, error) {
				meta, err := reads.GetNodeEmbeddingMeta(ctx, id)
				if err == nil {
					require.EqualValues(t, 1, meta["chunk_count"])
				}
				return &Node{ID: id, Properties: map[string]any{"title": string(id)}}, err
			}))
			require.True(t, reads.BatchGetNodesWithoutEmbeddingsSupported())
			require.Equal(t, want, walk(func(visit func(*Node) error) error {
				nodes, err := reads.BatchGetNodesWithoutEmbeddings(ctx, ids)
				for _, node := range nodes {
					require.Empty(t, node.ChunkEmbeddings)
					_ = visit(node)
				}
				return err
			}))
			require.Equal(t, want, walk(func(visit func(*Node) error) error {
				return reads.ReadNodeSelection(ctx, NodeSelection{IDs: ids}, func(_ int, node *Node) error { return visit(node) })
			}))
			require.Equal(t, want, walk(func(visit func(*Node) error) error {
				return reads.StreamNodesByLabelProjected(ctx, "Doc", []string{"title"}, visit)
			}))
			require.Equal(t, server.LastWriteTime(), PassedReads{server}.LastWriteTime())
			require.Zero(t, reads.LastWriteTime(), "the view of a database keeps the time of the whole store to itself")
		})
	}
}
