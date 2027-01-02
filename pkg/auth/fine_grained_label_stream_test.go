package auth

import (
	"context"
	"errors"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type labelScanProbe struct {
	storage.Engine
	opts    storage.StreamNodesOptions
	visited int
	native  bool
}

func (s *labelScanProbe) StreamNodesByLabelProjected(_ context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	if !s.native {
		return storage.ErrNotImplemented
	}
	s.opts = storage.StreamNodesOptions{Label: label, Projection: properties}
	s.visited++
	return visit(&storage.Node{ID: "selected", Labels: []string{label}, Properties: map[string]any{
		"tenant": "blue", "name": "visible", "bio": "bio", "secret": true,
	}})
}

// Deliberately ignore the label hint, as storage is permitted to do.
func (s *labelScanProbe) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	s.opts = opts
	s.visited = 0
	for _, row := range []struct{ id, label, tenant string }{
		{"other", "Company", "blue"},
		{"denied", "Person", "red"},
		{"visible", "Person", "blue"},
		{"tail", "Person", "blue"},
	} {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.visited++
		node := &storage.Node{ID: storage.NodeID(row.id), Labels: []string{row.label}, Properties: map[string]any{"tenant": row.tenant, "name": row.id, "bio": "bio", "secret": true}}
		if err := visit(node); err != nil {
			return err
		}
	}
	return nil
}

func TestFineGrainedLabelStreamStopsAfterVisibleProjection(t *testing.T) {
	const traverse = "graph.node.traverse"
	policy, err := CompileFineGrainedPolicy([]FineGrainedAction{
		{ID: traverse, ResourceKind: FineGrainedNode},
		{ID: fgacTestReadProperty, ResourceKind: FineGrainedNode, Property: true},
	}, FineGrainedCatalog{
		Definitions: []FineGrainedEntitlement{
			{ID: "all", Action: traverse, Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db"}},
			{ID: "blue", Action: traverse, Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db", Predicate: &FineGrainedPredicate{Property: "tenant", Operator: "=", Value: "blue"}}},
			{ID: "hide-name", Action: fgacTestReadProperty, Deny: true, Scope: FineGrainedScope{
				Kind: FineGrainedNode, DatabaseID: "db", Properties: []string{"name"},
				Predicate: &FineGrainedPredicate{Property: "tenant", Operator: "=", Value: "blue"},
			}},
			{ID: "view", Action: fgacTestReadProperty, Scope: FineGrainedScope{Kind: FineGrainedNode, DatabaseID: "db", Properties: []string{"name", "bio"}}},
		},
		Assignments: map[string][]string{"reader": {"blue", "view"}, "static": {"all", "view"}, "masked": {"all", "view", "hide-name"}},
	})
	require.NoError(t, err)
	request := &FineGrainedRequest{Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(db string) string { return db }}
	engine := &labelScanProbe{}
	view := request.Graph(engine, "db")
	stream, ok := view.(storage.ProjectedLabelNodeReader)
	require.True(t, ok, "a scoped MATCH must be able to stop the label reader at the last requested visible row")
	for _, tc := range []struct {
		projection []string
		want       map[string]any
	}{
		{[]string{"name", "secret"}, map[string]any{"name": "visible"}},
		{[]string{}, map[string]any{}},
		{nil, map[string]any{"name": "visible", "bio": "bio"}},
	} {
		err := stream.StreamNodesByLabelProjected(t.Context(), "Person", tc.projection, func(node *storage.Node) error {
			require.Equal(t, storage.NodeID("visible"), node.ID)
			require.Equal(t, tc.want, node.Properties)
			return storage.ErrIterationStopped
		})
		require.ErrorIs(t, err, storage.ErrIterationStopped)
		require.Equal(t, 3, engine.visited)
		require.Equal(t, "Person", engine.opts.Label)
		require.True(t, engine.opts.ApplyDecayFilter)
		require.Nil(t, engine.opts.Projection, "the tenant predicate needs fields outside the requested projection")
	}
	require.ErrorIs(t, stream.StreamNodesByLabelProjected(t.Context(), "Person", nil, nil), storage.ErrInvalidData)
	failure := errors.New("reader stopped")
	require.ErrorIs(t, stream.StreamNodesByLabelProjected(t.Context(), "Person", nil, func(*storage.Node) error { return failure }), failure)

	// Names alone are insufficient to authorize the tenant predicate.
	err = view.StreamNodesWithOptions(t.Context(), storage.StreamNodesOptions{
		Label: "Person", QueryNodes: true, StripEmbeddings: true, PropertyKeysOnly: true, IDsOnly: true,
	}, func(node *storage.Node) error {
		require.False(t, engine.opts.PropertyKeysOnly)
		require.False(t, engine.opts.IDsOnly, "whether a node is visible depends on its labels and properties")
		require.NotContains(t, node.Properties, "secret")
		return storage.ErrIterationStopped
	})
	require.ErrorIs(t, err, storage.ErrIterationStopped)

	// An ordinary filtered scan must still authorize all properties before
	// the caller's predicate runs and before applying the output projection.
	err = view.StreamNodesWithOptions(t.Context(), storage.StreamNodesOptions{
		Projection: []string{"bio"},
		PropertyFilter: func(props map[string]any) bool {
			require.NotContains(t, props, "secret")
			return props["name"] == "visible"
		},
	}, func(node *storage.Node) error {
		require.Equal(t, map[string]any{"bio": "bio"}, node.Properties)
		return storage.ErrIterationStopped
	})
	require.ErrorIs(t, err, storage.ErrIterationStopped)

	// Neither a conditional grant nor a callback failure may be lost at the
	// optional label-reader boundary. In particular, do not restart a stream
	// if a consumer itself returns ErrNotImplemented.
	for _, role := range []string{"reader", "static", "masked"} {
		engine := &labelScanProbe{native: true}
		principal := &FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: request.DatabaseID}
		reader := principal.Graph(engine, "db").(storage.ProjectedLabelNodeReader)
		projection := []string{"name", "secret"}
		err := reader.StreamNodesByLabelProjected(t.Context(), "Person", projection, func(node *storage.Node) error {
			require.Equal(t, storage.NodeID("selected"), node.ID)
			if role == "masked" {
				require.Empty(t, node.Properties)
			} else {
				require.Equal(t, map[string]any{"name": "visible"}, node.Properties)
			}
			return storage.ErrNotImplemented
		})
		require.ErrorIs(t, err, storage.ErrNotImplemented)
		require.Equal(t, 1, engine.visited)
		if role != "static" {
			require.Nil(t, engine.opts.Projection)
		} else {
			require.Equal(t, projection, engine.opts.Projection)
		}
	}
}
