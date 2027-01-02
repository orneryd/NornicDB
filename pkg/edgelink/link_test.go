package edgelink_test

import (
	"context"
	"errors"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/edgelink"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func graph(t *testing.T) storage.Engine {
	owner := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	g := storage.NewNamespacedEngine(owner, "test")
	t.Cleanup(func() { require.NoError(t, owner.Close()) })
	for _, n := range []storage.NodeID{"a", "b", "c", "d"} {
		_, err := g.CreateNode(t.Context(), &storage.Node{ID: n, Labels: []string{"Event"}})
		require.NoError(t, err)
	}
	for _, f := range []struct {
		id   storage.EdgeID
		a, b storage.NodeID
	}{{"first", "a", "b"}, {"parallel", "a", "b"}, {"second", "c", "d"}} {
		require.NoError(t, g.CreateEdge(t.Context(), &storage.Edge{ID: f.id, Type: "CLAIM", StartNode: f.a, EndNode: f.b}))
	}
	return g
}

func TestLink(t *testing.T) {
	ctx, g := t.Context(), graph(t)
	l := edgelink.Link{ID: "step", From: "first", To: "second", Type: "PRECEDES", Properties: map[string]any{"validFrom": "2026-01-01"}}
	require.NoError(t, l.Create(ctx, g))
	require.Len(t, l.Properties, 1)
	for _, in := range []bool{true, false} {
		seed := "first"
		if in {
			seed = "second"
		}
		hits, err := edgelink.Read(ctx, g, storage.EdgeID(seed), "PRECEDES", in)
		require.NoError(t, err)
		require.Len(t, hits, 1)
		require.Equal(t, l.From, hits[0].Source.ID)
		require.Equal(t, l.To, hits[0].Target.ID)
		require.Equal(t, l.ID, hits[0].Relation.ID)
		require.Len(t, hits[0].Relation.Properties, 1)
		require.Equal(t, "2026-01-01", hits[0].Relation.Properties["validFrom"])
		require.Equal(t, storage.EdgeEndpointID(l.From), hits[0].Relation.StartNode)
		require.Equal(t, storage.EdgeEndpointID(l.To), hits[0].Relation.EndNode)
	}
	for _, id := range []storage.EdgeID{"parallel", "second"} {
		hits, err := edgelink.Read(ctx, g, id, "PRECEDES", false)
		require.NoError(t, err)
		require.Empty(t, hits)
	}
	require.ErrorIs(t, g.DeleteEdge(ctx, "second"), storage.ErrRelationshipReferenced)
	require.NoError(t, g.DeleteEdge(ctx, "step"))
	require.NoError(t, g.DeleteEdge(ctx, "second"))
	hits, err := edgelink.Read(ctx, g, "first", "PRECEDES", false)
	require.NoError(t, err)
	require.Empty(t, hits)
	require.ErrorIs(t, l.Create(ctx, g), storage.ErrNotFound)
}

type projected struct {
	storage.Engine
	hidden storage.EdgeID
	err    error
}

func (p projected) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if id == p.hidden {
		return nil, p.err
	}
	return p.Engine.GetEdge(ctx, id)
}

func TestScope(t *testing.T) {
	ctx, g := t.Context(), graph(t)
	l := edgelink.Link{ID: "step", From: "first", To: "second", Type: "BEFORE"}
	require.NoError(t, l.Create(ctx, g))
	for _, id := range []storage.EdgeID{"first", "second"} {
		denied := projected{g, id, storage.ErrNotFound}
		require.ErrorIs(t, l.Create(ctx, denied), storage.ErrNotFound)
		hits, err := edgelink.Read(ctx, denied, "first", "BEFORE", false)
		require.NoError(t, err)
		require.Empty(t, hits)
		failed := projected{g, id, errors.New("unavailable")}
		hits, err = edgelink.Read(ctx, failed, "first", "BEFORE", false)
		require.ErrorIs(t, err, failed.err)
		require.Nil(t, hits)
	}
}

func TestInvalidLinks(t *testing.T) {
	ctx, g := t.Context(), graph(t)
	l := edgelink.Link{ID: "claim", From: "first", To: "second", Type: "BEFORE"}
	require.ErrorIs(t, (edgelink.Link{}).Create(ctx, g), storage.ErrInvalidData)
	for _, key := range []string{"sourceEdgeId", "targetEdgeId"} {
		l.Properties = map[string]any{key: nil}
		require.ErrorIs(t, l.Create(ctx, g), storage.ErrInvalidData)
	}
	_, err := edgelink.Read(ctx, g, "", "BEFORE", false)
	require.ErrorIs(t, err, storage.ErrInvalidData)
	for i, props := range []map[string]any{nil, {"sourceEdgeId": "first"}, {"sourceEdgeId": "first", "targetEdgeId": "parallel"}} {
		require.NoError(t, g.CreateEdge(ctx, &storage.Edge{ID: []storage.EdgeID{"bare", "projected", "wrong"}[i], Type: "BEFORE", StartNode: "a", EndNode: "c", Properties: props}))
	}
	hits, err := edgelink.Read(ctx, g, "first", "BEFORE", false)
	require.NoError(t, err)
	require.Empty(t, hits)
}

func TestSharedSource(t *testing.T) {
	ctx, g := t.Context(), graph(t)
	l := edgelink.Link{ID: "correct", From: "parallel", To: "first", Type: "CORRECTS"}
	require.NoError(t, l.Create(ctx, g))
	hits, err := edgelink.Read(ctx, g, "first", "CORRECTS", true)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Equal(t, l.From, hits[0].Source.ID)
}
