package resolvers

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testutil"
	"github.com/orneryd/nornicdb/pkg/graphql/models"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestGraphQLQuotedNames(t *testing.T) {
	ctx := t.Context()
	db := testDB(t)
	resolver := NewResolver(db, testutil.DatabaseManager(t, db))
	m, q := &mutationResolver{resolver}, &queryResolver{resolver}
	for _, label := range []string{"Customer Account", "Account`Archive"} {
		t.Run(label, func(t *testing.T) {
			labels := []string{label, "Group"}
			key := "display-name"
			props := models.JSON{key: "Alpha"}
			n, err := m.CreateNode(ctx, models.CreateNodeInput{Labels: labels, Properties: props})
			require.NoError(t, err)
			require.Contains(t, n.Labels, label)
			require.Equal(t, "Alpha", n.Properties[key])
			next, err := m.UpdateNode(ctx, models.UpdateNodeInput{ID: n.ID, Properties: models.JSON{"office code": "CA"}})
			require.NoError(t, err)
			require.Equal(t, "CA", next.Properties["office code"])
			merged, err := m.MergeNode(ctx, labels, props, models.JSON{"office code": "DC"})
			require.NoError(t, err)
			require.Equal(t, n.ID, merged.ID)
			count, err := q.NodeCount(ctx, &label)
			require.NoError(t, err)
			require.Equal(t, 1, count)
			nodes, err := q.NodesByLabel(ctx, label, nil, nil)
			require.NoError(t, err)
			require.Len(t, nodes, 1)
			require.Equal(t, n.ID, nodes[0].ID)
			target, err := m.CreateNode(ctx, models.CreateNodeInput{Labels: []string{"Place"}})
			require.NoError(t, err)
			typ := "Works at " + label
			edge, err := m.CreateRelationship(ctx, models.CreateRelationshipInput{StartNodeID: n.ID, EndNodeID: target.ID, Type: typ, Properties: models.JSON{"start year": "2020"}})
			require.NoError(t, err)
			require.Equal(t, typ, edge.Type)
			rels, err := q.AllRelationships(ctx, []string{typ}, nil, nil)
			require.NoError(t, err)
			require.Len(t, rels, 1)
			require.Equal(t, edge.ID, rels[0].ID)
			byType, err := q.RelationshipsByType(ctx, typ, nil, nil)
			require.NoError(t, err)
			require.Equal(t, rels, byType)
			stats, err := q.Stats(ctx)
			require.NoError(t, err)
			require.Contains(t, stats.Labels, &models.LabelStats{Label: label, Count: 1})
			require.Contains(t, stats.RelationshipTypes, &models.RelationshipTypeStats{Type: typ, Count: 1})
		})
	}
}

func TestGraphQLReadsDuringRestore(t *testing.T) {
	ctx := t.Context()
	db := testDB(t)
	resolver := NewResolver(db, testutil.DatabaseManager(t, db))
	m, q := &mutationResolver{resolver}, &queryResolver{resolver}
	n, err := m.CreateNode(ctx, models.CreateNodeInput{Labels: []string{"Account"}})
	require.NoError(t, err)
	edge, err := m.CreateRelationship(ctx, models.CreateRelationshipInput{StartNodeID: n.ID, EndNodeID: n.ID, Type: "SELF"})
	require.NoError(t, err)
	missing, err := q.Node(ctx, "missing")
	require.NoError(t, err)
	require.Nil(t, missing)
	absent, err := q.Relationship(ctx, "missing")
	require.NoError(t, err)
	require.Nil(t, absent)
	found, err := q.Nodes(ctx, []string{n.ID, "missing"})
	require.NoError(t, err)
	require.Len(t, found, 1)
	native := storage.UnwrapEngine(db.GetBaseStorageForManager()).(*storage.BadgerEngine)
	path := filepath.Join(t.TempDir(), "snapshot")
	require.NoError(t, native.Backup(path))
	tx, err := native.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- native.Restore(path) }()
	defer func() { require.NoError(t, tx.Rollback()); require.NoError(t, <-done) }()
	require.Eventually(t, func() bool {
		_, err := native.GetNode(ctx, "restore:uncached")
		return errors.Is(err, storage.ErrStorageRestoring)
	}, 10*time.Second, time.Millisecond)
	t.Run("node", func(t *testing.T) { _, err := q.Node(ctx, n.ID); require.ErrorIs(t, err, storage.ErrStorageRestoring) })
	t.Run("nodes", func(t *testing.T) {
		rows, err := q.Nodes(ctx, []string{n.ID, "missing"})
		require.ErrorIs(t, err, storage.ErrStorageRestoring)
		require.Empty(t, rows)
	})
	t.Run("relationship", func(t *testing.T) {
		_, err := q.Relationship(ctx, edge.ID)
		require.ErrorIs(t, err, storage.ErrStorageRestoring)
	})
}
