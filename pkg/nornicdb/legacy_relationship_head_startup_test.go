package nornicdb

import (
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A clean v1.5.5 stop could certify derived indexes while a stored live
// relationship still had the tombstoned head left by an older MERGE. The
// public Cypher read/write path must agree after opening that store.
func TestCleanLegacyRelationshipHeadIsWritableAfterOpen(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfg := plaintextTestConfig()
	namespace := cfg.Database.DefaultDatabase
	if namespace == "" {
		namespace = "nornic"
	}
	engine, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
	require.NoError(t, err)
	for _, key := range []string{"a", "b", "c", "d"} {
		_, err := engine.CreateNode(ctx, &storage.Node{
			ID:         storage.NodeID(namespace + ":" + key),
			Labels:     []string{"LegacyHead"},
			Properties: map[string]any{"key": key},
		})
		require.NoError(t, err)
	}
	for _, pair := range [][2]string{{"a", "b"}, {"c", "d"}} {
		require.NoError(t, engine.CreateEdge(ctx, &storage.Edge{
			ID:        storage.EdgeID(namespace + ":edge-" + pair[0]),
			StartNode: storage.NodeID(namespace + ":" + pair[0]),
			EndNode:   storage.NodeID(namespace + ":" + pair[1]),
			Type:      "PD_COHELD",
		}))
	}
	hiddenID := storage.EdgeID(namespace + ":edge-a")
	head, err := engine.GetEdgeCurrentHead(ctx, hiddenID)
	require.NoError(t, err)
	require.NoError(t, engine.AppendEdgeTombstone(hiddenID, storage.MVCCVersion{
		CommitTimestamp: head.Version.CommitTimestamp.Add(time.Nanosecond),
		CommitSequence:  head.Version.CommitSequence + 1,
	}))
	// MarkCleanShutdown writes the old marker because this stand-alone store
	// has not run the new head attestation. This models the reported upgrade.
	require.NoError(t, engine.MarkCleanShutdown(ctx))
	require.NoError(t, engine.Close())

	db, err := Open(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	result, err := db.ExecuteCypher(ctx, `MATCH ()-[r:PD_COHELD]->() RETURN count(r)`, nil)
	require.NoError(t, err)
	require.Equal(t, int64(2), result.Rows[0][0])
	result, err = db.ExecuteCypher(ctx, `MATCH (a:LegacyHead {key: 'a'})-[r:PD_COHELD]->() SET r.probe = 1 RETURN count(r)`, nil)
	require.NoError(t, err)
	require.Equal(t, int64(1), result.Rows[0][0], "the formerly hidden relationship must be writable")
	_, err = db.ExecuteCypher(ctx, `MATCH (a:LegacyHead {key: 'a'})-[r:PD_COHELD]->() DELETE r`, nil)
	require.NoError(t, err)
	_, err = db.ExecuteCypher(ctx, `MATCH (a:LegacyHead {key: 'a'}) DELETE a`, nil)
	require.NoError(t, err)
}
