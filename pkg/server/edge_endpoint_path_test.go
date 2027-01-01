package server

import (
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointHTTPPath(t *testing.T) {
	db := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	e := cypher.NewStorageExecutor(storage.NewNamespacedEngine(db, "db"))
	_, err := e.Execute(t.Context(), "CREATE (x)-[a:A {n:1}]->(y) CREATE (x)-[:C]->[a]", nil)
	require.NoError(t, err)
	r, err := e.Execute(t.Context(), "MATCH p=(x)-[:C]->[a] RETURN p", nil)
	require.NoError(t, err)
	require.Len(t, r.Rows, 1)
	s := &Server{}
	val, _, err := s.transactionHTTPValue(t.Context(), r.Rows[0][0], "db")
	require.NoError(t, err)
	require.IsType(t, map[string]any{}, val)
	m := val.(map[string]any)
	require.Equal(t, int64(1), m["length"])
	require.Len(t, m["relationships"], 1)
	require.Len(t, m["endpoints"], 2)
	require.Equal(t, int64(1), m["endpoints"].([]any)[1].(map[string]any)["n"])
}
