package bolt

import (
	"strings"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipEndpointPathWire(t *testing.T) {
	db := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	e := cypher.NewStorageExecutor(storage.NewNamespacedEngine(db, "db"))
	_, err := e.Execute(t.Context(), "CREATE (x)-[a:A]->(y), (x)-[b:B]->(y) CREATE [a]-[:C]->[b]", nil)
	require.NoError(t, err)
	r, err := e.Execute(t.Context(), "MATCH p=[a]-[:C]->[b] RETURN p", nil)
	require.NoError(t, err)
	require.Len(t, r.Rows, 1)
	for _, v5 := range []bool{false, true} {
		b, err := encodeRecordValueInto(t.Context(), nil, r.Rows[0][0], true, v5, "db")
		require.NoError(t, err)
		require.NotContains(t, string(b), "\x00rel/")
		require.Equal(t, byte(0xa3), b[0])
		for _, k := range []string{"endpoints", "relationships", "length", "startRelationship", "endRelationship"} {
			require.Contains(t, string(b), k)
		}
	}
}

func TestRelationshipEndpointDriverIdentity(t *testing.T) {
	driver := startIdleEndBolt(t, time.Minute)
	run := func(query string) []any {
		rows, err := idleEndRun(t, driver, query, nil, time.Minute)
		require.NoError(t, err, query)
		require.Len(t, rows, 1, query)
		return rows[0]
	}
	run(`CREATE (n)-[s:SAYS]->(h), (n)-[t:SAYS]->(h), (n)-[v:VIEW]->(h)
 CREATE [s]-[r:BACKS {k:'glint'}]->[v]
 CREATE [t]-[z:DISPUTES {k:'echo'}]->[r]
 CREATE (n)-[l:FLAGS]->[z] RETURN l.k`)
	row := run("MATCH p=[t]-[z:DISPUTES]->[r] RETURN p,t,z,r,[r,z,p],{inner:[z,r,p]},elementId(z),elementId(r),nodes(p),relationships(p)")
	require.Len(t, row, 10)
	require.IsType(t, neo4j.Relationship{}, row[1])
	source := row[1].(neo4j.Relationship)
	require.IsType(t, map[string]any{}, row[2])
	require.IsType(t, map[string]any{}, row[3])
	z, r := row[2].(map[string]any), row[3].(map[string]any)
	require.Equal(t, "DISPUTES", z["type"])
	require.Equal(t, "BACKS", r["type"])
	require.Equal(t, map[string]any{"k": "glint"}, r["properties"])
	require.Equal(t, r["_edgeId"], z["endRelationship"])
	require.NotContains(t, z, "endNode")
	require.Equal(t, row[6], z["elementId"])
	require.Equal(t, row[7], r["elementId"])
	require.Equal(t, source.ElementId, z["startElementId"])
	require.Equal(t, row[7], z["endElementId"])
	require.Equal(t, []any{r, z, row[0]}, row[4])
	require.Equal(t, map[string]any{"inner": []any{z, r, row[0]}}, row[5])
	require.Equal(t, []any{source, r}, row[8])
	require.Equal(t, []any{z}, row[9])
	require.Equal(t, map[string]any{"endpoints": row[8], "relationships": row[9], "length": int64(1)}, row[0])
	mixed := run("MATCH (n)-[l:FLAGS]->[z] RETURN n,l,z")
	flags := mixed[1].(map[string]any)
	require.Equal(t, mixed[0].(neo4j.Node).ElementId, flags["startElementId"])
	require.Equal(t, z["elementId"], flags["endElementId"])
	require.Equal(t, z, mixed[2])
}

func TestRelationshipEndpointRecordVersions(t *testing.T) {
	edge := storage.Edge{Database: "crew", ID: "link", Type: "EVIDENCE", StartNode: storage.EdgeEndpointID("5:other:x"), EndNode: "n"}
	for _, v5 := range []bool{false, true} {
		for _, value := range []any{edge, &edge, []storage.Edge{edge}, []*storage.Edge{&edge}, map[string]any{"items": []any{edge}}} {
			data, err := encodeRecordValueInto(t.Context(), nil, value, true, v5, "unrelated")
			require.NoError(t, err)
			for _, want := range []string{"5:crew:link", "5:crew:5:other:x", "4:crew:n", "startRelationship", "endNode"} {
				require.Contains(t, string(data), want)
			}
			require.NotContains(t, string(data), "\x00rel/")
		}
	}
}

func TestRelationshipEndpointRecordDatabase(t *testing.T) {
	edge := storage.Edge{ID: "link", Type: "FROM", StartNode: "a", EndNode: storage.EdgeEndpointID("b")}
	for _, v5 := range []bool{false, true} {
		row := []any{edge, []storage.Edge{edge}, []*storage.Edge{&edge}, []any{map[string]any{"r": &edge}}}
		data, err := encodeRecordListInto(t.Context(), nil, row, true, v5, "race")
		require.NoError(t, err)
		for _, want := range []string{"5:race:link", "4:race:a", "5:race:b"} {
			require.Equal(t, len(row), strings.Count(string(data), want), want)
		}
	}
}
