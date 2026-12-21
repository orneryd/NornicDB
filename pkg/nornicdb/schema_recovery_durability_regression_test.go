package nornicdb

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func schemaRecoveryDurabilityConfig() *Config {
	cfg := DefaultConfig()
	cfg.Database.EncryptionPassword = externalTestPassword
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.WALSnapshotInterval = time.Hour
	return cfg
}

func schemaDefinitionNames(definition *storage.SchemaDefinition) (constraints, propertyIndexes, rangeIndexes, vectorIndexes map[string]bool) {
	constraints = make(map[string]bool, len(definition.Constraints))
	for _, constraint := range definition.Constraints {
		constraints[constraint.Name] = true
	}
	propertyIndexes = make(map[string]bool, len(definition.PropertyIndexes))
	for _, idx := range definition.PropertyIndexes {
		propertyIndexes[idx.Name] = true
	}
	rangeIndexes = make(map[string]bool, len(definition.RangeIndexes))
	for _, idx := range definition.RangeIndexes {
		rangeIndexes[idx.Name] = true
	}
	vectorIndexes = make(map[string]bool, len(definition.VectorIndexes))
	for _, idx := range definition.VectorIndexes {
		vectorIndexes[idx.Name] = true
	}
	return constraints, propertyIndexes, rangeIndexes, vectorIndexes
}

// A rebuilt snapshot's NODE KEY and multi-property UNIQUE rules must keep
// refusing duplicates, and indexed lookups must not return the same node
// twice after its indexed property is updated.
func TestOpenRebuildPreservesNodeKeyConstraintsAndIndexedLookups(t *testing.T) {
	root := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	db, err := Open(root, cfg)
	require.NoError(t, err)
	exec := func(query string) {
		t.Helper()
		_, err := db.ExecuteCypher(t.Context(), query, nil)
		require.NoError(t, err, query)
	}
	exec("CREATE (:Plain {k: 1, v: 'old'})")
	exec("CREATE (:Pair {a: 1, b: 2})")
	exec("CREATE (:Comp {a: 1, b: 2})")
	exec("CREATE (:Indexed {k: 1, v: 'old'})")
	exec("CREATE CONSTRAINT plain_key FOR (n:Plain) REQUIRE n.k IS NODE KEY")
	exec("CREATE CONSTRAINT pair_key FOR (n:Pair) REQUIRE (n.a, n.b) IS NODE KEY")
	exec("CREATE CONSTRAINT comp_unique FOR (n:Comp) REQUIRE (n.a, n.b) IS UNIQUE")
	exec("CREATE INDEX indexed_k FOR (n:Indexed) ON (n.k)")
	w, ok := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.True(t, ok)
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(root, "snapshots")))
	require.NoError(t, db.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("damaged"), 0600))
	db, err = Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	for _, query := range []string{
		"CREATE (:Plain {k: 1})",
		"CREATE (:Pair {a: 1, b: 2})",
		"CREATE (:Comp {a: 1, b: 2})",
	} {
		_, err := db.ExecuteCypher(t.Context(), query, nil)
		require.Error(t, err, "recovered constraints must refuse %s", query)
	}
	exec("MATCH (n:Indexed {k: 1}) SET n.v = 'new'")
	result, err := db.ExecuteCypher(t.Context(), "MATCH (n:Indexed {k: 1}) RETURN n.v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"new"}}, result.Rows, "an indexed lookup must return each node once")
	exec("MATCH (n:Indexed {k: 1}) SET n.k = 99")
	exec("MATCH (n:Indexed {k: 99}) SET n.k = 1")
	result, err = db.ExecuteCypher(t.Context(), "MATCH (n:Indexed {k: 1}) RETURN n.v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"new"}}, result.Rows, "changing the indexed value and back must keep one posting")
	exec("MERGE (n:Indexed {k: 1}) ON MATCH SET n.v = 'merged'")
	result, err = db.ExecuteCypher(t.Context(), "MATCH (n:Indexed {k: 1}) RETURN n.v", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"merged"}}, result.Rows, "MERGE ON MATCH SET must not duplicate the recovered posting")
}

// Schema changes made through the server's database-manager engine after the
// last recovery snapshot must still be replayed after a rebuild, including
// when ordinary writes of known labels follow them.
func TestOpenRebuildRetainsServerCommittedSchemaChanges(t *testing.T) {
	root := t.TempDir()
	cfg := schemaRecoveryDurabilityConfig()
	db, err := Open(root, cfg)
	require.NoError(t, err)
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), nil)
	require.NoError(t, err)
	engine, err := manager.GetStorage(db.defaultDatabaseName())
	require.NoError(t, err)
	writer := cypher.NewStorageExecutor(engine)
	exec := func(query string) {
		t.Helper()
		_, err := writer.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
	}
	exec("CREATE (:Person {name: 'alice', age: 30, email: 'alice@example.com', vec: [1.0, 0.0]})")
	exec("CREATE INDEX person_name FOR (n:Person) ON (n.name)")
	w, ok := db.GetBaseStorageForManager().(*storage.WALEngine)
	require.True(t, ok)
	require.NoError(t, w.CreateRecoveryBaseline(t.Context(), filepath.Join(root, "snapshots")))
	exec("CREATE RANGE INDEX late_range FOR (n:Person) ON (n.age)")
	exec("CREATE CONSTRAINT late_unique FOR (n:Person) REQUIRE n.email IS UNIQUE")
	exec("CREATE VECTOR INDEX late_vector FOR (n:Person) ON (n.vec) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	exec("DROP INDEX person_name")
	exec("CREATE (:Person {name: 'bob', email: 'bob@example.com'})")
	exec("CREATE (:Person {name: 'carol', email: 'carol@example.com'})")

	checkChanges := func(definition *storage.SchemaDefinition, when string) {
		t.Helper()
		constraints, propertyIndexes, rangeIndexes, vectorIndexes := schemaDefinitionNames(definition)
		require.True(t, constraints["late_unique"], when+": late UNIQUE constraint")
		require.True(t, propertyIndexes["late_range"] || rangeIndexes["late_range"], when+": late range index")
		require.True(t, vectorIndexes["late_vector"], when+": late vector index")
		require.False(t, propertyIndexes["person_name"], when+": dropped index must stay dropped")
	}
	live, err := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), db.defaultDatabaseName()).GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	checkChanges(live, "before stop")
	require.NoError(t, db.Close())
	require.NoError(t, manager.Close())
	require.NoError(t, os.WriteFile(filepath.Join(root, "MANIFEST"), []byte("damaged"), 0600))
	db, err = Open(root, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	rebuilt, err := storage.NewNamespacedEngine(db.GetBaseStorageForManager(), db.defaultDatabaseName()).GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	checkChanges(rebuilt, "after rebuild")
	_, err = db.ExecuteCypher(t.Context(), "CREATE (:Person {name: 'dup', email: 'alice@example.com'})", nil)
	require.Error(t, err, "rebuilt store must keep the post-snapshot UNIQUE constraint")
	// Open starts search-index warmup asynchronously. Under package-level load,
	// the vector procedure may still be building when schema replay completes.
	require.Eventually(t, func() bool {
		status := db.GetDatabaseSearchStatus(db.defaultDatabaseName())
		return status.Initialized && status.Ready
	}, 30*time.Second, 100*time.Millisecond, "restored vector index must become ready")
	vectorResult, err := db.ExecuteCypher(t.Context(), "CALL db.index.vector.queryNodes('late_vector', 1, [1.0, 0.0]) YIELD node RETURN node.name", nil)
	require.NoError(t, err, "rebuilt store must keep the post-snapshot vector index")
	require.Equal(t, [][]any{{"alice"}}, vectorResult.Rows)
}
