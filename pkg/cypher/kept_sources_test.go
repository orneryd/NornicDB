package cypher

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// keptProcedureSources names where the rows of each procedure come from whose result may be
// kept. Only what databaseStateOf holds may stand here: the graph, the schema and the search of
// the database; and what the key has: the arguments and the embedding model. A procedure that
// reads anything else is not declared Deterministic.
var keptProcedureSources = map[string]string{
	"db.labels":                            "graph, schema (order)",
	"db.relationshipTypes":                 "graph, schema (order)",
	"db.propertyKeys":                      "graph",
	"db.indexes":                           "schema, search (state of vector and full-text indexes)",
	"db.constraints":                       "schema",
	"db.schema.nodeTypeProperties":         "graph, schema",
	"db.schema.relTypeProperties":          "graph, schema",
	"db.schema.visualization":              "graph, schema",
	"nornicdb.version":                     "the program",
	"db.rerank":                            "arguments, search (reranker)",
	"db.index.vector.embed":                "arguments, embedding model",
	"db.index.vector.queryNodes":           "graph, schema, search, embedding model",
	"db.index.vector.queryRelationships":   "graph, schema, search, embedding model",
	"db.index.fulltext.queryNodes":         "graph, schema, search",
	"db.index.fulltext.queryRelationships": "graph, schema, search",
	"db.rretrieve":                         "graph, search (reranker), embedding model",
	"db.retrieveRelationships":             "graph, search (relationships), embedding model",
	"db.retrieveGraph":                     "graph, search (relationships), embedding model",
	"db.rretrieveGraph":                    "graph, search (relationships, reranker), embedding model",
	"apoc.cypher.run":                      "the statement it runs",
	"apoc.cypher.doitall":                  "the statement it runs",
}

// keptFunctions are the functions whose value rests on their arguments, and on the graph
// (startNode, endNode, exists, apoc.node.degree, apoc.nodes.connected and the ends of a
// relationship). file and linenumber belong to LOAD CSV, which is never kept.
const keptFunctions = `
	__nornic_acyclic __nornic_haslabels __nornic_interpolate __nornic_labelpredicate __nornic_map_from_pairs
	__nornic_path_selector __nornic_repeatable_elements __nornic_vector __nornic_vector_distance __nornic_vector_norm abs
	acos all allReduce allshortestpaths any apoc.coll.avg apoc.coll.contains apoc.coll.containsall apoc.coll.containsany
	apoc.coll.flatten apoc.coll.frequencies apoc.coll.indexof apoc.coll.intersection apoc.coll.max apoc.coll.min
	apoc.coll.occurrences apoc.coll.pairs apoc.coll.partition apoc.coll.reverse apoc.coll.sort apoc.coll.sortnodes
	apoc.coll.split apoc.coll.subtract apoc.coll.sum apoc.coll.toset apoc.coll.union apoc.coll.unionall apoc.coll.zip
	apoc.convert.fromjsonlist apoc.convert.fromjsonmap apoc.convert.tojson apoc.convert.topythonjson apoc.map.clean
	apoc.map.fromlists apoc.map.frompairs apoc.map.merge apoc.map.removekey apoc.map.removekeys apoc.map.setkey
	apoc.meta.istype apoc.meta.type apoc.node.degree apoc.node.id apoc.node.labels apoc.nodes.connected apoc.path.combine
	apoc.path.elements apoc.path.slice apoc.rel.endnode apoc.rel.id apoc.rel.startnode apoc.rel.type apoc.temporal.format
	apoc.text.join apoc.util.md5 apoc.util.sha1 apoc.util.sha256 asin atan atan2 avg btrim cardinality ceil ceiling
	char_length character_length coalesce coll.distinct coll.flatten coll.indexOf coll.insert coll.max coll.min
	coll.remove coll.sort collect collect_list cos cosh cot coth count date.day date.dayofweek date.dayofyear date.hour
	date.minute date.month date.ordinalday date.quarter date.second date.week date.weekyear date.year datetime.day
	datetime.dayofweek datetime.dayofyear datetime.fromepoch datetime.fromepochmillis datetime.hour datetime.minute
	datetime.month datetime.ordinalday datetime.quarter datetime.second datetime.week datetime.weekyear datetime.year
	degrees distance duration duration.between duration.inDays duration.inMonths duration.inSeconds duration_between e
	elementId endNode exists exp file floor format haversin head id isEmpty isNaN kalman.adaptive.init
	kalman.adaptive.process kalman.init kalman.predict kalman.process kalman.reset kalman.state kalman.velocity.init
	kalman.velocity.predict kalman.velocity.process keys labels last left length linenumber lineString ln log log10 lower
	lpad ltrim max min nodes none normalize nullIf path_length percentile_cont percentile_disc percentileCont
	percentileDisc pi point point.contains point.crs point.distance point.height point.intersects point.latitude
	point.longitude point.srid point.withinBBox point.withindistance point.x point.y point.z polygon power properties
	property_exists radians range reduce relationships replace reveal reverse right round rpad rtrim shortestpath sign
	sin single sinh size split sqrt startNode stdev stdev_pop stdev_samp stdevp string.indexOf string.join
	string.regexReplace substring sum tail tan tanh text.locate toBoolean toBooleanList toBooleanOrNull toFloat
	toFloatList toFloatOrNull toInt toInteger toIntegerList toIntegerOrNull toLower toString toStringList toStringOrNull
	toUpper trim type upper uuid.leastSignificantBits uuid.mostSignificantBits uuid.v5 valueType vector
	vector.similarity.cosine vector.similarity.euclidean vector_dimension_count vector_distance vector_norm
`

// Whoever adds a procedure or function whose result may be kept says here where it comes from.
func TestEverySourceOfAKeptResultIsNamed(t *testing.T) {
	ensureBuiltInProceduresRegistered()
	var procedures []string
	for _, spec := range globalProcedureRegistry.ListBuiltIns() {
		if spec.ResultCache.Deterministic {
			procedures = append(procedures, spec.Name)
		}
	}
	require.ElementsMatch(t, slices.Collect(maps.Keys(keptProcedureSources)), procedures)
	stable := make(map[string]bool)
	for name, volatility := range functionCacheDeclarations {
		if volatility == functionStable {
			stable[name] = true
		}
	}
	for _, name := range strings.Fields(keptFunctions) {
		require.True(t, stable[lowerASCII(name)], "%s is not kept any more", name)
		delete(stable, lowerASCII(name))
	}
	require.Empty(t, stable, "a function that is not classified would be kept")
	unknown := ProcedureSpec{Name: "test.unclassified", Mode: ProcedureModeRead}
	require.False(t, unknown.ResultCache.Deterministic, "a procedure that nobody has classified is not kept")
}

// What does not come from the graph, the schema or the search is read anew each time.
func TestResultFromAnotherSourceIsNotKept(t *testing.T) {
	require.False(t, isCacheableReadQuery("MATCH (n) RETURN policy(n)"))
	require.False(t, isCacheableReadQuery("CALL db.index.stats()"))
	for _, statement := range []string{"SHOW INDEXES", "SHOW CONSTRAINTS", "SHOW DATABASES", "SHOW PROCEDURES", "SHOW FUNCTIONS", "SHOW SETTINGS", "SHOW TRANSACTIONS",
		"SHOW USERS", "SHOW ROLES", "SHOW PRIVILEGES", "SHOW CURRENT USER", "PROFILE MATCH (n) RETURN n", "LOAD CSV FROM 'file:///a.csv' AS line RETURN line"} {
		require.False(t, isCacheableReadQuery(statement), statement)
	}
	engine := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(engine, "test")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(t.Context(), "UNWIND range(1, 20) AS i CREATE (:Doc {id: 'n' + i, k: i})", nil)
	require.NoError(t, err)
	ask := func(statement string) string {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
		return fmt.Sprint(result.Rows)
	}

	const policy = "MATCH (n:Doc {id: 'n1'}) RETURN policy(n).accessCount AS n"
	const id = "MATCH (n:Doc {id: 'n1'}) RETURN elementId(n) AS id"
	parts := strings.Split(strings.Trim(ask(id), "[]"), ":")
	target := "test:" + parts[len(parts)-1]
	for count := int64(3); count < 5; count++ {
		_, err := unwrapBadgerEngine(store).WriteAccessMeta(context.Background(), knowledgepolicy.AccessMetaWriteRequest{Mode: knowledgepolicy.RecordState, EntityID: target,
			Entry: &knowledgepolicy.AccessMetaEntry{TargetID: target, TargetScope: knowledgepolicy.ScopeNode, Fixed: knowledgepolicy.AccessMetaFixedFields{AccessCount: count, LastAccessedAt: time.Now().UnixNano()}}})
		require.NoError(t, err)
		require.Equal(t, fmt.Sprintf("[[%d]]", count), ask(policy))
	}
}

// The vectors of relationships are made after the relationships are written. A result of a
// search that came before them ends with them.
func TestKeptSearchOfRelationshipsEndsWithTheirVectors(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(t.Context(), "CREATE (:Doc {name: 'a'})-[:CITES {reason: 'other words'}]->(:Doc {name: 'b'})", nil)
	require.NoError(t, err)
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { _ = service.Close() })
	made := make(chan struct{})
	service.EnableRelationshipSearch(func(ctx context.Context, _ *storage.Edge) (search.RelationshipEmbedding, error) {
		select {
		case <-made:
			return search.RelationshipEmbedding{Vectors: [][]float32{{1, 0}}}, nil
		case <-ctx.Done():
			return search.RelationshipEmbedding{}, ctx.Err()
		}
	})
	require.NoError(t, service.BuildIndexes(t.Context()))
	service.StartRelationshipIndex()
	exec.SetSearchService(service)
	ask := func() int {
		result, err := exec.Execute(t.Context(), "CALL db.retrieveRelationships({query: 'nothing alike', embedding: [1.0, 0.0], limit: 5}) YIELD relationship RETURN type(relationship) AS type", nil)
		require.NoError(t, err)
		return len(result.Rows)
	}
	require.Zero(t, ask())
	require.Zero(t, ask())
	close(made)
	require.Eventually(t, func() bool { return service.RelationshipEmbeddingCount() == 1 }, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, ask())
}
