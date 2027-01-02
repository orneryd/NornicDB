package cypher

import (
	"cmp"
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The streams only read: a read-only caller may run them.
func TestGDSStreamsOnlyRead(t *testing.T) {
	for _, query := range []string{"CALL gds.louvain.stream('g')", "CALL gds.nodeSimilarity.stream('g')", "CALL gds.nodeSimilarity.filtered.stream('g')", "CALL gds.nodeSimilarity.rows.stream([], {sourceNode: 'a'})"} {
		require.NoError(t, AuthorizeReadOnlyQuery(t.Context(), query), query)
		require.False(t, QueryPermissionRequirements(t.Context(), query, RawSource).Write, query)
	}
}

// gdsReaderPolicy lets role "public" see the labels Doc and Thing and the
// property name only and role "all" everything; role "streams" may run every
// procedure but gds.graph.project.
func gdsReaderPolicy(t *testing.T) func(role string) context.Context {
	t.Helper()
	node := func(id, action string, scope auth.FineGrainedScope) auth.FineGrainedEntitlement {
		scope.Kind = auth.FineGrainedNode
		return auth.FineGrainedEntitlement{ID: id, Action: action, Scope: scope}
	}
	relationship := func(id, action string) auth.FineGrainedEntitlement {
		return auth.FineGrainedEntitlement{ID: id, Action: action, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}}
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			node("docs", "graph.node.traverse", auth.FineGrainedScope{Types: []string{"Doc", "Thing"}}),
			node("nodes", "graph.node.traverse", auth.FineGrainedScope{}),
			node("name", "graph.node.property.read", auth.FineGrainedScope{Properties: []string{"name"}}),
			node("properties", "graph.node.property.read", auth.FineGrainedScope{}),
			relationship("relationships", "graph.relationship.traverse"),
			relationship("weights", "graph.relationship.property.read"),
			{ID: "procedures", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "streaming", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, Properties: []string{"gds.louvain.stream", "gds.graph.list"}}},
		},
		Assignments: map[string][]string{
			"public":  {"database", "docs", "name", "relationships", "weights", "procedures"},
			"all":     {"database", "nodes", "properties", "relationships", "weights", "procedures"},
			"streams": {"database", "nodes", "properties", "relationships", "weights", "streaming"},
		},
	})
	require.NoError(t, err)
	return func(role string) context.Context {
		return auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{
			Access: policy.ForRoles([]string{role}), Fingerprint: role, DatabaseID: func(string) string { return "gds-access" },
		})
	}
}

// A graph belongs to the login that made it and holds what that login sees; the
// streams, the row similarity and a node filter see no more than it does.
func TestGDSStreamsKeepLoginsApart(t *testing.T) {
	exec := newGDSStatementExecutor(t, "agglogin")
	gdsStatementRows(t, exec, t.Context(), "CREATE (a:Doc {name: 'a', secret: 1}), (b:Doc {name: 'b', secret: 2}), (h:Hidden {name: 'h', secret: 3}), (x:Thing {name: 'x'}), (a)-[:H]->(x), (b)-[:H]->(x), (h)-[:H]->(x)")
	as := gdsReaderPolicy(t)
	const project = "MATCH (s)-[:H]->(t) RETURN gds.graph.project('mine', s, t, {sourceNodeProperties: {secret: coalesce(s.secret, 0)}, targetNodeProperties: null}).nodeCount"
	require.Equal(t, [][]interface{}{{int64(3)}}, gdsStatementRows(t, exec, as("public"), project), "the hidden node is not in the graph")
	require.Equal(t, [][]interface{}{{int64(4)}}, gdsStatementRows(t, exec, as("all"), project), "the other login's name is free")
	require.Equal(t, [][]interface{}{{int64(2)}}, gdsStatementRows(t, exec, as("public"), "CALL gds.nodeSimilarity.stream('mine') YIELD node1 RETURN count(*)"))
	require.Equal(t, [][]interface{}{{int64(6)}}, gdsStatementRows(t, exec, as("all"), "CALL gds.nodeSimilarity.stream('mine') YIELD node1 RETURN count(*)"))
	require.Equal(t, [][]interface{}{{0.0}}, gdsStatementRows(t, exec, as("public"), "MATCH (n:Doc {name: 'b'}) RETURN gds.util.nodeProperty('mine', n, 'secret')"), "a property that the login can't read is null in its rows")

	const rows = "MATCH (s)-[:H]->(t) WITH collect({source: s, thing: t}) AS rows MATCH (d:Doc {name: 'a'}) CALL gds.nodeSimilarity.rows.stream(rows, {sourceNode: d}) YIELD node2 RETURN count(*)"
	require.Equal(t, [][]interface{}{{int64(1)}}, gdsStatementRows(t, exec, as("public"), rows))
	require.Equal(t, [][]interface{}{{int64(2)}}, gdsStatementRows(t, exec, as("all"), rows))

	hidden := gdsStatementRows(t, exec, t.Context(), "MATCH (h:Hidden) RETURN id(h)")[0][0].(string)
	filter := "CALL gds.nodeSimilarity.filtered.stream('mine', {sourceNodeFilter: '" + hidden + "'}) YIELD node1 RETURN count(*)"
	_, err := exec.Execute(as("public"), filter, nil)
	require.ErrorContains(t, err, "The label `"+hidden+"` does not exist in the graph", "the filter doesn't tell that the node exists")
	require.Equal(t, [][]interface{}{{int64(2)}}, gdsStatementRows(t, exec, as("all"), filter))

	// The function needs the right to execute the procedure of its name.
	// A stream needs the right for its own name, quoted or not.
	for _, query := range []string{"CALL gds.graph.project('streams', '*', '*')", "RETURN gds.graph.project('streams', 1, 2)",
		"CALL gds.nodeSimilarity.rows.stream([], {sourceNode: 'a'})", "CALL `gds`.nodeSimilarity.`rows`.stream([], {sourceNode: 'a'})", "CALL gds.nodeSimilarity.filtered.stream('mine')"} {
		_, err = exec.Execute(as("streams"), query, nil)
		require.ErrorIs(t, err, auth.ErrFineGrainedForbidden, query)
	}
	require.Empty(t, gdsStatementRows(t, exec, as("streams"), "CALL gds.graph.list() YIELD graphName RETURN graphName"))

	// Dropping one login's graph leaves the other's.
	gdsStatementRows(t, exec, as("public"), "CALL gds.graph.drop('mine')")
	for _, stream := range []string{"gds.louvain.stream", "gds.nodeSimilarity.stream"} {
		_, err = exec.Execute(as("public"), "CALL "+stream+"('mine')", nil)
		require.ErrorContains(t, err, "Graph with name `mine` does not exist")
		require.NotEmpty(t, gdsStatementRows(t, exec, as("all"), "CALL "+stream+"('mine')"))
	}

	// Nor does another database see it.
	other := newGDSStatementExecutor(t, "agglogin2")
	_, err = other.Execute(as("all"), "CALL gds.louvain.stream('mine')", nil)
	require.ErrorContains(t, err, "Graph with name `mine` does not exist")
}

// Nodes of two databases of a composite one that have the same id stay two
// nodes in the rows of gds.nodeSimilarity.rows.stream.
func TestGDSStreamsOverConstituents(t *testing.T) {
	exec, _ := newCompositeIdentityExecutor(t, false)
	const both = "USE comp CALL { USE comp.one MATCH (n:P)-[:R]->(z:Q) RETURN n, z } CALL { USE comp.two MATCH (m:P)-[:R]->(y:Q) RETURN m, y } "
	result, err := exec.Execute(t.Context(), both+"WITH n, m, z, [{source: n, thing: z}, {source: m, thing: z}, {source: m, thing: y}] AS rows CALL gds.nodeSimilarity.rows.stream(rows, {sourceNode: n}) YIELD node1, node2, similarity RETURN node1, node2, similarity", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	require.Equal(t, 0.5, result.Rows[0][2])
	require.NotEqual(t, result.Rows[0][0], result.Rows[0][1])
	for _, id := range result.Rows[0][:2] {
		require.True(t, strings.HasSuffix(id.(string), "same"), "%v", id)
	}
}

// What a stream holds counts against the statement's limit.
func TestGDSStreamsMemoryIsCounted(t *testing.T) {
	t.Cleanup(func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{}) })
	exec := newGDSStatementExecutor(t, "streammemory")
	gdsStatementRows(t, exec, t.Context(), "UNWIND range(1, 20000) AS i RETURN gds.graph.project('g', i, i % 5000)")
	for _, stream := range []string{"gds.fastRP.stream('g', {embeddingDimension: 8}) YIELD nodeId", "gds.louvain.stream('g') YIELD nodeId", "gds.nodeSimilarity.stream('g') YIELD node1"} {
		ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 20})
		_, err := exec.Execute(t.Context(), "CALL "+stream+" RETURN count(*)", nil)
		require.ErrorContains(t, err, "db.memory.transaction.max", stream)
		ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 30})
		gdsStatementRows(t, exec, t.Context(), "CALL "+stream+" RETURN count(*)")
	}
}

// Each algorithm's own share is counted, beside the graph that it selects: the
// limit lies above what the steps before it hold.
func TestGDSAlgorithmsCountWhatTheyHold(t *testing.T) {
	t.Cleanup(func() { ConfigureTransactionMemory(0, TransactionMemoryLimits{}) })
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 1 << 40})
	counted := func(run func(ctx context.Context) error) int64 {
		t.Helper()
		tracker := &transactionMemoryTracker{database: transactionMemory.database("held"), limit: 1 << 40}
		defer tracker.end()
		require.NoError(t, run(context.WithValue(t.Context(), memoryScopeKey{}, &memoryScope{tracker: tracker})))
		return tracker.used.Load()
	}
	const nodes, things = 2000, 20
	projection := newGraphProjection("held", "gds")
	rows := make([]interface{}, 0, nodes*things)
	for i := 0; i < nodes; i++ {
		projection.NodeIDs = append(projection.NodeIDs, strconv.Itoa(i))
		for thing := 0; thing < things; thing++ {
			target := strconv.Itoa(thing)
			projection.Relationships = append(projection.Relationships, ProjectedRelationship{Source: strconv.Itoa(i), Target: target, Type: "R"})
			rows = append(rows, map[string]interface{}{"source": strconv.Itoa(i), "thing": target})
		}
	}
	projection.nodeIndex, projection.Types, projection.relationshipTypeOrder = gdsPositions(projection.NodeIDs), []string{"R"}, []string{"R"}
	graph, err := selectGDSSubgraph(t.Context(), projection, gdsSelection{})
	require.NoError(t, err)
	const relationships = nodes * things
	require.Greater(t, counted(func(ctx context.Context) error {
		_, err := selectGDSSubgraph(ctx, projection, gdsSelection{})
		return err
	}), int64(relationships*gdsEdgeBytes))
	require.Greater(t, counted(func(ctx context.Context) error {
		_, err := nodeSimilarityNeighbors(ctx, graph)
		return err
	}), int64(relationships*gdsEdgeBytes))
	require.Greater(t, counted(func(ctx context.Context) error {
		_, err := nodeSimilarityComponents(ctx, projection, graph, nodeSimilarityConfig{connectedOnly: true})
		return err
	}), int64(nodes*8))
	config := FastRPConfig{EmbeddingDimension: 64, IterationWeights: []float64{1, 1}}
	require.Greater(t, counted(func(ctx context.Context) error {
		_, err := generateFastRPEmbeddings(ctx, projection, config)
		return err
	}), int64(4*nodes*64*8))
	// The result rows, and every candidate before the cut to topK.
	ask := func(topK int64) int64 {
		return counted(func(ctx context.Context) error {
			_, err := callGdsNodeSimilarityRowsStream(ctx, "gds", []interface{}{rows, map[string]interface{}{"sourceNode": "0", "topK": topK}})
			return err
		})
	}
	one, all := ask(1), ask(nodes)
	require.Greater(t, one, int64(relationships*similarityIncidenceBytes+nodes*similarityScoreBytes))
	require.Greater(t, all, one+nodes*things*mapEntryBytes, "the shared column of each row")
}

// A stop is seen inside one node's relationships, however many it has.
func TestGDSAlgorithmsStopInsideOneNode(t *testing.T) {
	const relationships = 60000
	projection := newGraphProjection("hub", "gds")
	rows := make([]interface{}, 0, 2*relationships)
	for i := 0; i < relationships; i++ {
		projection.NodeIDs = append(projection.NodeIDs, strconv.Itoa(i))
	}
	for _, source := range []string{"0", "1"} {
		for i := relationships - 1; i >= 0; i-- { // against the order of the targets, so that sorting has work
			projection.Relationships = append(projection.Relationships, ProjectedRelationship{Source: source, Target: strconv.Itoa(i), Type: "R"})
			rows = append(rows, map[string]interface{}{"source": source, "thing": strconv.Itoa(i)})
		}
	}
	projection.nodeIndex, projection.Types, projection.relationshipTypeOrder = gdsPositions(projection.NodeIDs), []string{"R"}, []string{"R"}
	graph, err := selectGDSSubgraph(t.Context(), projection, gdsSelection{})
	require.NoError(t, err)
	similar, err := nodeSimilarityNeighbors(t.Context(), graph)
	require.NoError(t, err)
	incidence, err := readSimilarityIncidence(t.Context(), "gds", rows)
	require.NoError(t, err)
	on := func(ctx context.Context) *similarityGraph {
		return &similarityGraph{neighbors: similar.neighbors, incoming: similar.incoming, seen: make([]int, len(similar.seen)), work: algorithmWorkFor(ctx)}
	}
	for name, pass := range map[string]func(ctx context.Context) error{
		"sorting by type": func(ctx context.Context) error {
			_, err := selectGDSSubgraph(ctx, projection, gdsSelection{typeOrder: true})
			return err
		},
		"neighbours": func(ctx context.Context) error {
			_, err := nodeSimilarityNeighbors(ctx, graph)
			return err
		},
		"components": func(ctx context.Context) error {
			_, err := nodeSimilarityComponents(ctx, projection, graph, nodeSimilarityConfig{connectedOnly: true})
			return err
		},
		"FastRP": func(ctx context.Context) error {
			_, err := generateFastRPEmbeddings(ctx, projection, FastRPConfig{EmbeddingDimension: 2, IterationWeights: []float64{1}})
			return err
		},
		"shared column": func(ctx context.Context) error {
			g := on(ctx)
			_, err := g.explain(g.neighbors[0], 1, "JACCARD", cmp.Compare[int], func(node int) interface{} { return node })
			return err
		},
		"several sources as one": func(ctx context.Context) error {
			_, err := on(ctx).union([]int{0, 1})
			return err
		},
		"graph of the rows": func(ctx context.Context) error {
			_, _, err := incidence.graph(ctx, similarityRowsConfig{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			whole, cancel := newCancelAtErrContext(-1)
			defer cancel()
			require.NoError(t, pass(whole))
			observations := int(whole.seen.Load())
			require.GreaterOrEqual(t, observations, relationships/pipelineMaterializedCancelCheck, "one look for each stride of one node's relationships")
			// The order of a Go map moves the number of comparisons a little,
			// so the last stop is not the very last look.
			for _, at := range []int{1, observations / 2, observations * 9 / 10} {
				ctx, cancel := newCancelAtErrContext(at)
				require.ErrorIs(t, pass(ctx), context.Canceled)
				require.Equal(t, at, int(ctx.seen.Load()), "work went on after the cancellation")
				cancel()
			}
		})
	}
	// With topN every pair of a large topK is offered to one queue.
	cancelled, stop := newCancelAtErrContext(3)
	defer stop()
	work, memory := algorithmWorkFor(cancelled), memoryAccount{}
	queue := boundedQueue[similarityScore]{limit: 100000, order: func(a, b similarityScore) int { return cmp.Compare(b.similarity, a.similarity) }}
	offered := 0
	for err = nil; err == nil; offered++ {
		err = queue.offer(&work, &memory, similarityScore{target: offered, similarity: float64(offered%1000) / 1000})
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 3*pipelineMaterializedCancelCheck, offered)
	// One comparison of two such nodes is a step that is counted before it.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = on(ctx).compare(similar.neighbors[0], similar.neighbors[1], "JACCARD")
	require.ErrorIs(t, err, context.Canceled)
}

// The algorithms stop on the statement's cancellation instead of finishing
// their work.
func TestGDSStreamsStopOnCancellation(t *testing.T) {
	exec := newGDSStatementExecutor(t, "streamcancel")
	gdsStatementRows(t, exec, t.Context(), "UNWIND range(0, 5999) AS i UNWIND range(1, 5) AS step RETURN gds.graph.project('g', i, (i * step + 7) % 6000, {}, {undirectedRelationshipTypes: ['*']})")
	rows := make([]interface{}, 30000)
	for i := range rows {
		rows[i] = map[string]interface{}{"source": int64(i % 6000), "thing": int64(i % 97)}
	}
	for name, run := range map[string]func(ctx context.Context) error{
		"gds.fastRP.stream": func(ctx context.Context) error {
			_, err := exec.callGdsFastRPStream(ctx, []interface{}{"g", map[string]interface{}{"embeddingDimension": int64(4)}})
			return err
		},
		"gds.louvain.stream": func(ctx context.Context) error {
			_, err := exec.callGdsLouvainStream(ctx, []interface{}{"g", map[string]interface{}{"relationshipTypes": "*"}})
			return err
		},
		"gds.nodeSimilarity.stream": func(ctx context.Context) error {
			_, err := exec.callGdsNodeSimilarityStream(ctx, []interface{}{"g", map[string]interface{}{"useComponents": true}}, false)
			return err
		},
		"gds.nodeSimilarity.rows.stream": func(ctx context.Context) error {
			_, err := callGdsNodeSimilarityRowsStream(ctx, "streamcancel", []interface{}{rows, map[string]interface{}{"sourceNode": int64(1)}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			// Each observation of the context is a place to stop: count them on
			// a run that isn't cancelled, then stop at the first, one in the
			// middle and one near the end: the order of a Go map moves the
			// number of comparisons a little, so the last one is not certain.
			whole, cancel := newCancelAtErrContext(-1)
			defer cancel()
			require.NoError(t, run(whole))
			observations := int(whole.seen.Load())
			require.Greater(t, observations, 10)
			for _, at := range []int{1, observations / 2, observations * 9 / 10} {
				ctx, cancel := newCancelAtErrContext(at)
				require.ErrorIs(t, run(ctx), context.Canceled, "observation %d of %d", at, observations)
				require.LessOrEqual(t, int(ctx.seen.Load()), at+2, "work went on after the cancellation")
				cancel()
			}
		})
	}
}

// A stream reads the graph that has the name now: neither a replaced graph nor
// changed rows are answered from the result cache, and a projecting statement
// projects each time it runs.
func TestGDSStreamsAreNotCached(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "streamcache"), QueryCachePolicy{MaxEntries: 50})
	defer gdsOwnProjections(t, exec, "g")
	const project = "MATCH (s:C)-[:R]->(t) RETURN gds.graph.project('g', s, t).nodeCount"
	streams := map[string]string{
		"louvain": "CALL gds.louvain.stream('g') YIELD nodeId RETURN count(*)",
		"rows":    "MATCH (s:C)-[:R]->(t) WITH collect({source: s, thing: t}) AS rows CALL gds.nodeSimilarity.rows.stream(rows, {sourceNode: 'nobody'}) YIELD node2 RETURN size(rows), count(*)",
	}
	gdsStatementRows(t, exec, t.Context(), "CREATE (:C)-[:R]->(:T)")
	for round := int64(1); round <= 3; round++ {
		require.Equal(t, [][]interface{}{{2 * round}}, gdsStatementRows(t, exec, t.Context(), project))
		for i := 0; i < 2; i++ {
			require.Equal(t, [][]interface{}{{2 * round}}, gdsStatementRows(t, exec, t.Context(), streams["louvain"]))
			gdsStatementRows(t, exec, t.Context(), streams["rows"])
		}
		gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.drop('g')")
		_, err := exec.Execute(t.Context(), streams["louvain"], nil)
		require.ErrorContains(t, err, "does not exist")
		gdsStatementRows(t, exec, t.Context(), "CREATE (:C)-[:R]->(:T)")
	}
}

// PROFILE counts a stream's catalog lookup, with nothing unobserved.
func TestProfileGDSStreams(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, _ := newProfileRuntimeTestExecutor(t, "CREATE (a:P {id:1}), (b:P {id:2}), (a)-[:K]->(b)")
		gdsOwnProjections(t, exec, "profile-streams")
		gdsStatementRows(t, exec, t.Context(), "CALL gds.graph.project('profile-streams', 'P', 'K')")
		for _, stream := range []string{"gds.louvain.stream('profile-streams') YIELD nodeId", "gds.nodeSimilarity.stream('profile-streams') YIELD node1"} {
			requireGDSCatalogLookup(t, exec, "CALL "+stream+" RETURN count(*) AS n", 1)
		}
	})
}
