package multidb_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/replication"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// vectorReads is the store of a server beneath its databases, the journal around Badger. It
// counts the reads that fetch whole nodes with their stored vectors.
type vectorReads struct {
	*storage.WALEngine
	nodes atomic.Int64
}

func (v *vectorReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	v.nodes.Add(1)
	return v.WALEngine.GetNode(ctx, id)
}

func (v *vectorReads) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	v.nodes.Add(int64(len(ids)))
	return v.WALEngine.BatchGetNodes(ctx, ids)
}

func (v *vectorReads) AllNodes(ctx context.Context) ([]*storage.Node, error) {
	nodes, err := v.WALEngine.AllNodes(ctx)
	v.nodes.Add(int64(len(nodes)))
	return nodes, err
}

func (v *vectorReads) StreamNodes(ctx context.Context, visit func(*storage.Node) error) error {
	return v.WALEngine.StreamNodes(ctx, func(node *storage.Node) error { v.nodes.Add(1); return visit(node) })
}

func (v *vectorReads) StreamNodesByPrefix(ctx context.Context, prefix string, visit func(*storage.Node) error) error {
	return v.WALEngine.StreamNodesByPrefix(ctx, prefix, func(node *storage.Node) error { v.nodes.Add(1); return visit(node) })
}

// serverStore puts the journal of a server around store.
func serverStore(t *testing.T, store storage.Engine) *storage.WALEngine {
	t.Helper()
	journal, err := storage.NewWAL(t.TempDir(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, journal.Close()) })
	return storage.NewWALEngine(store, journal)
}

// A search asks for its hits without their stored vectors. Through every wrapper that a
// server puts around a database the store gets this question, and the answer is the one that
// the store gives without a wrapper: node, metadata, matches and pages.
func TestSearchHitsAreReadWithoutTheirVectors(t *testing.T) {
	ctx := t.Context()
	raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	counted := &vectorReads{WALEngine: serverStore(t, raw)}
	manager, err := multidb.NewDatabaseManager(ctx, counted, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	require.NoError(t, manager.CreateDatabase(ctx, multidb.DatabaseCreateRequest{Name: "second"}))
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "work", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "docs", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "vectors", Action: "graph.node.embedding.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "properties", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
		},
		Assignments: map[string][]string{"reader": {"work", "docs", "vectors", "properties"}, "every text": {"work", "nodes", "properties"}},
	})
	require.NoError(t, err)
	limited := &auth.FineGrainedRequest{Fingerprint: "reader", Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "id" }}
	everyText := &auth.FineGrainedRequest{Fingerprint: "every text", Access: policy.ForRoles([]string{"every text"}), DatabaseID: func(string) string { return "id" }}
	const numbers = 512
	for _, database := range []string{manager.DefaultDatabaseName(), "second"} {
		served, err := manager.GetStorage(database)
		require.NoError(t, err)
		for i := range 12 {
			node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", i)), Labels: []string{"Doc"}, Properties: map[string]any{
				"content": fmt.Sprintf("tortoise number %d", i), "item": fmt.Sprintf("item%d", i/2)}}
			for piece := range 40 { // 80 KB: these vectors are stored apart from the node
				vector := make([]float32, numbers)
				vector[piece], vector[100+i] = 1, 0.5
				node.ChunkEmbeddings = append(node.ChunkEmbeddings, vector)
			}
			_, err := served.CreateNode(ctx, node)
			require.NoError(t, err)
		}
		question := make([]float32, numbers)
		question[3], question[104] = 1, 0.5
		statements := map[string]string{
			"node":             "CALL db.retrieve({query:'tortoise', limit:12, matches:false}) YIELD node, score RETURN node, score, node.has_embedding AS h, properties(node) AS p ORDER BY node.content",
			"node and matches": "CALL db.retrieve({query:'tortoise', limit:12}) YIELD node, matches RETURN node, matches, node.has_embedding AS h ORDER BY node.content",
			"by meaning":       "CALL db.retrieve({query:'tortoise', embedding:$v, limit:12}) YIELD node, matches RETURN node.content AS c, matches, node.has_embedding AS h ORDER BY c",
			"rretrieve":        "CALL db.rretrieve({query:'tortoise', limit:12}) YIELD node, matches RETURN node, matches ORDER BY node.content",
			"ranked page":      "CALL db.retrieve({query:'tortoise', limit:12, n:5, mode:'ranked', matches:false}) YIELD page RETURN [r IN page.results | [r.node.content, r.node.has_embedding, r.score]] AS r",
			"grouped page":     "CALL db.retrieve({query:'tortoise', limit:12, n:3, mode:'ranked_then_id', group_by:'item', ranked_limit:12, matches:false}) YIELD page RETURN [r IN page.results | [r.node.content, r.group_key, size(r.passages)]] AS r, page.total AS t",
			"page by ID":       "CALL db.retrieve({query:'tortoise', n:5, mode:'id'}) YIELD page RETURN [r IN page.results | r.node.content] AS r, page.total AS t",
		}
		for name, statement := range statements { // a question of its own: none is answered by another's kept result
			statements[name] = strings.Replace(statement, "'tortoise'", "'tortoise "+strings.ReplaceAll(name, " ", "")+"'", 1)
		}
		answers := map[string][][]any{}
		plain := storage.NewNamespacedEngine(raw, database)
		for _, view := range []struct {
			name   string
			ctx    context.Context
			engine storage.Engine
		}{
			{"no wrapper", ctx, plain},
			{"server", ctx, served},
			{"replication", ctx, storage.NewNamespacedEngine(replication.NewReplicatedEngine(counted, nil, time.Second), database)},
			{"limited rights", auth.WithFineGrainedRequest(ctx, limited), served},
		} {
			service := search.NewService(view.engine, numbers, nil)
			require.NoError(t, service.BuildIndexes(ctx))
			executor := cypher.NewStorageExecutor(view.engine, cypher.QueryCachePolicy{})
			executor.SetSearchService(service)
			for name, statement := range statements {
				if view.name == "limited rights" && name != "node" {
					continue // through Cypher the statement needs the engine of the request
				}
				t.Run(database+"/"+view.name+"/"+name, func(t *testing.T) {
					if view.name == "limited rights" {
						for _, embedding := range [][]float32{nil, question} {
							options := search.DefaultSearchOptions()
							options.Limit = 12
							counted.nodes.Store(0)
							response, err := service.Search(view.ctx, "tortoise", embedding, options)
							require.NoError(t, err)
							require.Len(t, response.Results, 12)
							for _, hit := range response.Results {
								require.NotEmpty(t, hit.Matches)
								require.NotEmpty(t, hit.Properties["content"])
							}
							require.Zero(t, counted.nodes.Load(), "nodes read with their vectors")
						}
						// Who may read every text, but no vectors, is checked hit by hit.
						options := search.DefaultSearchOptions()
						options.Limit = 12
						counted.nodes.Store(0)
						response, err := service.Search(auth.WithFineGrainedRequest(ctx, everyText), "tortoise", nil, options)
						require.NoError(t, err)
						require.Len(t, response.Results, 12)
						require.Zero(t, counted.nodes.Load(), "nodes read with their vectors for the check of a text hit")
						spec := search.VectorQuerySpec{Label: "Doc", Limit: 12}
						want, err := service.VectorQueryNodes(ctx, question, spec)
						require.NoError(t, err)
						require.Len(t, want, 12)
						counted.nodes.Store(0)
						got, err := service.VectorQueryNodes(view.ctx, question, spec)
						require.NoError(t, err)
						require.Equal(t, want, got, "the reader may see all of them")
						require.Zero(t, counted.nodes.Load(), "nodes read with their vectors for a vector query")
						for _, mode := range []search.SearchContinuationMode{search.SearchContinuationRanked, search.SearchContinuationRankedThenID, search.SearchContinuationID} {
							options := search.DefaultSearchOptions()
							options.Limit = 12
							counted.nodes.Store(0)
							page, err := service.SearchTextContinuation(view.ctx, "tortoise "+string(mode), options, search.SearchContinuationRequest{Owner: "reader", N: 5, Mode: mode}, nil, nil, nil, search.ChunkedSearchErrorPolicy{})
							require.NoError(t, err)
							require.Len(t, page.Results, 5)
							require.Zero(t, counted.nodes.Load(), "nodes read with their vectors for a page by %s", mode)
						}
						return
					}
					counted.nodes.Store(0)
					result, err := executor.Execute(view.ctx, statement, map[string]any{"v": question})
					require.NoError(t, err)
					require.NotEmpty(t, result.Rows)
					if view.name == "no wrapper" {
						answers[name] = result.Rows
						return
					}
					require.Equal(t, answers[name], result.Rows)
					require.Zero(t, counted.nodes.Load(), "nodes read with their vectors")
				})
			}
			require.NoError(t, service.Close())
		}
	}
}
