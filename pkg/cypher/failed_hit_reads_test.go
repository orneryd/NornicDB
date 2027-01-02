package cypher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var errTestHitRead = errors.New("the store cannot be read")

// failingHitReads lists the reads of nodes and relationships a statement makes,
// and lets one of them fail, or finds one entity gone.
type failingHitReads struct {
	*storage.NamespacedEngine
	armed bool
	seen  []string
	fail  int // the read that fails, from 1
	gone  string
}

func (e *failingHitReads) GetInnerEngine() storage.Engine { return e.NamespacedEngine }
func (*failingHitReads) PreservesEventView()              {}

func (e *failingHitReads) read(kind string) error {
	if !e.armed {
		return nil
	}
	e.seen = append(e.seen, kind)
	if len(e.seen) == e.fail {
		return errTestHitRead
	}
	return nil
}

func readHitOnce[ID ~string, T any](e *failingHitReads, kind string, id ID, read func() (*T, error)) (*T, error) {
	if err := e.read(kind); err != nil {
		return nil, err
	}
	if e.armed && e.gone == string(id) {
		return nil, storage.ErrNotFound
	}
	return read()
}

func (e *failingHitReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readHitOnce(e, "node", id, func() (*storage.Node, error) { return e.NamespacedEngine.GetNode(ctx, id) })
}

func (e *failingHitReads) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readHitOnce(e, "node", id, func() (*storage.Node, error) { return e.NamespacedEngine.GetQueryNode(ctx, id) })
}

func (e *failingHitReads) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	return readHitOnce(e, "properties", id, func() (*storage.Node, error) { return e.NamespacedEngine.GetNodeProjected(ctx, id, properties) })
}

func (e *failingHitReads) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	return readHitOnce(e, "relationship", id, func() (*storage.Edge, error) { return e.NamespacedEngine.GetEdge(ctx, id) })
}

func (e *failingHitReads) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	return e.batch(ctx, ids, e.NamespacedEngine.BatchGetNodes)
}

func (e *failingHitReads) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	return e.batch(ctx, ids, e.NamespacedEngine.BatchGetNodesWithoutEmbeddings)
}

func (e *failingHitReads) batch(ctx context.Context, ids []storage.NodeID, read func(context.Context, []storage.NodeID) (map[storage.NodeID]*storage.Node, error)) (map[storage.NodeID]*storage.Node, error) {
	if err := e.read("nodes"); err != nil {
		return nil, err
	}
	nodes, err := read(ctx, ids)
	if e.armed {
		delete(nodes, storage.NodeID(e.gone))
	}
	return nodes, err
}

func (e *failingHitReads) selection(selection storage.NodeSelection, visit func(int, *storage.Node) error, read func(func(int, *storage.Node) error) error) error {
	if err := e.read("selection"); err != nil {
		return err
	}
	return read(func(position int, node *storage.Node) error {
		if e.armed && e.gone == string(selection.IDs[position]) {
			return nil
		}
		return visit(position, node)
	})
}

func (e *failingHitReads) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	return e.selection(selection, visit, func(visit func(int, *storage.Node) error) error {
		return e.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
	})
}

func (e *failingHitReads) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	snapshot, err := e.NamespacedEngine.OpenReadSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return &failingHitSnapshot{PublishedEntitySnapshot: snapshot.(storage.PublishedEntitySnapshot), engine: e}, nil
}

// failingHitSnapshot is the snapshot the fulltext procedures read their rows from.
type failingHitSnapshot struct {
	storage.PublishedEntitySnapshot
	engine *failingHitReads
}

func (s *failingHitSnapshot) ReadNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readHitOnce(s.engine, "node", id, func() (*storage.Node, error) { return s.PublishedEntitySnapshot.ReadNode(ctx, id) })
}

func (s *failingHitSnapshot) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readHitOnce(s.engine, "node", id, func() (*storage.Node, error) {
		return s.PublishedEntitySnapshot.GetQueryNode(ctx, id)
	})
}

func (s *failingHitSnapshot) ReadEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	return readHitOnce(s.engine, "relationship", id, func() (*storage.Edge, error) { return s.PublishedEntitySnapshot.ReadEdge(ctx, id) })
}

func (s *failingHitSnapshot) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	return s.engine.selection(selection, visit, func(visit func(int, *storage.Node) error) error {
		return s.PublishedEntitySnapshot.(storage.NodeSelectionReader).ReadNodeSelection(ctx, selection, visit)
	})
}

// A statement that cannot read a node or relationship its search found fails with
// the cause, whichever read it is. It never returns the other hits only, no scan
// answers instead, nothing of it is cached, and the same statement returns every
// row afterwards. A node or relationship that is gone is no failure.
func TestFailedHitReadFailsTheStatement(t *testing.T) {
	const stored = 4 // n0 to n3, and one relationship fewer, r0 to r2
	fixture := func(t *testing.T) (*failingHitReads, *StorageExecutor) {
		store := &failingHitReads{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")}
		for index := range stored {
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", index)), Labels: []string{"Article"},
				Properties: map[string]any{"text": "common", "title": fmt.Sprintf("title %d", index), "embedding": []float32{1, float32(index)}}})
			require.NoError(t, err)
		}
		for index := range stored - 1 {
			require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("r%d", index)), Type: "CITES",
				StartNode: storage.NodeID(fmt.Sprintf("n%d", index)), EndNode: storage.NodeID(fmt.Sprintf("n%d", index+1)),
				Properties: map[string]any{"reason": "common", "position": []float32{1, float32(index)}}}))
		}
		service := search.NewService(store, 2, nil)
		t.Cleanup(func() { require.NoError(t, service.Close()) })
		service.SetFulltextProperties([]string{"text"})
		service.SetRelationshipFulltextProperties([]string{"reason"})
		require.NoError(t, service.BuildIndexes(t.Context()))
		service.EnableRelationshipSearch(nil)
		service.StartRelationshipIndex()
		_, err := service.SearchRelationships(t.Context(), "common", nil, nil) // it waits until that index is loaded
		require.NoError(t, err)
		exec := NewStorageExecutor(store)
		exec.SetSearchService(service)
		for _, statement := range []string{
			"CREATE FULLTEXT INDEX words FOR (n:Article) ON EACH [n.text]",
			"CREATE FULLTEXT INDEX reasons FOR ()-[r:CITES]-() ON EACH [r.reason]",
			"CREATE VECTOR INDEX vectors FOR (n:Article) ON (n.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
			"CREATE VECTOR INDEX positions FOR ()-[r:CITES]-() ON (r.position) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		} {
			_, err := exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
		}
		return store, exec
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "procedures", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "relationships", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}},
			{ID: "text", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"text", "title", "embedding"}}},
			{ID: "reason", Action: "graph.relationship.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{"reason"}}},
		},
		Assignments: map[string][]string{"reader": {"access", "procedures", "nodes", "relationships", "text", "reason"}},
	})
	require.NoError(t, err)

	const (
		words   = "CALL db.index.fulltext.queryNodes('words', 'common') "
		reasons = "CALL db.index.fulltext.queryRelationships('reasons', 'common') "
		vectors = "CALL db.index.vector.queryNodes('vectors', 10, [1.0, 3.0]) "
		count   = "YIELD node RETURN count(node)"
		rows    = "YIELD node RETURN count(*)"
		score   = "YIELD score RETURN score"
		title   = "YIELD node, score RETURN node.title AS title, score"
		whole   = "YIELD node RETURN node"
		between = "YIELD relationship, start, end RETURN relationship, start, end"
	)
	type row struct {
		reads string // what the statement reads of its hits
		gone  string // n0 if empty
		left  int    // the rows without the entity that is gone
	}
	one := func(reads string, left int) row { return row{reads: reads, left: left} }
	for statement, want := range map[string]row{
		demandCall + count: one("selection 1", 1), demandCall + rows: one("selection 1", 1), demandCall + score: one("selection 1", 3), demandCall + title: one("selection 1", 3), demandCall + whole: one("nodes 1", 3),
		demandArticles + count: one("selection 1", 1), demandArticles + rows: one("selection 1", 1), demandArticles + score: one("selection 1", 3), demandArticles + title: one("selection 1", 3), demandArticles + whole: one("nodes 1", 3),
		vectors + count: one("selection 1", 1), vectors + rows: one("selection 1", 1), vectors + score: one("selection 1", 3), vectors + title: one("selection 1", 3), vectors + whole: one("node 4", 3),
		// The fulltext procedures count and score their documents without the nodes.
		// A row that is gone lets the documents be acquired anew.
		words + count: one("", 1), words + rows: one("", 1), words + score: one("", 4), words + title: one("selection 1", 4), words + whole: one("selection 1", 4),
		"reader: " + words + title: one("selection 1", 4), "reader: " + words + whole: one("selection 1", 4),
		// The rights to the nodes' vectors are decided first, on the nodes read together.
		"reader: " + vectors + score: one("nodes 1, selection 1", 3), "reader: " + vectors + title: one("nodes 1, selection 1", 3), "reader: " + vectors + whole: one("nodes 2", 3),
		reasons + "YIELD relationship RETURN relationship":              {reads: "relationship 3", gone: "r0", left: 3},
		"reader: " + reasons + "YIELD relationship RETURN relationship": {reads: "node 6, relationship 3", gone: "r0", left: 3},

		"CALL db.index.vector.queryRelationships('positions', 10, [1.0, 1.0]) YIELD relationship, score RETURN relationship, score": {reads: "relationship 3", gone: "r0", left: 2},

		"MATCH (n:Article) RETURN n.title AS title, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS score ORDER BY score DESC LIMIT 10":                        one("selection 1", 3),
		"MATCH (n:Article) RETURN n AS node, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS score ORDER BY score DESC LIMIT 10":                               one("nodes 1", 3),
		"MATCH (n:Article) WITH n, vector.similarity.cosine(n.embedding, [1.0, 3.0]) AS score RETURN n.title AS title, score ORDER BY score DESC LIMIT 10":          one("selection 1", 3),
		"MATCH (a)-[r:CITES]->(b) RETURN b.title AS title, vector.similarity.cosine(r.position, [1.0, 1.0]) AS score ORDER BY score DESC LIMIT 10":                  {reads: "node 6, relationship 3", gone: "r0", left: 2},
		"MATCH (a)-[r:CITES]->(b) WITH r, b, vector.similarity.cosine(r.position, [1.0, 1.0]) AS score RETURN b.title AS title, score ORDER BY score DESC LIMIT 10": {reads: "node 6, relationship 3", gone: "r0", left: 2},

		"CALL db.retrieveRelationships({query: 'common', limit: 10}) " + between:                                                                                     one("node 6, relationship 3", 3),
		"CALL db.retrieveGraph({query: 'common', limit: 10, minRRFScore: 0}) YIELD kind, node, relationship, start, end RETURN kind, node, relationship, start, end": one("node 6, nodes 1, relationship 3", 6),
		"CALL db.retrieveGraph({query: 'common', limit: 10, minRRFScore: 0, n: 10})":                                                                                 one("node 6, nodes 3, relationship 9", 1),
	} {
		t.Run(statement, func(t *testing.T) {
			if want.gone == "" {
				want.gone = "n0"
			}
			text, reader := strings.CutPrefix(statement, "reader: ")
			// ask executes the statement in a new store, so no earlier read is remembered.
			ask := func(t *testing.T, change func(*failingHitReads)) (*ExecuteResult, error, func() []string, *failingHitReads) {
				store, exec := fixture(t)
				ctx := t.Context()
				if reader {
					ctx = auth.WithFineGrainedRequest(ctx, &auth.FineGrainedRequest{Access: policy.ForRoles([]string{"reader"}), DatabaseID: func(string) string { return "test-id" }, Fingerprint: "reader"})
				}
				execute := func(change func(*failingHitReads)) (*ExecuteResult, error) {
					// Bring the documents up to date, so that the call reads nothing but its rows.
					for call, prepare := range map[string]string{words: "YIELD node, score RETURN count(node), max(score)", reasons: "YIELD relationship RETURN count(relationship)"} {
						if strings.HasPrefix(text, call) {
							_, err := exec.Execute(ctx, call+prepare, nil)
							require.NoError(t, err)
						}
					}
					store.armed, store.seen, store.fail, store.gone = true, nil, 0, ""
					defer func() { store.armed = false }()
					if change != nil {
						change(store)
					}
					return exec.Execute(ctx, text, nil)
				}
				result, err := execute(change)
				return result, err, func() []string {
					result, err := execute(nil)
					require.NoError(t, err)
					return hitRows(result)
				}, store
			}
			complete, err, _, store := ask(t, nil)
			require.NoError(t, err)
			reads := store.seen
			number := map[string]int{}
			for _, kind := range reads {
				number[kind]++
			}
			var kinds []string
			for kind, times := range number {
				kinds = append(kinds, fmt.Sprintf("%s %d", kind, times))
			}
			slices.Sort(kinds)
			require.Equal(t, want.reads, strings.Join(kinds, ", "))

			for nth := 1; nth <= len(reads); nth++ {
				result, err, again, _ := ask(t, func(store *failingHitReads) { store.fail = nth })
				require.ErrorIs(t, err, errTestHitRead, "read %d of %v", nth, reads)
				require.Nil(t, result)
				require.Equal(t, hitRows(complete), again(), "the same statement afterwards")
			}

			result, err, _, _ := ask(t, func(store *failingHitReads) { store.gone = want.gone })
			require.NoError(t, err)
			require.Len(t, result.Rows, want.left)
		})
	}
}

// hitRows is the rows of result as texts, nodes and relationships by their ID and
// without what differs between two stores.
func hitRows(result *ExecuteResult) []string {
	var text func(value any) string
	text = func(value any) string {
		switch value := value.(type) {
		case *storage.Node:
			if value == nil {
				return "null"
			}
			return string(value.ID)
		case *storage.Edge:
			if value == nil {
				return "null"
			}
			return string(value.ID)
		case map[string]any:
			if results, ok := value["results"]; ok {
				return text(results)
			}
			return fmt.Sprint(text(value["node"]), text(value["relationship"]), text(value["start"]), text(value["end"]))
		case []any:
			var texts []string
			for _, element := range value {
				texts = append(texts, text(element))
			}
			return strings.Join(texts, ";")
		}
		return fmt.Sprint(value)
	}
	var rows []string
	for _, row := range result.Rows {
		rows = append(rows, text([]any(row)))
	}
	return rows
}
