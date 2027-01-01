package cypher

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const vectorDemandCall = "CALL db.index.vector.queryNodes('vectors', 12, [1.0, 5.0]) "

// A vector search reads what the statement uses of its hits together, and answers as it
// does over whole nodes.
func TestVectorProcedureReadsWhatTheStatementUses(t *testing.T) {
	const presence, whole = "presence", "" // whole nodes are read one by one
	fixture := newDemandFixture(t)
	for _, tc := range []struct {
		name, statement, read string
		asked                 int
	}{
		{"score", vectorDemandCall + "YIELD score RETURN score", presence, 12},
		{"count", vectorDemandCall + "YIELD node RETURN count(node)", presence, 12},
		{"identity", vectorDemandCall + "YIELD node, score RETURN elementId(node) AS id, score", presence, 12},
		{"label test", vectorDemandCall + "YIELD node, score WHERE node:Article RETURN elementId(node) AS id, score", "properties ", 12},
		{"label in the list", vectorDemandCall + "YIELD node, score WHERE 'Article' IN labels(node) RETURN id(node) AS id, score", "properties ", 12},
		{"returned label test", vectorDemandCall + "YIELD node, score RETURN node:Note AS note, score", "properties ", 12},
		{"one property", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score", "properties title", 12},
		{"property and label", vectorDemandCall + "YIELD node, score WHERE node:Article AND node.group = '2' RETURN node.title AS title, score", "properties group,title", 12},
		{"node", vectorDemandCall + "YIELD node, score RETURN node, score", whole, 12},
		{"later pattern", vectorDemandCall + "YIELD node MATCH (node)-[:NEXT]->(next) RETURN next.id AS id ORDER BY id", whole, 12},
		{"page", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score LIMIT 3", "properties title", 12},
		{"later page by score", vectorDemandCall + "YIELD node, score RETURN node, score ORDER BY score DESC SKIP 2 LIMIT 3", whole, 12},
		{"page by a property", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score ORDER BY title LIMIT 3", "properties title", 12},
		{"page of a filter", vectorDemandCall + "YIELD node, score WHERE node.group = '2' RETURN node.title AS title LIMIT 2", "properties group,title", 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := fixture.reference.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.NotEmpty(t, want.Rows)
			fixture.store.reads, fixture.store.asked, fixture.store.points = nil, 0, 0
			got, err := fixture.exec.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.Equal(t, tc.read, strings.Join(fixture.store.reads, "|"))
			together, alone := tc.asked, 0
			if tc.read == whole {
				together, alone = 0, tc.asked
			}
			require.Equal(t, together, fixture.store.asked)
			if tc.name != "later pattern" { // which reads the neighbours
				require.Equal(t, alone, fixture.store.points, "hits read alone")
			}
			require.Equal(t, want.Columns, got.Columns)
			require.Equal(t, demandRows(want), demandRows(got))
		})
	}
}

// A LIMIT behind the call counts the hits that are there: one that is gone by the time it is
// read makes room for the next, and a later search no longer finds it.
func TestVectorProcedurePageSkipsAGoneHit(t *testing.T) {
	fixture := newDemandFixture(t)
	statement := vectorDemandCall + "YIELD node, score RETURN elementId(node) AS id, score LIMIT 3"
	all, err := fixture.exec.Execute(t.Context(), vectorDemandCall+"YIELD node, score RETURN elementId(node) AS id, score", nil)
	require.NoError(t, err)
	require.Len(t, all.Rows, 12)
	_, local, _ := strings.Cut(strings.TrimPrefix(all.Rows[1][0].(string), "4:"), ":")
	fixture.store.onRead = func() {
		fixture.store.onRead = nil
		require.NoError(t, fixture.store.NamespacedEngine.DeleteNode(t.Context(), storage.NodeID(local)))
	}
	page, err := fixture.exec.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	require.Len(t, page.Rows, 3)
	fixture.store.reads = nil
	again, err := fixture.exec.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{all.Rows[0], all.Rows[2], all.Rows[3]}, again.Rows)
}

// unreadableHit is a store that cannot read one of its nodes, alone or among others.
type unreadableHit struct {
	*storage.NamespacedEngine
	id    storage.NodeID
	reads int
}

func (e *unreadableHit) read(ids ...storage.NodeID) error {
	e.reads++
	if slices.Contains(ids, e.id) {
		return errTestHitRead
	}
	return nil
}

func (e *unreadableHit) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if err := e.read(id); err != nil {
		return nil, err
	}
	return e.NamespacedEngine.GetNode(ctx, id)
}

func (e *unreadableHit) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if err := e.read(id); err != nil {
		return nil, err
	}
	return e.NamespacedEngine.GetQueryNode(ctx, id)
}

func (e *unreadableHit) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	if err := e.read(id); err != nil {
		return nil, err
	}
	return e.NamespacedEngine.GetNodeProjected(ctx, id, properties)
}

func (e *unreadableHit) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	if err := e.read(ids...); err != nil {
		return nil, err
	}
	return e.NamespacedEngine.BatchGetNodes(ctx, ids)
}

func (e *unreadableHit) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	if err := e.read(selection.IDs...); err != nil {
		return err
	}
	return e.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
}

// A search ends with the error of a hit that cannot be read, after that one read. It tells
// the index of a hit that is gone only when it has read them one by one; otherwise the next
// search does.
func TestVectorProcedureEndsWithTheFirstFailedRead(t *testing.T) {
	for _, tc := range []struct {
		value string
		plain bool // over a store that reads whole nodes only, alone or many
		reads int  // of the search that fails
		next  int  // the rows of the one after it
	}{
		{"node", false, 2, 3}, {"node", true, 1, 2},
		{"node.title", false, 1, 2}, {"node.title", true, 1, 2},
		{"score", false, 1, 2}, {"score", true, 1, 2},
	} {
		t.Run(fmt.Sprintf("%s, plain store %t", tc.value, tc.plain), func(t *testing.T) {
			fixture := newDemandFixture(t)
			store := &unreadableHit{NamespacedEngine: fixture.store.NamespacedEngine}
			var engine storage.Engine = store
			if tc.plain {
				engine = struct{ storage.Engine }{store}
			}
			exec := NewStorageExecutor(engine)
			service := fixture.exec.search()
			service.SetSearchResultCachePolicy(0, 0)
			exec.SetSearchService(service)
			search := func() (int, error) {
				exec.cache.Invalidate()
				store.reads = 0
				result, err := exec.Execute(t.Context(), "CALL db.index.vector.queryNodes('vectors', 3, [1.0, 0.0]) YIELD node, score RETURN "+tc.value, nil)
				if err != nil {
					return 0, err
				}
				return len(result.Rows), nil
			}
			rows, err := search() // n00, n02 and n04
			require.NoError(t, err)
			require.Equal(t, 3, rows)

			require.NoError(t, store.DeleteNode(t.Context(), "n00"))
			store.id = "n02"
			_, err = search()
			require.ErrorIs(t, err, errTestHitRead)
			require.Equal(t, tc.reads, store.reads)

			store.id = ""
			rows, err = search() // n02 and n04, and n06 when the index knows already that n00 is gone
			require.NoError(t, err)
			require.Equal(t, tc.next, rows)
			rows, err = search() // n02, n04 and n06
			require.NoError(t, err)
			require.Equal(t, 3, rows)
		})
	}
}

// Embedding metadata that cannot be read ends a statement that returns whole hits, as it ends
// the read of that node by itself.
func TestWholeHitsReportUnreadableEmbeddingMetadata(t *testing.T) {
	// A cache of one node, so that the damaged record is read.
	engine, err := storage.NewMemoryEngineWithOptions(storage.BadgerOptions{NodeCacheMaxEntries: 1})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	store := storage.NewNamespacedEngine(engine, "test")
	for index, id := range []storage.NodeID{"a", "b"} { // a is the nearer one, and read first
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Article"}, Properties: map[string]any{"title": "common " + string(id), "embedding": []float32{1, float32(index)}}})
		require.NoError(t, err)
	}
	require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: "r", Type: "CITES", StartNode: "a", EndNode: "b", Properties: map[string]any{"reason": "common"}}))
	service := search.NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetSearchResultCachePolicy(0, 0)
	service.SetFulltextProperties([]string{"title"})
	service.SetRelationshipFulltextProperties([]string{"reason"})
	service.EnableRelationshipSearch(nil)
	require.NoError(t, service.BuildIndexes(t.Context()))
	service.StartRelationshipIndex()
	exec := NewStorageExecutor(store)
	exec.SetSearchService(service)
	ask := func(statement string) (int, error) {
		exec.cache.Invalidate()
		result, err := exec.Execute(t.Context(), statement, nil)
		if err != nil {
			return 0, err
		}
		return len(result.Rows), nil
	}
	_, err = ask("CREATE FULLTEXT INDEX words FOR (n:Article) ON EACH [n.title]")
	require.NoError(t, err)
	_, err = ask("CREATE VECTOR INDEX vectors FOR (n:Article) ON (n.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}")
	require.NoError(t, err)

	const nearest = "CALL db.index.vector.queryNodes('vectors', 10, [1.0, 0.0]) YIELD node, score "
	statements := []struct {
		text string
		rows int
		ends bool // whether the damaged record ends it
	}{
		{nearest + "RETURN node", 2, true},
		{nearest + "RETURN node.title AS title, score", 2, false},
		{"CALL db.index.fulltext.queryNodes('words', 'common') YIELD node RETURN node", 2, true},
		{"CALL db.retrieveRelationships({query: 'common', limit: 10}) YIELD relationship, start, end RETURN start, end", 1, true},
	}
	for _, statement := range statements {
		rows, err := ask(statement.text)
		require.NoError(t, err, statement.text)
		require.Equal(t, statement.rows, rows, statement.text)
	}

	db := engine.DB()
	version := db.MaxVersion()
	txn := db.NewTransactionAt(version, true)
	require.NoError(t, txn.Set([]byte("\x08test:b\x00\x7f\xff\xff\xff"), []byte{0xc1}))
	require.NoError(t, txn.CommitAt(version+1, nil))
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "later", Labels: []string{"Other"}}) // so that reads see that commit
	require.NoError(t, err)

	for _, statement := range statements {
		rows, err := ask(statement.text)
		if statement.ends {
			require.ErrorContains(t, err, "embedding metadata for node test:b", statement.text)
			continue
		}
		require.NoError(t, err, statement.text)
		require.Equal(t, statement.rows, rows, statement.text)
	}
}
