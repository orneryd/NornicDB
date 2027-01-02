package cypher

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// demandReadSpy records how the search reads its hits' nodes.
type demandReadSpy struct {
	*storage.NamespacedEngine
	reads []string
	// asked is how many nodes these named, and points how many were read alone.
	asked, points int
	// onRead is called at the first read of hits' nodes, before it answers.
	onRead func()
}

// GetInnerEngine shows the database under the spy, where BEGIN looks for its name.
func (s *demandReadSpy) GetInnerEngine() storage.Engine { return s.NamespacedEngine }

func (s *demandReadSpy) read() {
	if s.onRead != nil {
		s.onRead()
	}
}

func (s *demandReadSpy) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	snapshot, err := s.NamespacedEngine.OpenReadSnapshot(ctx)
	s.read()
	return snapshot, err
}

func (s *demandReadSpy) GetNodeProjected(ctx context.Context, id storage.NodeID, properties []string) (*storage.Node, error) {
	s.points++
	s.read()
	return s.NamespacedEngine.GetNodeProjected(ctx, id, properties)
}

func (s *demandReadSpy) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	s.points++
	s.read()
	return s.NamespacedEngine.GetQueryNode(ctx, id)
}

func (s *demandReadSpy) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	s.reads, s.asked = append(s.reads, "whole"), s.asked+len(ids)
	s.read()
	return s.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

func (s *demandReadSpy) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	read := "presence"
	if !selection.Presence {
		read = "properties " + strings.Join(selection.Properties, ",")
	}
	s.reads, s.asked = append(s.reads, read), s.asked+len(selection.IDs)
	return s.NamespacedEngine.ReadNodeSelection(ctx, selection, func(position int, node *storage.Node) error {
		s.read()
		return visit(position, node)
	})
}

// wholeNodeEngine cannot read a node in part, so a search over it reads every
// hit whole, as every search did.
type wholeNodeEngine struct{ *storage.NamespacedEngine }

func (e wholeNodeEngine) GetNodeProjected(ctx context.Context, id storage.NodeID, _ []string) (*storage.Node, error) {
	return e.NamespacedEngine.GetQueryNode(ctx, id)
}

func (wholeNodeEngine) ReadNodeSelection(context.Context, storage.NodeSelection, func(int, *storage.Node) error) error {
	return storage.ErrNotImplemented
}

func (e wholeNodeEngine) OpenReadSnapshot(ctx context.Context) (storage.ReadSnapshotView, error) {
	snapshot, err := e.NamespacedEngine.OpenReadSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	return wholeNodeSnapshot{snapshot.(storage.PublishedEntitySnapshot)}, nil
}

// wholeNodeSnapshot is a snapshot that cannot either.
type wholeNodeSnapshot struct {
	storage.PublishedEntitySnapshot
}

type demandFixture struct {
	badger    *storage.MemoryEngine
	store     *demandReadSpy
	exec      *StorageExecutor
	reference *StorageExecutor
}

func newDemandFixture(t *testing.T) *demandFixture {
	t.Helper()
	return newDemandFixtureOf(t, 24)
}

// newDemandFixtureOf has count nodes, an Article and a Note in turns, each the NEXT of the
// one before it.
func newDemandFixtureOf(t *testing.T, count int) *demandFixture {
	t.Helper()
	badger := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	fixture := &demandFixture{badger: badger, store: &demandReadSpy{NamespacedEngine: storage.NewNamespacedEngine(badger.BadgerEngine, "test")}}
	for index := range count {
		label, text := "Article", "common"
		if index%2 != 0 {
			label = "Note"
		}
		if index%5 == 0 {
			text = "common common other"
		}
		properties := map[string]any{"id": fmt.Sprintf("id%02d", index), "text": text, "title": fmt.Sprintf("title %02d", index), "group": fmt.Sprint(index % 4), "embedding": []float32{1, float32(index)}}
		if index%3 == 0 {
			properties["part"] = int64(1)
		}
		_, err := fixture.store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", index)), Labels: []string{label}, Properties: properties})
		require.NoError(t, err)
	}
	for index := 1; index < count; index++ {
		require.NoError(t, fixture.store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("e%02d", index)), Type: "NEXT", StartNode: storage.NodeID(fmt.Sprintf("n%02d", index-1)), EndNode: storage.NodeID(fmt.Sprintf("n%02d", index)),
			Properties: map[string]any{"id": fmt.Sprintf("e%02d", index), "title": fmt.Sprintf("edge %02d", index), "group": fmt.Sprint(index % 3)}}))
	}
	fixture.exec, fixture.reference = fixture.executorOver(t, fixture.store), fixture.executorOver(t, wholeNodeEngine{fixture.store.NamespacedEngine})
	for _, statement := range []string{
		"CREATE FULLTEXT INDEX words FOR (n:Article|Note) ON EACH [n.text]",
		"CREATE VECTOR INDEX vectors FOR (n:Article) ON (n.embedding) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	fixture.store.reads = nil
	return fixture
}

func (*demandFixture) executorOver(t *testing.T, engine storage.Engine) *StorageExecutor {
	t.Helper()
	service := search.NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetFulltextProperties([]string{"text"})
	require.NoError(t, service.BuildIndexes(t.Context()))
	exec := NewStorageExecutor(engine)
	exec.SetSearchService(service)
	return exec
}

const (
	demandCall     = "CALL db.retrieve({query: 'common', limit: 1000, minRRFScore: 0, matches: false}) "
	demandArticles = "CALL db.retrieve({query: 'common', types: ['Article'], limit: 1000, minRRFScore: 0, matches: false}) "
)

// A search reads of its hits what the statement uses of the yielded node, and
// the statement returns what it returns over whole nodes.
func TestSearchProcedureReadsWhatTheStatementUses(t *testing.T) {
	const presence, whole = "presence", "whole"
	for _, tc := range []struct{ name, statement, read string }{
		{"count of the node", demandArticles + "YIELD node RETURN count(node)", presence},
		{"count of the rows", demandArticles + "YIELD node RETURN count(*)", presence},
		{"best score", "CALL db.retrieve({query: 'common', types: ['Article'], limit: 1, minRRFScore: 0, matches: false}) YIELD score RETURN score", presence},
		{"score without RETURN", demandCall + "YIELD score", presence},
		{"matches nobody yields", "CALL db.retrieve({query: 'common', limit: 1000}) YIELD node RETURN count(node)", presence},
		{"identity", demandCall + "YIELD node, score RETURN id(node) AS id, elementId(node) AS element, score", presence},
		{"distinct nodes", demandCall + "YIELD node RETURN count(DISTINCT node)", presence},
		{"distinct nodes before the count", demandCall + "YIELD node WITH DISTINCT node RETURN count(node)", presence},
		{"grouped by the node", demandCall + "YIELD node WITH node, count(*) AS places RETURN count(node), sum(places)", presence},
		{"counted twice", demandCall + "YIELD node RETURN count(node), count(DISTINCT node), count(DISTINCT id(node))", presence},
		{"which nodes", demandCall + "YIELD node RETURN collect(id(node)) AS ids, collect(DISTINCT elementId(node)) AS elements", presence},
		{"existence", demandCall + "YIELD node WHERE node IS NOT NULL RETURN count(*)", presence},
		{"renamed", demandCall + "YIELD node AS hit WITH count(hit) AS hits RETURN hits + 1 AS more", presence},
		{"inside a subquery", "CALL { " + demandCall + "YIELD node RETURN count(node) AS hits } RETURN hits", presence},
		{"after another clause", "UNWIND ['common', 'other'] AS word CALL db.retrieve({query: word, limit: 100, minRRFScore: 0}) YIELD node RETURN word, count(node) AS hits", presence + "|" + presence},
		{"rretrieve", "CALL db.rretrieve({query: 'common', limit: 1000, minRRFScore: 0}) YIELD node RETURN count(node)", presence},

		{"four values of every hit", demandArticles + "YIELD node, score RETURN coalesce(node.point, node.id) AS node, node.title AS item, node.part IS NULL AS moment, score", "properties id,part,point,title"},
		{"filter and order of the YIELD", demandCall + "YIELD node, score WHERE node.group = '1' RETURN node.title AS title ORDER BY node.id DESC", "properties group,id,title"},
		{"page of the YIELD", demandCall + "YIELD node, score ORDER BY node.title DESC LIMIT 3 RETURN node.id AS id", "properties id,title"},
		{"carried on by WITH", demandCall + "YIELD node WITH node AS n, 1 AS one RETURN n.title AS title, one ORDER BY title", "properties title"},
		{"its name given to a value", demandArticles + "YIELD node, score WITH node.id AS node, node.title AS title, score ORDER BY score DESC, node WITH title, max(score) AS best, collect(node)[..3] AS nodes RETURN title, nodes ORDER BY best DESC, title", "properties id,title"},
		{"its name given to a value in RETURN", demandCall + "YIELD node, score RETURN node.id AS node, score ORDER BY node LIMIT 5", "properties id"},
		{"its name given to a value and tested", demandCall + "YIELD node WITH node.group AS node WHERE node <> '1' RETURN node, count(*) AS hits ORDER BY node", "properties group"},
		{"its name in a list", demandCall + "YIELD node RETURN node.id AS id, [node IN [1, 2] | node] AS list ORDER BY id", whole},
		{"another name, and the node sorted", demandCall + "YIELD node RETURN node.id AS id ORDER BY node", whole},
		{"labels", demandCall + "YIELD node RETURN labels(node) AS labels, count(*) AS hits ORDER BY labels", "properties "},
		{"by name", demandCall + "YIELD node RETURN node['title'] AS title", "properties title"},
		{"value for a later pattern", demandCall + "YIELD node MATCH (same:Note {id: node.id}) RETURN count(same)", "properties id"},
		{"aggregated value", demandCall + "YIELD node RETURN node.group AS group, collect(node.title) AS titles ORDER BY group", "properties group,title"},

		{"returned", demandCall + "YIELD node RETURN node", whole},
		{"yielded without RETURN", demandCall + "YIELD node", whole},
		{"returned under another name", demandCall + "YIELD node WITH node AS n RETURN n, n.title", whole},
		{"everything", demandCall + "YIELD node, score RETURN *", whole},
		{"twice", demandCall + "YIELD node AS a, node AS b RETURN count(a), b.title AS title", whole},
		{"map projection", demandCall + "YIELD node RETURN node {.title} AS part", whole},
		{"all properties", demandCall + "YIELD node RETURN properties(node) AS all", whole},
		{"property names", demandCall + "YIELD node RETURN keys(node) AS names", whole},
		{"collected", demandCall + "YIELD node RETURN size(collect(node)) AS hits, collect(node)[0].title AS title", whole},
		{"pattern from the node", demandCall + "YIELD node MATCH (node)-[:NEXT]->(next) RETURN next.id AS id", whole},
		{"pattern predicate", demandCall + "YIELD node RETURN count(CASE WHEN EXISTS { (node)-[:NEXT]->() } THEN 1 END) AS linked", whole},
		{"given to a subquery", demandCall + "YIELD node CALL { WITH node RETURN node.title AS inner } RETURN inner", whole},
		{"one branch of a UNION", demandCall + "YIELD node RETURN node.title AS title UNION MATCH (n:Article) RETURN n.id AS title", "properties title"},
		{"written", demandCall + "YIELD node SET node.seen = true RETURN node.seen AS seen, node.title AS title", whole},
		{"compared identity", demandCall + "YIELD node WHERE id(node) <> 'n03' RETURN count(node), count(CASE WHEN elementId(node) ENDS WITH '4' THEN 1 END) AS some", presence},
		{"ordered by identity", demandCall + "YIELD node ORDER BY id(node) DESC LIMIT 5 RETURN count(node)", presence},
		{"label test", demandCall + "YIELD node, score WHERE node:Article RETURN elementId(node) AS id, score", "properties "},
		{"label test beside a value", demandCall + "YIELD node WHERE NOT node:Article AND node.group = '1' RETURN node.id AS id ORDER BY id", "properties group,id"},
		{"label in the list", demandCall + "YIELD node WHERE 'Article' IN labels(node) RETURN count(node)", "properties "},
		{"returned label test", demandCall + "YIELD node RETURN node:Article AS article, count(*) AS hits ORDER BY article", "properties "},
		{"label test in a subquery", demandCall + "YIELD node RETURN id(node) AS id, EXISTS { MATCH (m:Note) WHERE node:Article } AS article ORDER BY id", whole},
		{"label test in a counting subquery", demandCall + "YIELD node RETURN id(node) AS id, COUNT { MATCH (m:Note) WHERE node:Article } AS notes ORDER BY id", whole},
		{"matches", "CALL db.retrieve({query: 'common', limit: 1000}) YIELD node, matches RETURN node.id AS id, size(matches) AS places", whole},
		{"chained calls", demandCall + "YIELD node AS first WITH count(first) AS hits " + demandArticles + "YIELD node RETURN hits, node", whole + "|" + whole},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			want, err := newDemandFixture(t).reference.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.NotEmpty(t, want.Rows)
			got, err := fixture.exec.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.Equal(t, tc.read, strings.Join(fixture.store.reads, "|"))
			require.Equal(t, want.Columns, got.Columns)
			require.Equal(t, demandRows(want), demandRows(got))
		})
	}
}

// demandRows renders rows for a comparison between two stores with the same
// content: a node is its identity, labels and properties.
func demandRows(result *ExecuteResult) []string {
	rows := make([]string, len(result.Rows))
	for index, row := range result.Rows {
		rows[index] = exactValue([]any(row))
	}
	return rows
}

// exactValue writes a value so that two that differ in anything are written differently:
// texts are quoted, floats by their bits, and entities with all that a statement can see.
func exactValue(value any) string {
	list := func(length int, at func(index int) string) string {
		parts := make([]string, length)
		for index := range parts {
			parts[index] = at(index)
		}
		return "[" + strings.Join(parts, ", ") + "]"
	}
	switch value := value.(type) {
	case nil:
		return "null"
	case string:
		return strconv.Quote(value)
	case float64:
		return fmt.Sprintf("float64 %x", math.Float64bits(value))
	case *storage.Node:
		if value == nil {
			return "null"
		}
		return fmt.Sprintf("node %q %q %s", value.ID, value.Labels, exactValue(value.Properties))
	case *storage.Edge:
		if value == nil {
			return "null"
		}
		return fmt.Sprintf("relationship %q %q from %q to %q %s", value.ID, value.Type, value.StartNode, value.EndNode, exactValue(value.Properties))
	case time.Time:
		return "time " + value.Format(time.RFC3339Nano) + strconv.Quote(value.Location().String())
	}
	of := reflect.ValueOf(value)
	switch of.Kind() {
	case reflect.Slice, reflect.Array:
		return of.Type().String() + list(of.Len(), func(index int) string { return exactValue(of.Index(index).Interface()) })
	case reflect.Map:
		entries := make([]string, 0, of.Len())
		for _, key := range of.MapKeys() {
			entries = append(entries, exactValue(key.Interface())+": "+exactValue(of.MapIndex(key).Interface()))
		}
		sort.Strings(entries)
		return "{" + strings.Join(entries, ", ") + "}"
	case reflect.Pointer:
		if of.IsNil() {
			return "null"
		}
		return "*" + exactValue(of.Elem().Interface())
	case reflect.Struct:
		fields := make([]string, 0, of.NumField())
		for index := range of.NumField() {
			if of.Type().Field(index).IsExported() {
				fields = append(fields, of.Type().Field(index).Name+": "+exactValue(of.Field(index).Interface()))
			}
		}
		if len(fields) == 0 {
			break // all it has is its text
		}
		return of.Type().String() + "{" + strings.Join(fields, ", ") + "}"
	}
	return fmt.Sprintf("%T %q", value, fmt.Sprint(value))
}

// The other procedures that yield an indexed node read it by the same demand.
func TestIndexProceduresReturnTheSameOverPartsOfNodes(t *testing.T) {
	fixture := newDemandFixture(t)
	plain := NewStorageExecutor(fixture.store.NamespacedEngine)
	service := search.NewService(fixture.store.NamespacedEngine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(t.Context()))
	plain.SetSearchService(service)
	for _, procedure := range []string{"db.index.fulltext.queryNodes('words', 'common')", "db.index.vector.queryNodes('vectors', 5, [1.0, 3.0])"} {
		t.Run(procedure, func(t *testing.T) {
			rows := func(tail string) [][]any {
				result, err := plain.Execute(t.Context(), "CALL "+procedure+" YIELD node, score "+tail, nil)
				require.NoError(t, err, tail)
				return result.Rows
			}
			check := func(step string) {
				t.Helper()
				nodes := rows("RETURN node, score")
				require.NotEmpty(t, nodes)
				require.Equal(t, [][]any{{int64(len(nodes))}}, rows("RETURN count(node)"), step)
				titles, identities := rows("RETURN node.title, node.part IS NULL, score"), rows("RETURN id(node), score")
				for index, row := range nodes {
					node := row[0].(*storage.Node)
					require.Equal(t, []any{node.Properties["title"], node.Properties["part"] == nil, row[1]}, titles[index], step)
					require.Equal(t, []any{string(node.ID), row[1]}, identities[index], step)
				}
			}
			check("first")
			check("again, from the retained documents")
			node, err := fixture.store.GetNode(t.Context(), "n02")
			require.NoError(t, err)
			node.Properties["title"] = "changed"
			require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			require.NoError(t, service.RefreshNode(t.Context(), "n02"))
			check("after a write")
		})
	}
}

// Storage decides about hits the index has not caught up with, whatever the
// statement reads: a deleted or hidden node is no hit. The index decides the
// types filter, as it did when the node was read whole.
func TestSearchProcedureHitsAheadOfTheIndex(t *testing.T) {
	statements := map[string]string{
		"presence":   demandArticles + "YIELD node RETURN count(node)",
		"properties": demandArticles + "YIELD node RETURN count(node.title)",
		"whole":      demandArticles + "YIELD node RETURN size(collect(node))",
	}
	for name, change := range map[string]func(t *testing.T, fixture *demandFixture) int64{
		"deleted": func(t *testing.T, fixture *demandFixture) int64 {
			require.NoError(t, fixture.store.DeleteNode(t.Context(), "n04"))
			return 11
		},
		"suppressed": func(t *testing.T, fixture *demandFixture) int64 {
			require.NoError(t, fixture.badger.SetManualSuppression(t.Context(), storage.StoredEntityNodeKind, "test:n04", true))
			return 11
		},
		"relabelled": func(t *testing.T, fixture *demandFixture) int64 {
			node, err := fixture.store.GetNode(t.Context(), "n04")
			require.NoError(t, err)
			node.Labels = []string{"Note"}
			require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
			return 12
		},
	} {
		for read, statement := range statements {
			t.Run(name+" "+read, func(t *testing.T) {
				fixture := newDemandFixture(t)
				want := change(t, fixture)
				result, err := fixture.exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{want}}, result.Rows)
			})
		}
	}
}

// A hit the principal may not see is not counted, and a property it may not
// read is null, whatever the statement reads of the node.
func TestSearchProcedureCountsOnlyVisibleHits(t *testing.T) {
	fixture := newDemandFixture(t)
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: "test-id"}},
			{ID: "procedures", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "articles", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Article"}}},
			{ID: "text", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"text", "title"}}},
		},
		Assignments: map[string][]string{"reader": {"access", "procedures", "articles", "text"}},
	})
	require.NoError(t, err)
	limited := auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{
		Access:     policy.ForRoles([]string{"reader"}),
		DatabaseID: func(string) string { return "test-id" },
	})
	for statement, want := range map[string][][]any{
		"YIELD node RETURN count(node)": {{int64(12)}},
		"YIELD node RETURN count(*)":    {{int64(12)}},
		"YIELD node RETURN count(node.title) AS titles, count(node.group) AS groups": {{int64(12), int64(0)}},
		"YIELD node RETURN labels(node) AS labels, count(*) AS hits":                 {{[]any{"Article"}, int64(12)}},
		"YIELD node RETURN size(collect(node)) AS hits":                              {{int64(12)}},
	} {
		result, err := fixture.exec.Execute(limited, demandCall+statement, nil)
		require.NoError(t, err, statement)
		require.Equal(t, want, result.Rows, statement)
	}
}

// A statement cancelled while its hits are read is an error, not a smaller
// count or fewer rows, whether the hits were seen before or not.
func TestCanceledSearchStatementIsNoAnswer(t *testing.T) {
	for _, call := range []string{demandCall, demandArticles, "CALL db.index.vector.queryNodes('vectors', 5, [1.0, 3.0]) "} {
		for _, tail := range []string{"YIELD node RETURN count(node)", "YIELD node, score RETURN node.title AS title, score", "YIELD node RETURN node"} {
			t.Run(call+tail, func(t *testing.T) {
				fixture := newDemandFixture(t)
				statement := func(ctx context.Context) (*ExecuteResult, error) { return fixture.exec.Execute(ctx, call+tail, nil) }
				var want *ExecuteResult
				for _, seen := range []string{"not seen before", "seen before"} {
					ctx, cancel := context.WithCancel(t.Context())
					fixture.store.onRead = cancel
					_, err := statement(ctx)
					fixture.store.onRead = nil
					require.ErrorIs(t, err, context.Canceled, seen)
					complete, err := statement(t.Context())
					require.NoError(t, err)
					require.NotEmpty(t, complete.Rows)
					if want != nil {
						require.Equal(t, demandRows(want), demandRows(complete), seen)
					}
					want = complete
					node, err := fixture.store.GetNode(t.Context(), "n23")
					require.NoError(t, err)
					// A write empties the result caches; the other hits stay seen.
					require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
					require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), "n23"))
				}
			})
		}
	}
}

// checkedContext is cancelled when it is asked for the nth time whether it is.
type checkedContext struct {
	context.Context
	cancel context.CancelFunc
	left   atomic.Int64
}

func (c *checkedContext) Err() error {
	if c.left.Add(-1) == 0 {
		c.cancel()
	}
	return c.Context.Err()
}

// Wherever a search statement notices that it is cancelled, it returns either the
// cancellation or every row, never some of them. The vector procedure has other
// words for it when that happens while its arguments are evaluated.
func TestSearchStatementCanceledAtAnyCheck(t *testing.T) {
	const vector = "CALL db.index.vector.queryNodes('vectors', 5, [1.0, 3.0]) "
	for _, call := range []string{demandCall, demandArticles, "CALL db.index.fulltext.queryNodes('words', 'common') ", vector} {
		for _, tail := range []string{"YIELD node RETURN count(node)", "YIELD node, score RETURN node.title AS title, score", "YIELD node RETURN node"} {
			t.Run(call+tail, func(t *testing.T) {
				fixture := newDemandFixture(t)
				want, err := fixture.exec.Execute(t.Context(), call+tail, nil)
				require.NoError(t, err)
				require.NotEmpty(t, want.Rows)
				stopped, reached := 0, true
				for check := int64(1); reached; check++ {
					// A write empties the result caches; the other hits stay seen.
					node, err := fixture.store.GetNode(t.Context(), "n23")
					require.NoError(t, err)
					require.NoError(t, fixture.store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
					require.NoError(t, fixture.exec.search().RefreshNode(t.Context(), "n23"))

					inner, cancel := context.WithCancel(t.Context())
					ctx := &checkedContext{Context: inner, cancel: cancel}
					ctx.left.Store(check)
					result, err := fixture.exec.Execute(ctx, call+tail, nil)
					cancel()
					reached = ctx.left.Load() <= 0
					if err != nil {
						if call != vector {
							require.ErrorIs(t, err, context.Canceled, "check %d", check)
						}
						require.True(t, reached, "check %d: %v", check, err)
						stopped++
					} else {
						require.Equal(t, demandRows(want), demandRows(result), "check %d", check)
					}
				}
				require.Greater(t, stopped, 1)
			})
		}
	}
}

// The demand of a call reaches its own handler only.
func TestProcedureNodeDemandStaysWithItsCall(t *testing.T) {
	fixture := newDemandFixture(t)
	tail, split := splitPipelineClausesAllowingProcedureCalls(t.Context(), "RETURN count(node)")
	require.True(t, split)
	ctx := fixture.exec.withProcedureDemand(t.Context(), demandCall+"YIELD node", tail, true)
	inner, demand := takeProcedureNodeDemand(ctx)
	require.Equal(t, search.HitNodeIdentity, demand.read)
	require.True(t, demand.anonymous)
	require.False(t, demand.yields("matches"))
	_, left := takeProcedureNodeDemand(inner)
	require.Equal(t, procedureNodeDemand{}, left, "a statement the handler runs has no demand of this call")
	_, other := takeProcedureNodeDemand(fixture.exec.withProcedureDemand(ctx, "CALL db.labels() YIELD label", tail, true))
	require.Equal(t, procedureNodeDemand{}, other)

	// The where predicate runs a statement of its own that needs whole nodes.
	statement := "CALL db.retrieve({query: 'common', limit: 1000, minRRFScore: 0, where: \"node.group = '1' AND EXISTS { MATCH (node)-[:NEXT]->(n) WHERE n.group = '2' }\"}) YIELD node RETURN count(node)"
	result, err := fixture.exec.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(6)}}, result.Rows)
}
