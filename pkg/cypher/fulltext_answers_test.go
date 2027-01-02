package cypher

import (
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand/v2"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const fulltextStagedText = " harbor harbor ledger ledger"

const fulltextAnswersIndex = "CREATE FULLTEXT INDEX doc_text FOR (n:Doc) ON EACH [n.text, n.title]"

// fulltextWritten is what a test has written: the nodes by ID, which are never changed.
type fulltextWritten map[string]*storage.Node

// visibleTo is what a principal sees of it: all, no hidden node and no title, or no title.
func (w fulltextWritten) visibleTo(principal string) []*storage.Node {
	var nodes []*storage.Node
	for _, id := range slices.Sorted(maps.Keys(w)) {
		node := w[id]
		if principal == "reader" && slices.Contains(node.Labels, "Hidden") {
			continue
		}
		if principal != "admin" {
			node = &storage.Node{ID: node.ID, Labels: node.Labels, Properties: map[string]any{"text": node.Properties["text"]}}
		}
		nodes = append(nodes, node)
	}
	return nodes
}

// fulltextReference answers from a store that holds nothing but what the principal sees, in
// a transaction, where no copy is ever kept.
func fulltextReference(t *testing.T, nodes []*storage.Node, query string) string {
	t.Helper()
	store := fulltextFGACStore(t)
	require.NoError(t, store.BulkCreateNodes(t.Context(), nodes))
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	for _, statement := range []string{fulltextAnswersIndex, "BEGIN"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	return fulltextAnswer(t, exec, t.Context(), query)
}

// fulltextAnswer is the rows of a question in the order they came, which has to be that of
// the scores and then of the IDs.
func fulltextAnswer(t *testing.T, exec *StorageExecutor, ctx context.Context, query string) string {
	result, err := exec.Execute(ctx, "CALL db.index.fulltext.queryNodes('doc_text', $query) YIELD node, score RETURN node.text, node.title, score", map[string]any{"query": query})
	if err != nil {
		t.Errorf("%s: %v", query, err)
		return ""
	}
	for i := 1; i < len(result.Rows); i++ {
		before, row := result.Rows[i-1], result.Rows[i]
		if b, s := before[2].(float64), row[2].(float64); b < s || b == s && before[0].(string)[:5] >= row[0].(string)[:5] {
			t.Errorf("%s: row %d is out of order: %v, %v", query, i, before, row)
		}
	}
	return fmt.Sprint(result.Rows)
}

// Ranked questions of principals with different rights, and of one in an open transaction,
// are asked beside a writer, with memory that runs short and comes back, before and after a
// restart. Each answer, with its scores and its order, is that of a store that never keeps
// a copy and holds only what the principal sees, at a moment while the question was asked.
func TestFulltextAnswersAreThoseOfAReference(t *testing.T) {
	prior := debug.SetMemoryLimit(math.MaxInt64)
	t.Cleanup(func() { debug.SetMemoryLimit(prior) })
	for _, behind := range []bool{false, true} {
		t.Run(fmt.Sprintf("behind=%t", behind), func(t *testing.T) {
			directory := t.TempDir()
			versions := []fulltextWritten{{}}
			for life := range 2 {
				versions = versions[len(versions)-1:]
				fulltextAnswersBesideAWriter(t, directory, behind, life, &versions)
			}
		})
	}
}

func fulltextAnswersBesideAWriter(t *testing.T, directory string, behind bool, life int, versions *[]fulltextWritten) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: directory, WriteBehind: behind, WriteBehindInterval: time.Hour, NodeCacheMaxEntries: []int{0, 4}[life]}))
	require.NoError(t, err)
	store := &fulltextCountingStore{NamespacedEngine: storage.NewNamespacedEngine(base, fulltextFGACDatabase)}
	var used atomic.Int64
	used.Store(1)
	meter := memory.NewPolicy(100<<20, 1<<20, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: used.Load()}, nil }, time.Now)
	require.NoError(t, meter.Refresh())
	options := search.DefaultServiceOptions("")
	options.MemoryPolicy = meter
	service := search.NewService(store, search.DefaultVectorDimensions, &options)
	defer func() {
		require.NoError(t, service.Close())
		require.NoError(t, base.Close())
	}()
	executor := func() *StorageExecutor {
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
		exec.SetSearchService(service)
		return exec
	}
	if life == 0 {
		_, err := executor().Execute(t.Context(), fulltextAnswersIndex, nil)
		require.NoError(t, err)
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database-access", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "procedures", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "properties", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "text", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"text"}}},
			{ID: "no-hidden", Action: "graph.node.traverse", Deny: true, Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Hidden"}}},
		},
		Assignments: map[string][]string{
			"admin":   {"database-access", "procedures", "nodes", "properties"},
			"auditor": {"database-access", "procedures", "nodes", "text"},
			"reader":  {"database-access", "procedures", "nodes", "text", "no-hidden"},
		},
	})
	require.NoError(t, err)
	as := func(principal string, number int) context.Context {
		return auth.WithFineGrainedRequest(t.Context(), &auth.FineGrainedRequest{Access: policy.ForRoles([]string{principal}), Fingerprint: fmt.Sprint(principal, number),
			DatabaseID: func(string) string { return fulltextFGACDatabaseID }})
	}

	// begun is the newest version whose commit may be visible, done the newest that is.
	var mu sync.Mutex
	var begun, done int
	random := rand.New(rand.NewPCG(1470, uint64(life)))
	write := func(ctx context.Context) {
		mu.Lock()
		next := maps.Clone((*versions)[len(*versions)-1])
		id := fmt.Sprintf("doc%02d", random.IntN(30))
		labels := []string{"Doc"}
		if random.IntN(3) == 0 {
			labels = append(labels, "Hidden")
		}
		node := &storage.Node{ID: storage.NodeID(id), Labels: labels, Properties: map[string]any{
			"text":  id + strings.Repeat(" harbor", random.IntN(3)) + strings.Repeat(" ledger", random.IntN(3)),
			"title": strings.TrimSpace("note" + strings.Repeat(" harbor", random.IntN(3)))}}
		_, exists := next[id]
		remove := exists && random.IntN(4) == 0
		if remove {
			delete(next, id)
		} else {
			next[id] = node
		}
		*versions = append(*versions, next)
		begun = len(*versions) - 1
		mu.Unlock()
		var err error
		switch {
		case remove:
			err = store.DeleteNode(ctx, node.ID)
		case exists:
			err = store.UpdateNode(ctx, storage.NodeUpdateRequest{After: node})
		default:
			_, err = store.CreateNode(ctx, node)
		}
		if err != nil {
			t.Errorf("write: %v", err)
		}
		mu.Lock()
		done = begun
		mu.Unlock()
	}
	mu.Lock()
	begun = len(*versions) - 1
	done = begun
	mu.Unlock()
	for range 20 {
		write(t.Context())
	}

	type answer struct {
		principal, query, rows string
		from, to               int
		staged                 bool
	}
	var answers []answer
	queries := []string{"harbor", "ledger AND harbor", "harbor OR note"}
	for round := range 6 {
		used.Store([]int64{1, 100 << 20}[round%2])
		require.NoError(t, meter.Refresh())
		stop := make(chan struct{})
		var writing, asking sync.WaitGroup
		writing.Go(func() {
			for range 6 {
				select {
				case <-stop:
					return
				case <-time.After(time.Millisecond):
					write(t.Context())
				}
			}
		})
		ask := func(exec *StorageExecutor, ctx context.Context, principal, query string, staged bool) {
			mu.Lock()
			from := done
			mu.Unlock()
			rows := fulltextAnswer(t, exec, ctx, query)
			mu.Lock()
			answers = append(answers, answer{principal: principal, query: query, rows: rows, from: from, to: begun, staged: staged})
			mu.Unlock()
		}
		for number, principal := range []string{"admin", "auditor", "reader", "reader", "auditor", "reader"} {
			asking.Go(func() {
				for _, query := range queries {
					ask(executor(), as(principal, number), principal, query, false)
				}
			})
		}
		asking.Wait()
		close(stop)
		writing.Wait()
		// In an open transaction that has changed a text.
		changed := slices.Min(slices.Collect(maps.Keys((*versions)[done])))
		session := executor()
		for _, statement := range []string{"BEGIN", fmt.Sprintf("MATCH (n:Doc) WHERE n.text STARTS WITH '%s' SET n.text = '%s%s'", changed, changed, fulltextStagedText)} {
			_, err := session.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
		}
		ask(session, t.Context(), "admin", "harbor", true)
		_, err := session.Execute(t.Context(), "ROLLBACK", nil)
		require.NoError(t, err)
	}

	references := map[string]string{}
	for _, got := range answers {
		found := false
		for version := got.from; version <= got.to && !found; version++ {
			key := fmt.Sprint(got.principal, got.query, got.staged, version)
			if _, exists := references[key]; !exists {
				nodes := (*versions)[version].visibleTo(got.principal)
				if got.staged {
					first := *nodes[0]
					first.Properties = maps.Clone(first.Properties)
					first.Properties["text"] = string(first.ID) + fulltextStagedText
					nodes = append([]*storage.Node{&first}, nodes[1:]...)
				}
				references[key] = fulltextReference(t, nodes, got.query)
			}
			found = references[key] == got.rows
		}
		require.True(t, found, "life %d: %s asks %q (own writes: %t) between versions %d and %d, and gets %s\nthe reference has %s",
			life, got.principal, got.query, got.staged, got.from, got.to, got.rows, references[fmt.Sprint(got.principal, got.query, got.staged, got.to)])
	}
	require.NotEmpty(t, answers)
}

// An index goes at the moment when room is made for its copy. A question never answers from
// the old definition: it fails if the index is gone, and answers from the new one if it was
// declared anew. If that happens each time, it has its answer after a few times all the same.
func TestFulltextAnIndexThatGoesWhileItIsAsked(t *testing.T) {
	defer debug.SetMemoryLimit(debug.SetMemoryLimit(math.MaxInt64))
	for _, behind := range []bool{false, true} {
		for name, test := range map[string]struct {
			anew  bool
			looks int // how often the index goes at most
			want  string
		}{
			"dropped": {looks: 1}, "declared anew": {anew: true, looks: 1, want: "[[other]]"}, "again and again": {anew: true, looks: math.MaxInt, want: "[[other]]"},
		} {
			t.Run(fmt.Sprintf("%s, behind=%t", name, behind), func(t *testing.T) {
				base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: behind, WriteBehindInterval: time.Hour}))
				require.NoError(t, err)
				defer func() { require.NoError(t, base.Close()) }()
				store := storage.NewNamespacedEngine(base, "main")
				for id, properties := range map[string]map[string]any{"a": {"text": "harbor", "name": "text"}, "b": {"title": "harbor", "name": "other"}} {
					_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: properties})
					require.NoError(t, err)
				}
				meter := memory.NewPolicy(100<<20, 1<<20, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: 100 << 20}, nil }, time.Now)
				require.NoError(t, meter.Refresh())
				options := search.DefaultServiceOptions("")
				options.MemoryPolicy = meter
				service := search.NewService(store, search.DefaultVectorDimensions, &options)
				defer func() { require.NoError(t, service.Close()) }()
				executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
				executor.SetSearchService(service)
				_, err = executor.Execute(t.Context(), "CREATE FULLTEXT INDEX doc_text FOR (n:Doc) ON EACH [n.text]", nil)
				require.NoError(t, err)
				went := 0
				defer memory.RegisterRetainedCache(meter, func(_ memory.Budget, wanted bool) (int64, int64) {
					if !wanted || went >= test.looks {
						return 0, 0
					}
					went++
					if err := store.GetSchema().DropIndex("doc_text"); err != nil {
						t.Error(err)
					}
					if test.anew {
						if err := store.GetSchema().AddFulltextIndex("doc_text", []string{"Doc"}, []string{"title"}, storage.ConstraintEntityNode); err != nil {
							t.Error(err)
						}
					}
					return 0, 0
				}).Close()
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				result, err := executor.Execute(ctx, "CALL db.index.fulltext.queryNodes('doc_text', 'harbor') YIELD node RETURN node.name", nil)
				if !test.anew {
					require.ErrorContains(t, err, "there is no such fulltext schema index: doc_text")
				} else {
					require.NoError(t, err)
					require.Equal(t, test.want, fmt.Sprint(result.Rows))
				}
				require.Equal(t, min(test.looks, fulltextIndexLooks), went)
			})
		}
	}
}
