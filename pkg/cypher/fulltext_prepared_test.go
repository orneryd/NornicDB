package cypher

import (
	"context"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testutil/memorypressure"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The indexes that are declared when a database starts, and one that is created later,
// are prepared by the search service. Nobody's question reads a whole index.
func TestFulltextIndexesArePreparedWithoutAQuestion(t *testing.T) {
	_, store := fulltextMaintainedFixture(t, 160)
	ctx := t.Context()
	service := search.NewService(store, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "link", StartNode: "n000000", EndNode: "n000040", Type: "LINK", Properties: map[string]any{"text": "hotel"}}))
	store.take()
	require.NoError(t, PrepareFulltextIndexes(ctx, service))
	scans, _ := store.take()
	require.Equal(t, 1, int(scans))
	ask := func(query string, rows int) {
		t.Helper()
		store.take()
		result, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, rows)
		scans, _ := store.take()
		require.Zero(t, scans, query)
	}
	ask("CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN node.id", 4)
	for _, statement := range []string{
		"CREATE FULLTEXT INDEX links FOR ()-[r:LINK]-() ON EACH [r.text]",
		"CREATE FULLTEXT INDEX titles FOR (n:Unrelated) ON EACH [n.title]",
		"CALL db.index.fulltext.createNodeIndex('bodies', ['Unrelated'], ['text'])",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return len(service.FulltextRetention()) == 4 }, 10*time.Second, time.Millisecond)
	ask("CALL db.index.fulltext.queryRelationships('links','hotel') YIELD relationship RETURN type(relationship)", 1)
	ask("CALL db.index.fulltext.queryNodes('titles','correspondence') YIELD node RETURN node.id", 120)
	ask("CALL db.index.fulltext.queryNodes('bodies','routine') YIELD node RETURN node.id", 120)
	_, err := exec.Execute(ctx, "DROP INDEX titles", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "DROP INDEX links", nil)
	require.NoError(t, err)
	require.Len(t, service.FulltextRetention(), 2)
	for _, status := range service.FulltextRetention() {
		require.NotEqual(t, "titles", status.Index, "the copy goes with its index")
	}
}

// Until an index is prepared SHOW INDEXES and db.indexes say so, and the await
// procedures wait for it within their timeout.
func TestFulltextIndexStateWhileItIsPrepared(t *testing.T) {
	memorypressure.WithoutRuntimePressure(t) // nothing is prepared ahead while memory is short
	_, counted := fulltextMaintainedFixture(t, 160)
	ctx := t.Context()
	probe := &fulltextPopulationProbe{NamespacedEngine: counted.NamespacedEngine, published: true}
	entered, release := make(chan struct{}), make(chan struct{})
	enter, let := sync.OnceFunc(func() { close(entered) }), sync.OnceFunc(func() { close(release) })
	service := search.NewService(probe, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { let(); require.NoError(t, service.Close()) })
	// db.awaitIndexes waits for the built-in search indexes too. They are ready, as
	// after the start of a server.
	require.NoError(t, service.BuildIndexes(ctx))
	probe.crossing = func(ctx context.Context) error {
		enter()
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	exec := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0})
	exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	states := func() []any {
		t.Helper()
		shown, err := exec.Execute(ctx, "SHOW INDEXES YIELD name, state, populationPercent WHERE name = 'source_text' RETURN state, populationPercent", nil)
		require.NoError(t, err)
		require.Len(t, shown.Rows, 1)
		listed, err := exec.Execute(ctx, "CALL db.indexes() YIELD name, state WHERE name = 'source_text' RETURN state", nil)
		require.NoError(t, err)
		require.Len(t, listed.Rows, 1)
		require.Equal(t, shown.Rows[0][0], listed.Rows[0][0])
		return shown.Rows[0]
	}
	ExpectFulltextIndexes(service)
	require.Equal(t, []any{"POPULATING", 0.0}, states(), "the service has not begun")
	prepared := make(chan error, 1)
	go func() { prepared <- PrepareFulltextIndexes(ctx, service) }()
	select {
	case <-entered:
	case <-time.After(30 * time.Second):
		t.Fatal("the index is not prepared")
	}
	require.Equal(t, "POPULATING", states()[0])
	for _, await := range []string{"CALL db.awaitIndex('source_text', 0)", "CALL db.awaitIndexes(0)"} {
		_, err := exec.Execute(ctx, await, nil)
		require.ErrorContains(t, err, "within a reasonable time", await)
	}
	// In a transaction too: the index was there before it. One that the transaction
	// creates is not waited for.
	for _, statement := range []string{"BEGIN", "CREATE FULLTEXT INDEX mine FOR (n:Source) ON EACH [n.title]", "CALL db.awaitIndex('mine', 0)"} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err, statement)
	}
	_, err := exec.Execute(ctx, "CALL db.awaitIndex('source_text', 0)", nil)
	require.ErrorContains(t, err, "within a reasonable time")
	_, err = exec.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
	time.AfterFunc(50*time.Millisecond, let)
	for _, await := range []string{"CALL db.awaitIndex('source_text', 60)", "CALL db.awaitIndexes(60)"} {
		_, err := exec.Execute(ctx, await, nil)
		require.NoError(t, err, await)
		require.Equal(t, []any{"ONLINE", 100.0}, states(), await)
	}
	require.NoError(t, <-prepared)
}

// An index is ONLINE as soon as its copy is there, whoever had it prepared, and the
// await procedures return at once where there is nothing to wait for: without a search
// service, and where no copy is kept.
func TestFulltextIndexStateWithoutTheStart(t *testing.T) {
	_, store := fulltextMaintainedFixture(t, 160)
	ctx := t.Context()
	state := func(exec *StorageExecutor) any {
		t.Helper()
		shown, err := exec.Execute(ctx, "SHOW INDEXES YIELD name, state WHERE name = 'source_text' RETURN state", nil)
		require.NoError(t, err)
		require.Len(t, shown.Rows, 1)
		return shown.Rows[0][0]
	}
	await := func(exec *StorageExecutor, statements ...string) {
		t.Helper()
		for _, statement := range statements {
			begun := time.Now()
			_, err := exec.Execute(ctx, statement, nil)
			require.NoError(t, err, statement)
			require.Less(t, time.Since(begun), 10*time.Second, statement)
		}
	}
	bare := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	bare.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return nil })
	require.Equal(t, "ONLINE", state(bare))
	await(bare, "CALL db.awaitIndex('source_text', 60)", "CALL db.awaitIndexes(60)")

	// Buffered writes: there is no record of changes, so no copy is prepared.
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true, WriteBehind: true}))
	require.NoError(t, err)
	buffered, bufferedStore := fulltextMaintainedFixtureOn(t, base, 160)
	bufferedService := search.NewService(bufferedStore, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, bufferedService.Close()) })
	buffered.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return bufferedService })
	ExpectFulltextIndexes(bufferedService)
	require.Equal(t, "ONLINE", state(buffered))
	await(buffered, "CALL db.awaitIndex('source_text', 60)")

	service := search.NewService(store, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	ExpectFulltextIndexes(service)
	require.Equal(t, "POPULATING", state(exec))
	_, err = exec.Execute(ctx, "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN count(node)", nil)
	require.NoError(t, err)
	require.Equal(t, "ONLINE", state(exec), "a question came before the service")
	await(exec, "CALL db.awaitIndex('source_text', 0)")
}

// An index that is dropped and created again is POPULATING until its own copy is ready,
// in one transaction and in two, also as an index over relationships, and also if the
// definition is the same. A rollback changes nothing, and neither does an index of the same name
// in another database.
func TestFulltextIndexDefinedAnewIsPopulating(t *testing.T) {
	const (
		drop    = "DROP INDEX source_text"
		nodes   = "CREATE FULLTEXT INDEX source_text FOR (n:Unrelated) ON EACH [n.title]"
		links   = "CREATE FULLTEXT INDEX source_text FOR ()-[r:LINK]-() ON EACH [r.text]"
		show    = "SHOW INDEXES YIELD name, state WHERE name = 'source_text' RETURN state"
		same    = "CREATE FULLTEXT INDEX source_text FOR (n:Source) ON EACH [n.text, n.title]"
		hotels  = "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN node.id"
		nodeAsk = "CALL db.index.fulltext.queryNodes('source_text','correspondence') YIELD node RETURN node.id"
		linkAsk = "CALL db.index.fulltext.queryRelationships('source_text','hotel') YIELD relationship RETURN type(relationship)"
	)
	for _, scenario := range []struct {
		name       string
		statements []string
		state, ask string
		rows       int
	}{
		{"one transaction", []string{"BEGIN", drop, nodes, "COMMIT"}, "POPULATING", nodeAsk, 120},
		{"two transactions", []string{drop, nodes}, "POPULATING", nodeAsk, 120},
		{"over relationships", []string{"BEGIN", drop, links, "COMMIT"}, "POPULATING", linkAsk, 1},
		{"rolled back", []string{"BEGIN", drop, nodes, "ROLLBACK"}, "ONLINE", hotels, 4},
		{"the same definition", []string{"BEGIN", drop, same, "COMMIT"}, "POPULATING", hotels, 4},
		{"another index", []string{"CREATE INDEX other FOR (n:Source) ON (n.id)", "DROP INDEX other"}, "ONLINE", hotels, 4},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			_, counted := fulltextMaintainedFixture(t, 160)
			ctx := t.Context()
			require.NoError(t, counted.CreateEdge(ctx, &storage.Edge{ID: "link", StartNode: "n000000", EndNode: "n000040", Type: "LINK", Properties: map[string]any{"text": "hotel"}}))
			probe := &fulltextPopulationProbe{NamespacedEngine: counted.NamespacedEngine, published: true}
			service := search.NewService(probe, search.DefaultVectorDimensions, nil)
			release := make(chan struct{})
			let := sync.OnceFunc(func() { close(release) })
			t.Cleanup(func() { let(); require.NoError(t, service.Close()) })
			require.NoError(t, service.BuildIndexes(ctx))
			exec := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0})
			exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
			run := func(statement string) [][]any {
				t.Helper()
				result, err := exec.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
				return result.Rows
			}
			require.NoError(t, PrepareFulltextIndexes(ctx, service))
			// The same name in another database, with a service of its own.
			other, otherStore := fulltextMaintainedFixture(t, 160)
			otherService := search.NewService(otherStore, search.DefaultVectorDimensions, nil)
			t.Cleanup(func() { require.NoError(t, otherService.Close()) })
			other.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return otherService })
			require.NoError(t, PrepareFulltextIndexes(ctx, otherService))

			require.Equal(t, [][]any{{"ONLINE"}}, run(show))
			probe.crossing = func(ctx context.Context) error {
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			for _, statement := range scenario.statements {
				run(statement)
			}
			require.Equal(t, [][]any{{scenario.state}}, run(show))
			if scenario.state == "POPULATING" {
				_, err := exec.Execute(ctx, "CALL db.awaitIndex('source_text', 0)", nil)
				require.ErrorContains(t, err, "within a reasonable time")
			}
			elsewhere, err := other.Execute(ctx, show, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"ONLINE"}}, elsewhere.Rows)
			let()
			run("CALL db.awaitIndexes(60)")
			require.Equal(t, [][]any{{"ONLINE"}}, run(show))
			require.Len(t, run(scenario.ask), scenario.rows)
		})
	}
}

// A question and an await that wait for an index's first copy while the index goes: the
// question is answered as one that is asked now, nothing of the dropped index stays or
// comes back, and any other statement about the schema changes nothing.
func TestFulltextQuestionWaitsWhileItsIndexGoes(t *testing.T) {
	const (
		drop    = "DROP INDEX source_text"
		anew    = "CREATE FULLTEXT INDEX source_text FOR (n:Unrelated) ON EACH [n.title, n.text]"
		links   = "CREATE FULLTEXT INDEX source_text FOR ()-[r:LINK]-() ON EACH [r.text]"
		await   = "CALL db.awaitIndex('source_text', 60)"
		hotels  = "CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN node.id"
		regular = "CALL db.index.fulltext.queryNodes('source_text','routine') YIELD node RETURN node.id"
	)
	for _, scenario := range []struct {
		name       string
		statements []string
		ask        string
		rows       int // -1: there is no such index
		copies     int
	}{
		{"dropped", []string{drop}, hotels, -1, 0},
		{"dropped in a transaction", []string{"BEGIN", drop, "COMMIT"}, hotels, -1, 0},
		{"anew in one transaction", []string{"BEGIN", drop, anew, "COMMIT"}, regular, 120, 1},
		{"rolled back", []string{"BEGIN", drop, "ROLLBACK"}, hotels, 4, 1},
		{"another index", []string{"CREATE INDEX other FOR (n:Source) ON (n.id)"}, hotels, 4, 1},
		// A node question on an index over relationships reads every node.
		{"over relationships", []string{"BEGIN", drop, links, "COMMIT"}, hotels, 4, 2},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			_, counted := fulltextMaintainedFixture(t, 160)
			ctx := t.Context()
			probe := &fulltextPopulationProbe{NamespacedEngine: counted.NamespacedEngine, published: true}
			service := search.NewService(probe, search.DefaultVectorDimensions, nil)
			entered, release := make(chan struct{}, 64), make(chan struct{})
			let := sync.OnceFunc(func() { close(release) })
			t.Cleanup(func() { let(); require.NoError(t, service.Close()) })
			require.NoError(t, service.BuildIndexes(ctx))
			probe.crossing = func(ctx context.Context) error {
				entered <- struct{}{}
				select {
				case <-release:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			executor := func() *StorageExecutor {
				exec := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0})
				exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
				return exec
			}
			ExpectFulltextIndexes(service)
			type answer struct {
				result *ExecuteResult
				err    error
			}
			waiting := func(statement string) <-chan answer {
				answered := make(chan answer, 1)
				go func() {
					result, err := executor().Execute(ctx, statement, nil)
					answered <- answer{result, err}
				}()
				return answered
			}
			asked := waiting(scenario.ask)
			<-entered
			awaited := waiting(await)
			time.Sleep(20 * time.Millisecond)
			session := executor()
			for _, statement := range scenario.statements {
				_, err := session.Execute(ctx, statement, nil)
				require.NoError(t, err, statement)
			}
			if scenario.rows < 0 {
				// Nobody lets the reading go on: the DROP itself ends it.
				require.ErrorContains(t, (<-asked).err, "source_text")
				require.ErrorContains(t, (<-awaited).err, "No such index 'source_text'")
			}
			let()
			if scenario.rows >= 0 {
				got := <-asked
				require.NoError(t, got.err)
				require.Len(t, got.result.Rows, scenario.rows)
				require.NoError(t, (<-awaited).err)
			}
			held := func() int { readers, _ := storage.PublishedChangesHeldForTesting(probe); return readers }
			require.Eventually(t, func() bool { return held() == scenario.copies }, 10*time.Second, time.Millisecond, "copies that are kept up to date")
			_, err := counted.CreateNode(ctx, &storage.Node{ID: "later", Labels: []string{"Source", "Unrelated"}, Properties: map[string]any{"text": "hotel routine"}})
			require.NoError(t, err)
			again, err := session.Execute(ctx, scenario.ask, nil)
			if scenario.rows < 0 {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
				require.Len(t, again.Rows, scenario.rows+1)
			}
			require.Equal(t, scenario.copies, held())
		})
	}
}

// A list of indexes that is kept ends when the state of a full-text index in it changes,
// although neither the graph nor the schema does: when the service is about to prepare its
// copy, and when the copy is ready.
func TestFulltextKeptIndexListShowsTheState(t *testing.T) {
	_, counted := fulltextMaintainedFixture(t, 160)
	ctx := t.Context()
	probe := &fulltextPopulationProbe{NamespacedEngine: counted.NamespacedEngine, published: true}
	entered, release := make(chan struct{}, 64), make(chan struct{})
	let := sync.OnceFunc(func() { close(release) })
	service := search.NewService(probe, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { let(); require.NoError(t, service.Close()) })
	require.NoError(t, service.BuildIndexes(ctx))
	probe.crossing = func(ctx context.Context) error {
		entered <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	exec := NewStorageExecutor(probe)
	exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	states := func(want string, step string) {
		t.Helper()
		for range 3 {
			result, err := exec.Execute(ctx, "CALL db.indexes() YIELD name, state WHERE name = 'source_text' RETURN state", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{want}}, result.Rows, step)
		}
	}
	states("ONLINE", "nobody prepares it")
	hits, _, _, _, _ := exec.cache.Stats()
	require.Positive(t, hits, "the list is kept")
	ExpectFulltextIndexes(service)
	states("POPULATING", "the service is about to prepare it")
	prepared := make(chan error, 1)
	go func() { prepared <- PrepareFulltextIndexes(ctx, service) }()
	<-entered
	states("POPULATING", "it is prepared")
	let()
	require.NoError(t, <-prepared)
	states("ONLINE", "its copy is ready")
}

// The same wherever in a statement the list is read, and of whichever database: in a
// subquery, as the parameter of another statement, and in a part of a composite database.
func TestFulltextKeptIndexListOfAnotherDatabaseShowsTheState(t *testing.T) {
	const list = "CALL db.indexes() YIELD name, state WHERE name = $name RETURN state"
	for name, place := range map[string]string{
		"USE":                     "USE docs " + list,
		"a part in a subquery":    "USE everything CALL { USE everything.d " + list + " } RETURN state",
		"apoc.cypher.run":         "CALL apoc.cypher.run('USE docs " + list + "', {name: $name}) YIELD value RETURN value.state AS state",
		"apoc.cypher.run, a part": "CALL apoc.cypher.run('USE everything.d " + list + "', {name: $name}) YIELD value RETURN value.state AS state",
	} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			f := newOtherDatabase(t)
			docs, err := f.manager.GetStorage("docs")
			require.NoError(t, err)
			_, err = docs.CreateNode(ctx, &storage.Node{ID: "found", Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha"}})
			require.NoError(t, err)
			_, err = NewStorageExecutor(docs).Execute(ctx, "CREATE FULLTEXT INDEX texts FOR (n:Doc) ON EACH [n.text]", nil)
			require.NoError(t, err)
			service := search.NewService(docs, 2, nil)
			t.Cleanup(func() { require.NoError(t, service.Close()) })
			require.NoError(t, service.BuildIndexes(ctx))
			f.client.SetSearchServiceResolver(f.manager.DefaultDatabaseName(), func(database string) *search.Service {
				if database == "docs" {
					return service
				}
				return nil
			})
			states := func(want string) {
				t.Helper()
				for range 3 {
					result, err := f.client.Execute(ctx, place, map[string]any{"name": "texts"})
					require.NoError(t, err)
					require.Equal(t, [][]any{{want}}, result.Rows)
				}
			}
			states("ONLINE")
			if name != "USE" { // it goes on in docs, with the cache of an executor there
				hits, _, _, _, _ := f.client.cache.Stats()
				require.Positive(t, hits, "the list is kept")
			}
			ExpectFulltextIndexes(service)
			states("POPULATING")
			require.NoError(t, PrepareFulltextIndexes(ctx, service))
			states("ONLINE")
		})
	}
}
