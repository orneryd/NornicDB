package nornicdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func plainProvider(e *recordingEmbedder) embed.Embedder { return e }

// createSending creates a node in a database of the server during a pause.
func (s *sendingServer) createSending(database, id, text string, labels ...string) {
	if len(labels) == 0 {
		labels = []string{"Doc"}
	}
	_, err := s.view(database).CreateNode(s.Context(), &storage.Node{ID: storage.NodeID(id), Labels: labels, Properties: map[string]any{"content": text}})
	require.NoError(s, err)
}

// A database is dropped and created again under its name while the caller of a claimed node
// is asked. The new one numbers its versions from the start, so the version of the node
// that was claimed can come again: the drop itself ends the claim.
func TestDatabaseCreatedAgainWhileItsNodeIsClaimed(t *testing.T) {
	for _, layout := range []string{multidb.StorageShared, multidb.StorageIsolated} {
		t.Run(layout, func(t *testing.T) {
			s := openSendingServer(t, plainProvider, false)
			create := func(text string) {
				require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "again", Options: map[string]string{multidb.OptionStorageLayout: layout}}))
				_, err := s.view("again").CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": text}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
				require.NoError(t, err)
			}
			setEmbeddingPaused(t, s.db, true)
			create("of the old database")
			held := s.halts[whenAsked].arm(t, "again:a", 1)
			count, err := s.db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "again", askedAuthority{s.halts[whenAsked].at})
			require.NoError(t, err)
			require.Equal(t, 1, count)
			setEmbeddingPaused(t, s.db, false)
			held.await(t)
			require.NoError(t, s.manager.DropDatabase(t.Context(), "again"))
			create("of the new database")
			_, err = s.view("again").CreateNode(t.Context(), &storage.Node{ID: "b", Labels: []string{"Doc"}, Properties: map[string]any{"content": "beside it"}})
			require.NoError(t, err)
			held.goOn()
			require.Eventually(t, func() bool { return s.provider.sent("beside it") == 1 && s.idle() }, 10*time.Second, time.Millisecond)
			require.Zero(t, s.provider.sent("of the"), "neither the text that is gone, nor that of a node with vectors")
			require.Empty(t, s.keeps("again:a"))
		})
	}
}

// A claim that is open while a restore replaces its store sends nothing any more, although
// a restored node can have the version of the claimed one by chance. The restored node is
// sent instead. A claim in another store goes on.
func TestClaimEndsWithItsStore(t *testing.T) {
	for _, own := range []bool{false, true} {
		t.Run(fmt.Sprintf("own=%t", own), func(t *testing.T) {
			s := openSendingServer(t, plainProvider, false)
			database := "last"
			if own {
				database = "own"
				require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: database, Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}))
			}
			setEmbeddingPaused(t, s.db, true)
			s.createSending(database, "a", "claimed text")
			backup := filepath.Join(t.TempDir(), "backup")
			require.NoError(t, s.db.Backup(t.Context(), backup))
			held := s.halts[whenCut].arm(t, "claimed text", 0)
			setEmbeddingPaused(t, s.db, false)
			held.await(t)
			// DB.Restore waits up to half a minute for the claim; these are its steps after that.
			queue := s.db.GetEmbedQueue()
			release := queue.holdForRestore(0)
			badger := unwrapToBadgerEngine(s.db.baseStorage)
			require.NoError(t, badger.Restore(backup))
			require.Zero(t, s.provider.sent("claimed text"))
			queue.storeReplaced(s.db.nodesIn(badger))
			release()
			cut := s.halts[whenCut].arm(t, "claimed text", 0)
			held.goOn()
			if !own { // it is claimed anew, from the restored store
				cut.await(t)
				require.Zero(t, s.provider.sent("claimed text"))
			}
			cut.goOn()
			require.Eventually(t, func() bool { return s.provider.sent("claimed text") == 1 && s.embedded(database, "a", false) }, 10*time.Second, time.Millisecond)
			require.Eventually(t, s.idle, 10*time.Second, time.Millisecond)
			require.Equal(t, 1, s.provider.sent("claimed text"))
		})
	}
}

// A native restore replaces the store of the default database, which can be one of its own.
// The queue forgets the nodes of exactly that store.
func TestRestoreOfAnOwnDefaultStore(t *testing.T) {
	dir := t.TempDir()
	open := func(name string) (*DB, *multidb.DatabaseManager) {
		db := openEmbeddingPauseDB(t, dir, func(c *Config) { c.Database.DefaultDatabase, c.Database.DataDir = name, dir })
		return db, wireServer(t, db)
	}
	db, manager := open("nornic")
	require.NoError(t, manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "other", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}))
	require.NoError(t, db.Close())
	db, manager = open("other")
	require.NotNil(t, db.isolatedDefault)
	provider := newRecordingEmbedder()
	require.True(t, db.SetEmbedder(provider))
	queue := db.GetEmbedQueue()
	setEmbeddingPaused(t, db, true)
	backup := filepath.Join(t.TempDir(), "backup")
	require.NoError(t, db.Backup(t.Context(), backup))
	for _, name := range []string{"nornic", "other"} {
		_, err := storeOf(t, manager, name).CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(name + ":a"), Labels: []string{"Doc"}, Properties: map[string]any{"content": "again " + name}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
		require.NoError(t, err)
		count, err := db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), name, permittingAuthority{})
		require.NoError(t, err)
		require.Equal(t, 1, count)
	}
	if err := db.Restore(t.Context(), backup); err != nil {
		// v1.5.6 answers so too, after it has replaced the store: an entry of its own.
		require.ErrorContains(t, err, "recovery-manifest.json")
	}
	_, err := storeOf(t, manager, "other").GetNode(t.Context(), "other:a")
	require.ErrorIs(t, err, storage.ErrNotFound, "the store was replaced")
	queue.claimMu.Lock()
	callers := slices.Collect(maps.Keys(queue.callerJobs))
	queue.claimMu.Unlock()
	require.Equal(t, []string{"nornic:a"}, callers)
	setEmbeddingPaused(t, db, false)
	require.Eventually(t, func() bool { return provider.sent("again nornic") == 1 && queue.Stats().InFlight == 0 }, 10*time.Second, time.Millisecond)
	require.Zero(t, provider.sent("again other"))
	failures, err := db.EmbeddingFailures(t.Context(), 0)
	require.NoError(t, err)
	require.Empty(t, failures)
}

// A node that is written each time before its text could leave is not sent, does not hold
// up the others, and is not taken up without a break. When the writes end, it is sent as it
// is then.
func TestNodeWrittenAllTheTimeHoldsUpNoOther(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	setEmbeddingPaused(t, s.db, true)
	for i := range 4 {
		s.createSending("last", string(rune('a'+i)), fmt.Sprintf("text %c, state 0.", 'a'+i))
	}
	var writes atomic.Int32
	var writing atomic.Bool
	writing.Store(true)
	s.provider.cutting = func(text string) {
		if writing.Load() && strings.Contains(text, "text a") {
			node := &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": fmt.Sprintf("text a, state %d.", writes.Add(1))}}
			require.NoError(s, s.view("last").UpdateNode(s.Context(), storage.NodeUpdateRequest{After: node}))
		}
	}
	setEmbeddingPaused(t, s.db, false)
	require.Eventually(t, func() bool {
		return s.provider.sent("text b") == 1 && s.provider.sent("text c") == 1 && s.provider.sent("text d") == 1
	}, 10*time.Second, time.Millisecond)
	before := writes.Load()
	time.Sleep(time.Second)
	require.Less(t, writes.Load()-before, int32(30), "it is taken up without a break")
	require.Positive(t, writes.Load()-before, "it waits for something else than itself")
	require.Zero(t, s.provider.sent("text a"))
	require.Equal(t, 1, s.db.PendingEmbeddingsCount())
	writing.Store(false)
	require.Eventually(t, func() bool { return s.embedded("last", "a", false) && s.idle() }, 10*time.Second, time.Millisecond)
	require.Equal(t, []string{fmt.Sprintf("labels: Doc\ncontent: text a, state %d.", writes.Load())}, s.provider.pieces("text a"))
}

// unreadableNode is a store that finds a node and can't read it.
type unreadableNode struct {
	*storage.MemoryEngine
	fails atomic.Bool
	reads atomic.Int32
}

func (e *unreadableNode) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	if id == "docs:a" && e.fails.Load() {
		e.reads.Add(1)
		return nil, errors.New("this node can't be read")
	}
	return e.MemoryEngine.GetNode(ctx, id)
}

// A node that is found and can't be read then holds up no other. It waits, is read again
// after growing breaks, and is sent when it can be read. That is so also for one that has
// failed before.
func TestNodeThatFailsInTheFullReadHoldsUpNoOther(t *testing.T) {
	for _, failedBefore := range []bool{false, true} {
		t.Run(fmt.Sprintf("failed before=%t", failedBefore), func(t *testing.T) {
			engine := &unreadableNode{MemoryEngine: fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))}
			engine.SetEmbeddingsEnabled(true)
			provider := newRecordingEmbedder()
			provider.refuse("docs:a")
			config := DefaultEmbedWorkerConfig()
			config.DeferWorkerStart, config.BatchDelay, config.TriggerDebounceDelay = true, 0, 0
			config.ProviderRetryBackoff, config.ProviderRetryBackoffMax = 200*time.Millisecond, 5*time.Second
			queue := NewEmbedWorker(provider, engine, config)
			t.Cleanup(queue.Close)
			createDoc(t, engine, "docs:a", "docs:a")
			if failedBefore {
				queue.processNextBatch()
				require.Equal(t, 1, provider.sent("docs:a"))
				engine.AddToPendingEmbeddings("docs:a") // as a scan does
			}
			engine.fails.Store(true)
			for _, id := range []string{"docs:b", "docs:c"} {
				createDoc(t, engine, id, id)
			}
			queue.StartWorkers()
			require.Eventually(t, func() bool { return provider.sent("docs:b") == 1 && provider.sent("docs:c") == 1 }, 10*time.Second, time.Millisecond)
			time.Sleep(2 * time.Second)
			require.Equal(t, 1, queue.PendingEmbeddingsCount())
			require.LessOrEqual(t, engine.reads.Load(), int32(20), "it is read without a break")
			before := provider.sent("docs:a")
			provider.refuse("")
			engine.fails.Store(false)
			require.Eventually(t, func() bool { return provider.sent("docs:a") == before+1 && queue.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
			failures, err := queue.ParkedEmbeddingFailures(t.Context(), 0)
			require.NoError(t, err)
			require.Empty(t, failures)
		})
	}
}

// A failed node that is written during a pause waits only if it still is to be embedded:
// the number is right at once, by whatever way it was written.
func TestFailedNodeWrittenDuringAPause(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "own", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageIsolated}}))
	s.provider.refuse("fails")
	databases := []string{"last", "own"}
	setEmbeddingPaused(t, s.db, true)
	for _, database := range databases {
		for _, id := range []string{"a", "b", "c"} {
			s.createSending(database, id, "fails "+id)
		}
	}
	setEmbeddingPaused(t, s.db, false)
	require.Eventually(t, func() bool { return s.db.GetEmbedQueue().Stats().Failed == 6 && s.idle() }, 10*time.Second, time.Millisecond)
	setEmbeddingPaused(t, s.db, true)
	require.Equal(t, 6, embeddingStatus(t, s.db).Pending)
	for i, database := range databases {
		require.NoError(t, s.run(database, "MATCH (n) WHERE n.content = 'fails a' SET n:Secret"))
		require.Equal(t, 5-2*i, embeddingStatus(t, s.db).Pending, "an excluded label in %q", database)
		require.NoError(t, s.view(database).UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: "b", Labels: []string{"Doc"}, Properties: map[string]any{"content": "fails b", "embedding_skipped": true}}}))
		require.Equal(t, 4-2*i, embeddingStatus(t, s.db).Pending, "not to be embedded in %q", database)
		require.NoError(t, s.run(database, "MATCH (n) WHERE n.content = 'fails c' SET n.content = 'works now'"))
		require.Equal(t, 4-2*i, embeddingStatus(t, s.db).Pending, "another text in %q", database)
	}
	setEmbeddingPaused(t, s.db, false)
	require.Eventually(t, func() bool { return s.provider.sent("works now") == 2 && s.db.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
	require.Equal(t, 6, s.provider.sent("fails"), "each was sent once, before")
	for _, database := range databases {
		for _, id := range []string{"a", "b", "c"} {
			require.Empty(t, s.keeps(database+":"+id))
		}
	}
}

// inputsServer answers as OpenAI and notes the inputs of each request.
type inputsServer struct {
	guard     sync.Mutex
	requests  [][]string
	answering halt
}

func (s *inputsServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct{ Input []string }
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.guard.Lock()
	s.requests = append(s.requests, body.Input)
	s.guard.Unlock()
	s.answering.at("request")
	data := make([]map[string]any, len(body.Input))
	for i := range data {
		data[i] = map[string]any{"index": i, "embedding": []float32{1, 0, 0, 0, 0, 0, 0, 0}}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func (s *inputsServer) inputs(what string) (count int, twice bool) {
	s.guard.Lock()
	defer s.guard.Unlock()
	seen := map[string]bool{}
	for _, texts := range s.requests {
		for _, text := range texts {
			if strings.Contains(text, what) {
				count++
				twice = twice || seen[text]
				seen[text] = true
			}
		}
	}
	return count, twice
}

// One call to a provider can be several requests. The next one asks again. A node whose
// vectors are complete by then is saved, and only the missing pieces of another are sent
// later: nothing is paid for twice.
func TestSeveralRequestsOfOneCall(t *testing.T) {
	const pieces = 30 // of each node; a request takes 36 of this length
	text := func(mark string) string {
		var text strings.Builder
		for i := range pieces {
			fmt.Fprintf(&text, "%s%02d%s", mark, i, strings.Repeat(" "+mark, 8000/(len(mark)+1)))
		}
		return text.String()
	}
	for name, test := range map[string]struct {
		change        func(s *sendingServer) error
		savesFirst    bool
		first, second bool // is sent to the end
	}{
		"paused":         {savesFirst: true, first: true, second: true, change: func(s *sendingServer) error { return s.pause(true) }},
		"second deleted": {savesFirst: true, first: true, change: func(s *sendingServer) error { return s.run("last", "MATCH (n:Second) DELETE n") }},
		"second labeled": {savesFirst: true, first: true, change: func(s *sendingServer) error { return s.run("last", "MATCH (n:Second) SET n:Secret") }},
		"first deleted":  {first: true, second: true, change: func(s *sendingServer) error { return s.run("last", "MATCH (n:First) DELETE n") }},
	} {
		t.Run(name, func(t *testing.T) {
			provider := &inputsServer{}
			server := httptest.NewServer(provider)
			t.Cleanup(server.Close)
			s := openSendingServer(t, func(*recordingEmbedder) embed.Embedder {
				return embed.NewCachedEmbedder(embed.NewOpenAI(&embed.Config{Provider: "openai", APIURL: server.URL, APIPath: "/v1/embeddings", Model: "one", Dimensions: 8, Timeout: time.Minute}), 0)
			}, false)
			setEmbeddingPaused(t, s.db, true)
			s.createSending("last", "a", text("first"), "First")
			s.createSending("last", "b", text("second"), "Second")
			held := provider.answering.arm(t, "request", 0)
			setEmbeddingPaused(t, s.db, false)
			held.await(t)
			firstSent, _ := provider.inputs("first")
			secondSent, _ := provider.inputs("second")
			require.Greater(t, firstSent, pieces-1, "the first text is complete")
			require.Positive(t, secondSent)
			require.Less(t, secondSent, pieces)
			require.NoError(t, test.change(s))
			held.goOn()
			if name == "paused" {
				require.Eventually(t, s.idle, 10*time.Second, time.Millisecond)
				now, _ := provider.inputs("second")
				require.Equal(t, secondSent, now)
				require.True(t, s.embedded("last", "a", false), "its vectors were complete")
				require.Equal(t, 1, s.db.PendingEmbeddingsCount())
				setEmbeddingPaused(t, s.db, false)
			}
			require.Eventually(t, func() bool { return s.idle() && s.db.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
			if test.savesFirst {
				require.True(t, s.embedded("last", "a", false))
			}
			now, twice := provider.inputs("second")
			require.False(t, twice, "a piece is sent twice")
			if test.second {
				require.True(t, s.embedded("last", "b", false))
				require.Greater(t, now, pieces-1)
			} else {
				require.Equal(t, secondSent, now)
			}
			now, twice = provider.inputs("first")
			require.Equal(t, firstSent, now)
			require.False(t, twice)
		})
	}
}

// What counts is what is committed. A label that a transaction has given and not committed
// yet holds nothing back; a write that does not concern the text does not start it anew.
func TestWhatCountsIsTheCommittedNode(t *testing.T) {
	s := openSendingServer(t, plainProvider, false, func(c *Config) { c.EmbeddingWorker.PropertiesInclude = []string{"content"} })
	setEmbeddingPaused(t, s.db, true)
	s.createSending("last", "a", "one | two | three | four", "First")
	held := s.halts[whenBetween].arm(t, "one", 0)
	setEmbeddingPaused(t, s.db, false)
	held.await(t)
	require.NoError(t, s.run("last", "MATCH (n:First) SET n.seen = 1"))
	transaction := cypher.NewStorageExecutor(s.view("last"))
	for _, statement := range []string{"BEGIN", "MATCH (n:First) SET n:Secret"} {
		_, err := transaction.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	rollback := sync.OnceFunc(func() { _, _ = transaction.Execute(context.Background(), "ROLLBACK", nil) })
	defer rollback()
	held.goOn()
	require.Eventually(t, func() bool { return s.provider.sent("four") == 1 }, 10*time.Second, time.Millisecond)
	rollback() // the vectors wait for it
	require.Eventually(t, func() bool { return s.embedded("last", "a", false) }, 10*time.Second, time.Millisecond)
	for _, piece := range []string{"one", "two", "three", "four"} {
		require.Equal(t, 1, s.provider.sent(piece), piece)
	}
}

// A node whose database is not in the catalog is not sent, does not count and holds up no
// other. The database was dropped, or an offline import has written the nodes before it is
// created: then they are embedded once it is there.
func TestNodesWithoutADatabaseWait(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	_, err := s.db.GetEmbedQueue().storeOf("imported:a")
	require.ErrorIs(t, err, storage.ErrNotFound, "not the shared store")
	createDoc(t, s.db.baseStorage, "imported:a", "written before")
	s.goesOn("beside it")
	require.Zero(t, s.provider.sent("written before"))
	require.Zero(t, s.db.PendingEmbeddingsCount())

	require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "imported"}))
	s.goesOn("after it")
	require.Eventually(t, func() bool { return s.embedded("imported", "a", false) }, 10*time.Second, time.Millisecond)
	require.Equal(t, 1, s.provider.sent("written before"))
}
