package nornicdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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

// createSending creates a node in a database of the server and wakes nothing.
func (s *sendingServer) createSending(database, id, text string, labels ...string) {
	if len(labels) == 0 {
		labels = []string{"Doc"}
	}
	_, err := s.view(database).CreateNode(s.Context(), &storage.Node{ID: storage.NodeID(id), Labels: labels, Properties: map[string]any{"content": text}})
	require.NoError(s, err)
}

// A relationship that is written or deleted, or whose search ends, while its question waits
// for the queue is not sent as it was. All of that is asked after the wait, as for a node. What
// counts is the relationship, not a text of it: that of the search leaves out dates and how a
// list was split.
func TestRelationshipIsAskedAfterTheWait(t *testing.T) {
	for _, change := range []struct{ name, content, statement, old, new string }{
		{"written", "'old text'", "SET r.content = 'new text'", "old text", "new text"},
		{"list split differently", "['old text', 'end']", "SET r.content = ['old', 'text end']", "old text", "text end"},
		{"list joined", "['old text', 'end']", "SET r.content = 'old text end'", `old text"`, "old text end"},
		{"date", "date('2026-01-01')", "SET r.content = date('2027-01-01')", "2026-01-01", "2027-01-01"},
		{"number of another kind", "1000000", "SET r.content = 1000000.0", "1000000", "1e+06"},
		{"deleted", "'old text'", "DELETE r", "old text", ""},
		{"search ended", "'old text'", "", "old text", ""},
	} {
		for _, buffered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/buffered=%t", change.name, buffered), func(t *testing.T) {
				s := openSendingServer(t, plainProvider, false, func(c *Config) { c.Database.AsyncWritesEnabled = buffered })
				queue := s.db.GetEmbedQueue()
				service, err := s.db.GetOrCreateSearchService("last", s.view("last"))
				require.NoError(t, err)
				held := s.halts[whenCut].arm(t, change.old, 0)
				search, end := context.WithCancel(t.Context())
				defer end()
				if change.statement == "" {
					go func() {
						_, _ = s.db.relationshipEmbedFunc("last")(search, &storage.Edge{ID: "r", Type: "CITES", Properties: map[string]any{"content": "old text"}})
					}()
				} else {
					require.NoError(t, s.run("last", "CREATE (:First {embedding_skipped: true})-[:CITES {content: "+change.content+"}]->(:End {embedding_skipped: true})"))
				}
				held.await(t) // the text is cut, and nothing is asked yet

				queue.claimMu.Lock() // as whoever counts the waiting nodes does
				held.goOn()
				time.Sleep(300 * time.Millisecond) // the question waits
				changed := make(chan error, 1)
				go func() {
					if change.statement == "" {
						end()
						changed <- nil
					} else {
						changed <- s.run("last", "MATCH ()-[r:CITES]->() "+change.statement)
					}
				}()
				select {
				case err = <-changed:
				case <-time.After(10 * time.Second):
					err = errors.New("the change waits for the queue")
				}
				queue.claimMu.Unlock()
				require.NoError(t, err)

				if change.new != "" {
					require.Eventually(t, func() bool { return s.provider.sent(change.new) == 1 && s.idle() }, 10*time.Second, time.Millisecond, "the new text is not sent")
					require.Eventually(t, func() bool { return service.RelationshipEmbeddingCount() == 1 }, 10*time.Second, time.Millisecond)
				} else {
					time.Sleep(500 * time.Millisecond)
					require.Zero(t, service.RelationshipEmbeddingCount())
				}
				require.Zero(t, s.provider.sent(change.old))
			})
		}
	}
}

// The same for a stop of the queue while the question of a node or relationship waits.
func TestNothingIsSentAfterAStopOfTheQueue(t *testing.T) {
	for _, what := range []string{"node", "relationship"} {
		t.Run(what, func(t *testing.T) {
			s := openSendingServer(t, plainProvider, false)
			queue := s.db.GetEmbedQueue()
			held := s.halts[whenCut].arm(t, "in work", 0)
			answered := make(chan struct{})
			if what == "node" {
				close(answered)
				s.createSending("last", "a", "in work")
				queue.TriggerImmediate()
			} else {
				go func() {
					defer close(answered)
					_, _ = s.db.relationshipEmbedFunc("last")(t.Context(), &storage.Edge{ID: "r", Type: "CITES", Properties: map[string]any{"content": "in work"}})
				}()
			}
			held.await(t)

			queue.claimMu.Lock()
			held.goOn()
			time.Sleep(300 * time.Millisecond) // the question waits
			stopped := make(chan struct{})
			go func() {
				defer close(stopped)
				s.db.StopEmbedQueue()
			}()
			for wait := 0; queue.ctx.Err() == nil && wait < 10000; wait++ {
				time.Sleep(time.Millisecond)
			}
			ended := queue.ctx.Err()
			queue.claimMu.Unlock()
			<-stopped
			<-answered
			require.Error(t, ended, "the stop waits for the question")
			require.Zero(t, s.provider.sent("in work"))
		})
	}
}

// functionProvider is a provider that an application writes as a function. All that come from
// one function literal have the same code, whatever else they hold.
type functionProvider func(texts []string)

func (f functionProvider) Embed(ctx context.Context, text string) ([]float32, error) {
	vectors, err := f.EmbedBatch(ctx, []string{text})
	return vectors[0], err
}

func (f functionProvider) EmbedBatch(_ context.Context, texts []string) ([][]float32, error) {
	f(texts)
	vectors := make([][]float32, len(texts))
	for i := range vectors {
		vectors[i] = []float32{1, 0, 0, 0, 0, 0, 0, 0}
	}
	return vectors, nil
}

func (f functionProvider) ChunkText(text string, _, _ int) ([]string, error) {
	return []string{text}, nil
}
func (f functionProvider) Dimensions() int { return 8 }
func (f functionProvider) Model() string   { return "function" }
func (f functionProvider) Backend() string { return "cpu" }

// functionDocuments takes several documents in one call.
type functionDocuments struct{ functionProvider }

func (f functionDocuments) EmbedDocumentBatchChunks(ctx context.Context, texts []string, _, _ int) ([]*embed.DocumentChunkResult, error) {
	vectors, err := f.EmbedBatch(ctx, texts)
	results := make([]*embed.DocumentChunkResult, len(texts))
	for i := range texts {
		results[i] = &embed.DocumentChunkResult{Chunks: texts[i : i+1], Embeddings: vectors[i : i+1]}
	}
	return results, err
}

// Each node goes to the provider that was found for it, also if two providers can't be told
// apart.
func TestNodesStayWithTheProviderFoundForThem(t *testing.T) {
	for _, documents := range []bool{false, true} {
		t.Run(fmt.Sprintf("documents=%t", documents), func(t *testing.T) {
			s := openSendingServer(t, plainProvider, false)
			setEmbeddingPaused(t, s.db, true)
			var guard sync.Mutex
			got := map[string][]string{}
			provider := func(name string) embed.Embedder {
				function := functionProvider(func(texts []string) {
					guard.Lock()
					defer guard.Unlock()
					got[name] = append(got[name], texts...)
				})
				if documents {
					return functionDocuments{function}
				}
				return function
			}
			providers := map[storage.NodeID]embed.Embedder{"last:a": provider("one"), "last:b": provider("two")}
			s.db.GetEmbedQueue().SetEmbedderResolver(func(id storage.NodeID) (embed.Embedder, error) { return providers[id], nil })
			s.createSending("last", "a", "for one")
			s.createSending("last", "b", "for two")
			setEmbeddingPaused(t, s.db, false)
			require.Eventually(t, func() bool { return s.embedded("last", "a", false) && s.embedded("last", "b", false) && s.idle() }, 10*time.Second, time.Millisecond)
			guard.Lock()
			defer guard.Unlock()
			require.Equal(t, map[string][]string{"one": {"labels: Doc\ncontent: for one"}, "two": {"labels: Doc\ncontent: for two"}}, got)
		})
	}
}

// Without a resolver there is one provider for all nodes, so they go to it together, also if it
// can't be compared.
func TestOneProviderTakesSeveralNodesInACall(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	setEmbeddingPaused(t, s.db, true)
	var guard sync.Mutex
	var calls [][]string
	s.db.GetEmbedQueue().SetEmbedder(functionDocuments{functionProvider(func(texts []string) {
		guard.Lock()
		defer guard.Unlock()
		calls = append(calls, slices.Clone(texts))
	})})
	s.db.GetEmbedQueue().SetEmbedderResolver(nil)
	s.createSending("last", "a", "first")
	s.createSending("last", "b", "second")
	setEmbeddingPaused(t, s.db, false)
	require.Eventually(t, func() bool { return s.embedded("last", "a", false) && s.embedded("last", "b", false) && s.idle() }, 10*time.Second, time.Millisecond)
	guard.Lock()
	defer guard.Unlock()
	require.Len(t, calls, 1)
	require.ElementsMatch(t, []string{"labels: Doc\ncontent: first", "labels: Doc\ncontent: second"}, calls[0])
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

// A caller is asked again at the first byte of the text, with the connection open. If that
// takes longer than the connection lasts, the node goes back with its caller and begins anew.
// It has not failed.
func TestCallerThatOutlastsTheConnection(t *testing.T) {
	provider := &inputsServer{}
	server := httptest.NewServer(provider)
	t.Cleanup(server.Close)
	s := openSendingServer(t, func(*recordingEmbedder) embed.Embedder {
		return embed.NewOpenAI(&embed.Config{Provider: "openai", APIURL: server.URL, APIPath: "/v1/embeddings", Model: "one", Dimensions: 8, Timeout: 200 * time.Millisecond})
	}, false)
	_, err := s.view("last").CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": "of a caller"}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
	require.NoError(t, err)
	var asked atomic.Int32
	count, err := s.db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "last", askedAuthority{func(string) {
		if asked.Add(1) == 3 { // for the regeneration, before the request, at the first byte
			time.Sleep(600 * time.Millisecond)
		}
	}})
	require.NoError(t, err)
	require.Equal(t, 1, count)
	require.Eventually(t, func() bool {
		sent, _ := provider.inputs("of a caller")
		return sent > 0 && s.idle() && s.embedded("last", "a", false)
	}, 10*time.Second, time.Millisecond)
	sent, _ := provider.inputs("of a caller")
	require.Equal(t, 1, sent)
	require.GreaterOrEqual(t, asked.Load(), int32(5), "it was asked anew")
	require.Zero(t, s.db.GetEmbedQueue().Stats().Failed)
	require.Empty(t, s.keeps("last:a"))
}

// How long a caller takes to answer has no part in what an answer of the service counts for.
// A text that was delivered and refused is a failed attempt: it is tried as often as the
// setting says, and listed as failed then. It is not sent again and again.
func TestServiceThatRefusesAfterASlowCaller(t *testing.T) {
	for _, slow := range []time.Duration{0, 1200 * time.Millisecond} {
		t.Run(slow.String(), func(t *testing.T) {
			var delivered atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if text, err := io.ReadAll(r.Body); err == nil && strings.Contains(string(text), "of a caller") {
					delivered.Add(1)
				}
				http.Error(w, "too late", http.StatusRequestTimeout)
			}))
			t.Cleanup(server.Close)
			s := openSendingServer(t, func(*recordingEmbedder) embed.Embedder {
				return embed.NewOpenAI(&embed.Config{Provider: "openai", APIURL: server.URL, APIPath: "/v1/embeddings", Model: "one", Dimensions: 8, Timeout: time.Minute})
			}, false, func(c *Config) { c.EmbeddingWorker.MaxRetries = 1 })
			queue := s.db.GetEmbedQueue()
			queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 100*time.Millisecond, 100*time.Millisecond
			_, err := s.view("last").CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: map[string]any{"content": "of a caller"}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
			require.NoError(t, err)
			var asked atomic.Int32
			_, err = s.db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "last", askedAuthority{func(string) {
				if asked.Add(1)%2 == 1 && asked.Load() > 1 { // at the first byte of each request
					time.Sleep(slow)
				}
			}})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return queue.Stats().Parked == 1 && s.idle() }, 20*time.Second, 5*time.Millisecond)
			time.Sleep(300 * time.Millisecond)
			require.EqualValues(t, 2, delivered.Load(), "the first attempt and one more")
			require.Equal(t, 2, queue.Stats().Failed)
			require.Zero(t, s.db.PendingEmbeddingsCount())
		})
	}
}

// What counts is what is committed: a label that a transaction has given and not committed
// yet holds nothing back.
func TestWhatCountsIsTheCommittedNode(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	setEmbeddingPaused(t, s.db, true)
	s.createSending("last", "a", "one | two | three | four", "First")
	held := s.halts[whenBetween].arm(t, "one", 0)
	setEmbeddingPaused(t, s.db, false)
	held.await(t)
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

// Any write after the claim makes the server read the node again before its next request,
// whatever of it is sent. "updatedAt" is never part of the text, but a provider that takes
// properties gets it. A text that is with the provider then is not sent again for it, but
// its properties are.
func TestNodeWrittenAfterTheClaimIsReadAgain(t *testing.T) {
	for _, how := range sendingWays {
		if how.name == relationshipWay {
			continue // relationship search compares the text of the relationship itself
		}
		for _, when := range how.moments {
			t.Run(how.name+"/"+when, func(t *testing.T) {
				s := openSendingServer(t, how.provider, how.resolved)
				ids := []string{"a", "b"}
				if when == whenOther {
					slices.Reverse(ids)
				}
				setEmbeddingPaused(t, s.db, true)
				for i, label := range []string{"First", "Second"} {
					mark := strings.ToLower(label)
					node := &storage.Node{ID: storage.NodeID(ids[i]), Labels: []string{label}, Properties: map[string]any{"content": fmt.Sprintf("%[1]s.1 | %[1]s.2 | %[1]s.3 | %[1]s.4", mark), "updatedAt": "old " + mark}}
					if when == whenAsked {
						node.ChunkEmbeddings = [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}
					}
					_, err := s.view("last").CreateNode(t.Context(), node)
					require.NoError(t, err)
				}
				match, pass := "first", 0
				switch when {
				case whenClaimed:
					match = "last:a"
				case whenAsked:
					match, pass = "last:a", 1
				case whenOther:
					match = "second"
				case whenAnswering:
					pass = how.requests - 1
				}
				held := s.halts[when].arm(t, match, pass)
				if when == whenAsked {
					_, err := s.db.RegenerateDatabaseEmbeddingsForCaller(t.Context(), "last", askedAuthority{s.halts[whenAsked].at})
					require.NoError(t, err)
				}
				s.split.Store(how.split)
				setEmbeddingPaused(t, s.db, false)
				held.await(t)
				before := s.provider.sent("first")
				require.NoError(t, s.run("last", "MATCH (n:First) SET n.updatedAt = 'new'"))
				documents := len(s.provider.given("updatedAt", 0))
				held.goOn()
				require.Eventually(t, func() bool {
					return s.idle() && s.db.PendingEmbeddingsCount() == 0 && s.embedded("last", "a", false) && s.embedded("last", "b", false) && s.provider.sent("second") > 0
				}, 10*time.Second, time.Millisecond)
				time.Sleep(100 * time.Millisecond)
				require.True(t, s.idle())

				want := how.pieces
				structured := len(s.provider.given("updatedAt", 0)) > 0
				if when == whenBetween || when == whenAnswering && structured {
					want += before
				}
				require.Len(t, s.provider.pieces("first"), want, "%q", s.provider.pieces("first"))
				if structured {
					given := slices.DeleteFunc(s.provider.given("updatedAt", documents), func(value any) bool { return value == "old second" })
					require.Equal(t, []any{"new"}, given)
				}
			})
		}
	}
}

// heldAuthority holds the first question to a caller, and permits what its context permits.
type heldAuthority struct {
	asked, goOn chan struct{}
	once        *sync.Once
}

func (a heldAuthority) RevalidateEmbeddingJob(ctx context.Context, _ []*storage.Node) error {
	a.once.Do(func() { close(a.asked); <-a.goOn })
	return ctx.Err()
}

// A reset ends the question that is under way, and no other one of the same regeneration.
func TestAResetEndsOneQuestionOfARegeneration(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	setEmbeddingPaused(t, s.db, true)
	for _, id := range []storage.NodeID{"a", "b", "c"} {
		_, err := s.view("last").CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"content": "text"}, ChunkEmbeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}})
		require.NoError(t, err)
	}
	caller := heldAuthority{make(chan struct{}), make(chan struct{}), new(sync.Once)}
	goOn := sync.OnceFunc(func() { close(caller.goOn) })
	defer goOn()
	queued := make(chan int, 1)
	go func() {
		count, err := s.db.RegenerateDatabaseEmbeddingsForCaller(context.Background(), "last", caller)
		if err != nil {
			t.Errorf("the regeneration: %v", err)
		}
		queued <- count
	}()
	within(t, "the question", caller.asked)
	require.NoError(t, s.db.ResetEmbedWorker())
	goOn()
	require.Equal(t, 2, within(t, "the end of the regeneration", queued))
}

// Texts arrive one by one while the worker is at work. The longer it rests after a request, the
// more of them go out together.
func TestALongerBatchDelayCollectsMoreTexts(t *testing.T) {
	const texts = 15
	delays := []time.Duration{500 * time.Millisecond, 3 * time.Second}
	requests := make([]int, len(delays))
	t.Run("side by side", func(t *testing.T) {
		for i, delay := range delays {
			t.Run(delay.String(), func(t *testing.T) {
				t.Parallel()
				s := openSendingServer(t, func(e *recordingEmbedder) embed.Embedder { return recordingDocuments{e} }, false, func(c *Config) {
					c.EmbeddingWorker.BatchDelay, c.EmbeddingWorker.TriggerDebounceDelay = delay, 2*time.Second
				})
				queue := s.db.GetEmbedQueue()
				queue.config.EmbedBatchSize = 32
				for n := range texts {
					id := fmt.Sprintf("text-%02d", n)
					s.createSending("last", id, id)
					queue.Enqueue("last:" + id)
					time.Sleep(800 * time.Millisecond)
				}
				require.Eventually(t, func() bool { return len(s.provider.pieces("text-")) >= texts && s.idle() }, 20*time.Second, 10*time.Millisecond)
				require.Len(t, s.provider.pieces("text-"), texts, "each text once")
				s.provider.guard.Lock()
				defer s.provider.guard.Unlock()
				requests[i] = len(s.provider.requests)
			})
		}
	})
	t.Logf("requests for %d texts: %d with %v, %d with %v", texts, requests[0], delays[0], requests[1], delays[1])
	require.Less(t, requests[1], requests[0])
}

// answeringEmbedder changes the answers of the service.
type answeringEmbedder struct {
	*recordingEmbedder
	change func([][]float32) [][]float32
}

func (e *answeringEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	vectors, err := e.recordingEmbedder.EmbedBatch(ctx, texts)
	if err == nil && e.change != nil {
		vectors = e.change(vectors)
	}
	return vectors, err
}

// Each call is paid for. However an attempt ends, an unchanged text costs one call, or those
// that the retry rule gives it: the first and two more here. Scans and wake-ups go on meanwhile.
// Texts that the service refuses are in TestEmbedWorkerDLQPublicProviderTerminal, writes that
// change no text in TestNodeWrittenAfterTheClaimIsReadAgain.
func TestEachEndOfAnAttemptCostsItsCalls(t *testing.T) {
	const text, retried = "the text", 3
	buffered := func(c *Config) {
		c.Database.AsyncWritesEnabled, c.Database.AsyncFlushInterval = true, 600*time.Millisecond
	}
	for name, end := range map[string]struct {
		config    func(*Config)
		answer    func([][]float32) [][]float32
		meanwhile func(*sendingServer) // the service has the text
		after     func(*sendingServer) // its vectors are saved
		node      map[string]any
		counted   string // instead of the text
		calls     int
		bare      bool // it has no vectors in the end
	}{
		"saved":                         {calls: 1},
		"saved, the store writes later": {config: buffered, calls: 1},
		"written, the store writes later": {config: buffered, counted: "another text", calls: 1, meanwhile: func(s *sendingServer) {
			require.NoError(s, s.run("last", "MATCH (n:Doc) SET n.content = 'another text'"))
		}},
		"no vector":            {answer: func([][]float32) [][]float32 { return nil }, calls: retried, bare: true},
		"an empty vector":      {answer: func(v [][]float32) [][]float32 { return make([][]float32, len(v)) }, calls: retried, bare: true},
		"fewer vectors":        {answer: func(v [][]float32) [][]float32 { return v[:1] }, node: map[string]any{"content": text + " | its end"}, calls: retried, bare: true},
		"a vector of zeros":    {answer: func(v [][]float32) [][]float32 { return [][]float32{make([]float32, 8)} }, calls: 1},
		"a vector of length 7": {answer: func(v [][]float32) [][]float32 { return [][]float32{v[0][:7]} }, calls: retried, bare: true},
		"written meanwhile, old": {calls: 1, meanwhile: func(s *sendingServer) {
			require.NoError(s, s.run("last", "MATCH (n:Doc) SET n.content = 'another one'"))
		}},
		"written meanwhile, new": {counted: "another text", calls: 1, meanwhile: func(s *sendingServer) {
			require.NoError(s, s.run("last", "MATCH (n:Doc) SET n.content = 'another text'"))
		}},
		"its label left out meanwhile": {calls: 1, meanwhile: func(s *sendingServer) { s.db.SetEmbeddingLabelPolicy("last", nil, []string{"Doc"}) }},
		"switched off and on meanwhile": {calls: 1, meanwhile: func(s *sendingServer) {
			require.NoError(s, s.switched("last", false))
			require.NoError(s, s.switched("last", true))
		}},
		"deleted meanwhile": {calls: 1, bare: true, meanwhile: func(s *sendingServer) { require.NoError(s, s.view("last").DeleteNode(s.Context(), "a")) }},
		"deleted and made anew": {calls: 2, meanwhile: func(s *sendingServer) { // two nodes
			require.NoError(s, s.view("last").DeleteNode(s.Context(), "a"))
			s.createSending("last", "a", text)
		}},
		"nothing to send": {node: map[string]any{"other": "not for the service"}, calls: 1, config: func(c *Config) {
			c.EmbeddingWorker.PropertiesInclude, c.EmbeddingWorker.IncludeLabels = []string{"content"}, false
		}},
		"cleared on purpose": {calls: 2, after: func(s *sendingServer) {
			cleared, err := s.db.ClearDatabaseEmbeddings("last", s.view("last"))
			require.NoError(s, err)
			require.Equal(s, 1, cleared)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			provider := func(e *recordingEmbedder) embed.Embedder { return &answeringEmbedder{e, end.answer} }
			s := openSendingServer(t, provider, false, func(c *Config) {
				if end.config != nil {
					end.config(c)
				}
			})
			queue := s.db.GetEmbedQueue()
			queue.config.MaxRetries = retried - 1
			queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 20*time.Millisecond, 20*time.Millisecond
			counted, node := text, end.node
			switch {
			case end.counted != "":
				counted = end.counted
			case node["other"] != nil:
				counted = "" // every text
			}
			if node == nil {
				node = map[string]any{"content": text}
			}
			var held *haltPoint
			if end.meanwhile != nil {
				held = s.halts[whenAnswering].arm(t, text, 0)
			}
			_, err := s.view("last").CreateNode(t.Context(), &storage.Node{ID: "a", Labels: []string{"Doc"}, Properties: node})
			require.NoError(t, err)
			queue.TriggerImmediate()
			if held != nil {
				held.await(t)
				end.meanwhile(s)
				held.goOn()
			}
			goesOn := func() {
				for range 8 {
					_, err := storage.RefreshPendingEmbeddings(t.Context(), storeOf(t, s.manager, "last"))
					require.NoError(t, err)
					queue.TriggerImmediate()
					time.Sleep(200 * time.Millisecond)
				}
			}
			goesOn()
			if end.after != nil {
				require.True(t, s.embedded("last", "a", false))
				end.after(s)
				goesOn()
			}
			require.Len(t, s.provider.pieces(counted), end.calls, "%q", s.provider.pieces(""))
			require.Equal(t, !end.bare, s.embedded("last", "a", false))
			require.Zero(t, s.db.PendingEmbeddingsCount())
		})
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

	// The creation wakes the queue, nothing else does: the worker looks once more after its
	// last node, and has gone to sleep by now.
	time.Sleep(500 * time.Millisecond)
	require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "imported"}))
	require.Eventually(t, func() bool { return s.embedded("imported", "a", false) }, 10*time.Second, time.Millisecond)
	require.Equal(t, 1, s.provider.sent("written before"))
}

// A restore brings a database back that was dropped. The queue looks for work when the
// store is there again, and once more when the catalog is.
func TestNodesOfARestoredDatabaseAreSent(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "again", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageShared}}))
	s.goesOn("before")
	awaitWakeUps(t, s.db.GetEmbedQueue())
	// The worker looks once more after its last node, and has gone to sleep by now.
	time.Sleep(500 * time.Millisecond)
	s.createSending("again", "a", "waits in the backup") // into the store, so nothing wakes the queue
	backup := filepath.Join(t.TempDir(), "backup")
	require.NoError(t, s.db.Backup(t.Context(), backup))
	require.NoError(t, s.manager.DropDatabase(t.Context(), "again"))
	require.NoError(t, s.manager.WithBackupCatalog(t.Context(), func(multidb.BackupCatalog) error {
		require.NoError(t, s.db.Restore(t.Context(), backup))
		s.goesOn("between")
		require.Zero(t, s.provider.sent("waits in the backup"), "there is no such database yet")
		return s.manager.ReloadAfterRestore(t.Context())
	}))
	require.Eventually(t, func() bool { return s.embedded("again", "a", false) }, 10*time.Second, time.Millisecond)
	require.Equal(t, 1, s.provider.sent("waits in the backup"))
}

// A failed node that is due has its turn, whatever is written all the time beside it. So
// have those that are written: before their text could leave, or while it is with the
// provider.
func TestDueRetryHasItsTurnBesideNodesWrittenAllTheTime(t *testing.T) {
	for _, moment := range []string{whenCut, whenAnswering} {
		for _, hot := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s/%d", moment, hot), func(t *testing.T) {
				s := openSendingServer(t, plainProvider, false)
				setEmbeddingPaused(t, s.db, true)
				queue := s.db.GetEmbedQueue()
				queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = 300*time.Millisecond, 300*time.Millisecond
				s.provider.refuse("failed before")
				var writing atomic.Bool
				writing.Store(true)
				turns := make([]atomic.Int32, hot)
				write := func(text string) {
					for i := range turns {
						id := string(rune('a' + i))
						if writing.Load() && strings.Contains(text, "hot "+id) {
							node := &storage.Node{ID: storage.NodeID(id), Labels: []string{"Doc"}, Properties: map[string]any{"content": fmt.Sprintf("hot %s, state %d.", id, turns[i].Add(1))}}
							if err := s.view("last").UpdateNode(context.Background(), storage.NodeUpdateRequest{After: node}); err != nil {
								t.Error(err)
							}
						}
					}
				}
				if moment == whenCut {
					s.provider.cutting = write
				} else {
					s.provider.guard.Lock()
					s.provider.answering = func(texts []string) error { write(strings.Join(texts, "\n")); return nil }
					s.provider.guard.Unlock()
				}
				s.createSending("last", "z", "failed before")
				setEmbeddingPaused(t, s.db, false)
				require.Eventually(t, func() bool { return queue.Stats().Failed > 0 && s.idle() }, 10*time.Second, time.Millisecond)
				for i := range hot {
					s.createSending("last", string(rune('a'+i)), fmt.Sprintf("hot %c, state 0.", 'a'+i))
				}
				queue.TriggerImmediate()
				had := func(times int32) func() bool {
					return func() bool {
						for i := range turns {
							if turns[i].Load() < times {
								return false
							}
						}
						return true
					}
				}
				require.Eventually(t, had(2), 10*time.Second, time.Millisecond, "a written node waits for ever")
				s.provider.refuse("")
				require.Eventually(t, func() bool { return s.embedded("last", "z", false) }, 10*time.Second, time.Millisecond, "the retry waits for ever")
				require.Eventually(t, had(turns[hot-1].Load()+2), 10*time.Second, time.Millisecond, "a written node waits for ever")
				writing.Store(false)
				require.Eventually(t, func() bool { return s.idle() && s.db.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
				for i := range hot {
					require.True(t, s.embedded("last", string(rune('a'+i)), false))
				}
			})
		}
	}
}

// The same without chance: the written node has waited once already when the failed one is
// due. A batch that takes only waiting nodes along gets the written one.
func TestDueRetryComesBeforeAWrittenNodeThatHasWaited(t *testing.T) {
	s := openSendingServer(t, plainProvider, false)
	queue := s.db.GetEmbedQueue()
	s.provider.refuse("failed before")
	s.createSending("last", "z", "failed before")
	queue.TriggerImmediate()
	require.Eventually(t, func() bool { return queue.Stats().Failed > 0 && s.idle() }, 10*time.Second, time.Millisecond)
	queue.SetShouldYield(func() bool { return true }) // the test takes the nodes, not the worker
	queue.awaitQuestions()
	s.createSending("last", "a", "written")

	queue.claimMu.Lock()
	defer queue.claimMu.Unlock()
	queue.applyNodeUpdatesLocked()
	queue.writtenMeanwhile = map[storage.NodeID]bool{"last:a": true}
	due := time.Now().Add(2 * time.Hour)
	for _, want := range []struct {
		waitingOnly bool
		next        storage.NodeID
	}{{false, "last:z"}, {true, "last:a"}} {
		next, _, err := queue.nextEmbeddingNodeID(due, want.waitingOnly)
		require.NoError(t, err)
		require.Equal(t, want.next, next)
	}
}

// What is with the provider counts as waiting, but not if its database is stopped or
// switched off meanwhile: no node of such a one does.
func TestWhatIsWithTheProviderCountsAsTheOthers(t *testing.T) {
	for _, what := range sendingChanges {
		if what.end == nil {
			continue // it can't be with the provider any more: see TestNoRequestAfterAChange
		}
		t.Run(what.name, func(t *testing.T) {
			s := openSendingServer(t, plainProvider, false)
			require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "data", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageShared}}))
			setEmbeddingPaused(t, s.db, true)
			s.createSending("data", "a", "with the provider")
			s.createSending("data", "b", "behind it")
			held := s.halts[whenAnswering].arm(t, "with the provider", 0)
			setEmbeddingPaused(t, s.db, false)
			held.await(t)
			require.Equal(t, 2, s.db.PendingEmbeddingsCount())
			require.NoError(t, what.begin(s, "data"))
			want := 0
			if what.name == "paused" {
				want = 2
			}
			require.Equal(t, want, s.db.PendingEmbeddingsCount())
			held.goOn()
			require.NoError(t, what.end(s, "data"))
			require.Eventually(t, func() bool { return s.db.PendingEmbeddingsCount() == 0 && s.idle() }, 10*time.Second, time.Millisecond)
			require.True(t, s.embedded("data", "a", false))
			require.True(t, s.embedded("data", "b", false))
			require.Equal(t, 1, s.provider.sent("with the provider"))
			require.Equal(t, 1, s.provider.sent("behind it"))
		})
	}
}
