package nornicdb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// recordingEmbedder notes the texts of every request, also of one it refuses. A text is
// cut at " | ". The hooks let a test act while a text is cut, and while a request is with
// the provider; an error of answering is the provider's answer.
type recordingEmbedder struct {
	*mockEmbedder
	guard     sync.Mutex
	requests  [][]string
	documents []map[string]any // the properties that came with a text
	fails     string           // a text that holds this is refused; "" refuses none
	cutting   func(text string)
	answering func(texts []string) error
}

func newRecordingEmbedder() *recordingEmbedder {
	return &recordingEmbedder{mockEmbedder: &mockEmbedder{dims: 8, model: "one"}}
}

func (e *recordingEmbedder) request(texts []string) error {
	e.guard.Lock()
	e.requests = append(e.requests, slices.Clone(texts))
	fails, answering := e.fails, e.answering
	e.guard.Unlock()
	if fails != "" && strings.Contains(strings.Join(texts, "\n"), fails) {
		return errors.New("refused")
	}
	if answering != nil {
		return answering(texts)
	}
	return nil
}

func (e *recordingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	if err := e.request(texts); err != nil {
		return nil, err
	}
	return e.mockEmbedder.EmbedBatch(ctx, texts)
}

func (e *recordingEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	if e.cutting != nil {
		e.cutting(text)
	}
	return strings.Split(text, " | "), nil
}

func (e *recordingEmbedder) refuse(text string) {
	e.guard.Lock()
	defer e.guard.Unlock()
	e.fails = text
}

// pieces are the texts sent that hold what, in their order.
func (e *recordingEmbedder) pieces(what string) (pieces []string) {
	e.guard.Lock()
	defer e.guard.Unlock()
	for _, texts := range e.requests {
		for _, text := range texts {
			if strings.Contains(text, what) {
				pieces = append(pieces, text)
			}
		}
	}
	return pieces
}

func (e *recordingEmbedder) sent(what string) int { return len(e.pieces(what)) }

// given are the values of a property that came with the documents, after the first ones.
func (e *recordingEmbedder) given(property string, after int) (values []any) {
	e.guard.Lock()
	defer e.guard.Unlock()
	for _, properties := range e.documents[after:] {
		values = append(values, properties[property])
	}
	return values
}

// recordingDocuments takes whole documents, recordingProperties their properties too.
type recordingDocuments struct{ *recordingEmbedder }

func (e recordingDocuments) EmbedDocumentBatchChunks(_ context.Context, texts []string, _, _ int) ([]*embed.DocumentChunkResult, error) {
	if err := e.request(texts); err != nil {
		return nil, err
	}
	results := make([]*embed.DocumentChunkResult, len(texts))
	for i, text := range texts {
		results[i] = &embed.DocumentChunkResult{Chunks: []string{text}, Embeddings: [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}}
	}
	return results, nil
}

type recordingProperties struct{ *recordingEmbedder }

func (e recordingProperties) UsesDocumentProperties() bool { return true }

func (e *recordingEmbedder) noteProperties(documents ...map[string]any) {
	e.guard.Lock()
	defer e.guard.Unlock()
	e.documents = append(e.documents, documents...)
}

func (e recordingProperties) EmbedDocumentPropertyChunks(ctx context.Context, text string, properties map[string]any, size, overlap int) (*embed.DocumentChunkResult, error) {
	e.noteProperties(properties)
	results, err := recordingDocuments(e).EmbedDocumentBatchChunks(ctx, []string{text}, size, overlap)
	if err != nil {
		return nil, err
	}
	return results[0], nil
}

type recordingPropertyBatches struct{ recordingProperties }

func (e recordingPropertyBatches) EmbedDocumentPropertyBatchChunks(ctx context.Context, texts []string, properties []map[string]any, size, overlap int) ([]*embed.DocumentChunkResult, error) {
	e.noteProperties(properties...)
	return recordingDocuments{e.recordingEmbedder}.EmbedDocumentBatchChunks(ctx, texts, size, overlap)
}

// halt holds what reaches it, once, until the test lets it go on.
type halt struct {
	point atomic.Pointer[haltPoint]
}

type haltPoint struct {
	what    string
	pass    atomic.Int32 // so often it goes through before
	reached chan struct{}
	proceed context.Context
	goOn    func()
}

func (h *halt) arm(t *testing.T, what string, pass int) *haltPoint {
	point := &haltPoint{what: what, reached: make(chan struct{})}
	point.proceed, point.goOn = context.WithCancel(context.Background())
	point.pass.Store(int32(pass))
	h.point.Store(point)
	t.Cleanup(func() {
		h.point.CompareAndSwap(point, nil)
		point.goOn()
	})
	return point
}

func (h *halt) at(what string) {
	point := h.point.Load()
	if point == nil || !strings.Contains(what, point.what) || point.pass.Add(-1) >= 0 || !h.point.CompareAndSwap(point, nil) {
		return
	}
	close(point.reached)
	<-point.proceed.Done()
}

func (p *haltPoint) await(t *testing.T) {
	t.Helper()
	select {
	case <-p.reached:
	case <-time.After(10 * time.Second):
		t.Fatal("the moment does not come")
	}
}

type permittingAuthority struct{}

func (permittingAuthority) RevalidateEmbeddingJob(context.Context, []*storage.Node) error { return nil }

// askedAuthority permits all, and tells which nodes it is asked for.
type askedAuthority struct{ asked func(ids string) }

func (a askedAuthority) RevalidateEmbeddingJob(_ context.Context, nodes []*storage.Node) error {
	ids := ""
	for _, node := range nodes {
		ids += string(node.ID) + " "
	}
	a.asked(ids)
	return nil
}

// The moments at which something can change between the claim of a node and its vector.
const (
	whenClaimed   = "claimed"          // the provider is looked up
	whenAsked     = "caller asked"     // the authority of the caller is checked
	whenCut       = "text cut"         // the provider cuts the text on this side
	whenBetween   = "between requests" // the first of two requests is with the provider
	whenOther     = "other document"   // the document before it in the same call is
	whenAnswering = "last request"     // the last one is
)

// sendingWays are the mechanisms by which the text of a claimed node, or of a relationship,
// is sent.
var sendingWays = []struct {
	name     string
	provider func(*recordingEmbedder) embed.Embedder
	resolved bool // a provider for each database, as a server has it
	batch    bool // several texts in one call
	split    bool // the first request with several texts is refused, so it is split
	requests int  // for one text
	pieces   int  // of one text
	moments  []string
}{
	{name: "single text", requests: 2, pieces: 4, moments: []string{whenAsked, whenCut, whenBetween, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return e }},
	{name: "cut texts in one batch", batch: true, requests: 1, pieces: 4, moments: []string{whenAsked, whenCut, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return embed.NewCachedEmbedder(e, 0) }},
	{name: "cut texts, resolved and traced", batch: true, resolved: true, requests: 1, pieces: 4, moments: []string{whenClaimed, whenAsked, whenCut, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder {
			return embed.NewCachedEmbedder(embed.NewTracedEmbedder(e), 0)
		}},
	{name: "documents", batch: true, requests: 1, pieces: 1, moments: []string{whenAsked, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return recordingDocuments{e} }},
	{name: "documents, resolved", batch: true, resolved: true, requests: 1, pieces: 1, moments: []string{whenClaimed, whenAsked, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return recordingDocuments{e} }},
	{name: "documents, split", batch: true, split: true, requests: 1, pieces: 1, moments: []string{whenBetween},
		provider: func(e *recordingEmbedder) embed.Embedder { return recordingDocuments{e} }},
	{name: "properties", requests: 1, pieces: 1, moments: []string{whenAsked, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return recordingProperties{e} }},
	{name: "properties, resolved", batch: true, resolved: true, requests: 1, pieces: 1, moments: []string{whenClaimed, whenAsked, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder {
			return recordingPropertyBatches{recordingProperties{e}}
		}},
	{name: "one by one, cached", batch: true, resolved: true, requests: 1, pieces: 1, moments: []string{whenClaimed, whenAsked, whenOther, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder {
			return embed.NewCachedEmbedder(recordingProperties{e}, 0)
		}},
	{name: "one by one, traced", batch: true, resolved: true, requests: 1, pieces: 1, moments: []string{whenClaimed, whenAsked, whenOther, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return embed.NewTracedEmbedder(recordingProperties{e}) }},
	{name: "one by one, cached and traced", batch: true, resolved: true, requests: 1, pieces: 1, moments: []string{whenClaimed, whenAsked, whenOther, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder {
			return embed.NewCachedEmbedder(embed.NewTracedEmbedder(recordingProperties{e}), 0)
		}},
	{name: relationshipWay, requests: 2, pieces: 4, moments: []string{whenCut, whenBetween, whenAnswering},
		provider: func(e *recordingEmbedder) embed.Embedder { return e }},
}

const relationshipWay = "relationship"

// sendingChanges are what can happen meanwhile, so that the text may not be sent. One that
// ends is followed by the vector. The others leave nothing in the queue.
var sendingChanges = []struct {
	name       string
	alone      bool // it concerns the one node, and the others of its request are sent
	nodesOnly  bool // relationships have no labels
	begin, end func(s *sendingServer, database string) error
}{
	{name: "paused",
		begin: func(s *sendingServer, _ string) error { return s.pause(true) },
		end:   func(s *sendingServer, _ string) error { return s.pause(false) }},
	{name: "switched off",
		begin: func(s *sendingServer, database string) error { return s.switched(database, false) },
		end:   func(s *sendingServer, database string) error { return s.switched(database, true) }},
	{name: "stopped",
		begin: func(s *sendingServer, database string) error { return s.status(database, "offline") },
		end:   func(s *sendingServer, database string) error { return s.status(database, "online") }},
	{name: "label given", alone: true, nodesOnly: true, begin: func(s *sendingServer, database string) error {
		return s.run(database, "MATCH (n:First) SET n:Secret")
	}},
	{name: "label excluded", alone: true, nodesOnly: true, begin: func(s *sendingServer, database string) error {
		s.db.SetEmbeddingLabelPolicy(database, nil, []string{"Secret", "First"})
		return nil
	}},
	{name: "deleted", alone: true, begin: func(s *sendingServer, database string) error {
		return s.run(database, "MATCH (n:First) DETACH DELETE n")
	}},
	{name: "dropped", begin: func(s *sendingServer, database string) error {
		return s.manager.DropDatabase(s.Context(), database)
	}},
}

// sendingStores: "buffered" is the shared store with write-behind, where the version of a
// node is another number until it is in the store.
var sendingStores = []string{"shared", "own", "buffered"}

// sendingServer is a database with the wiring of a server, whose provider records.
type sendingServer struct {
	*testing.T
	db       *DB
	manager  *multidb.DatabaseManager
	provider *recordingEmbedder
	halts    map[string]*halt
	split    atomic.Bool // refuse the next request with several texts
}

// wireServer gives a database the catalog as pkg/server does (server.New).
func wireServer(t *testing.T, db *DB) *multidb.DatabaseManager {
	t.Helper()
	config := multidb.DefaultConfig()
	config.DefaultDatabase = db.defaultDatabaseName()
	config.IsolatedStores = db.IsolatedStoreConfig()
	manager, err := multidb.NewDatabaseManager(t.Context(), db.GetBaseStorageForManager(), config)
	require.NoError(t, err)
	db.SetDatabaseStorageResolver(manager.GetStorage)
	db.SetEmbeddingStoreCatalog(manager)
	db.SetIsolatedStoresClose(manager.CloseIsolatedStores)
	return manager
}

func openSendingServer(t *testing.T, provider func(*recordingEmbedder) embed.Embedder, resolved bool, change ...func(*Config)) *sendingServer {
	s := &sendingServer{T: t, provider: newRecordingEmbedder(), halts: map[string]*halt{}}
	for _, moment := range []string{whenClaimed, whenAsked, whenCut, whenAnswering} {
		s.halts[moment] = &halt{}
	}
	s.halts[whenBetween], s.halts[whenOther] = s.halts[whenAnswering], s.halts[whenAnswering]
	s.provider.cutting = s.halts[whenCut].at
	s.provider.answering = func(texts []string) error {
		s.halts[whenAnswering].at(strings.Join(texts, "\n"))
		if len(texts) > 1 && s.split.CompareAndSwap(true, false) {
			return &embed.ProviderError{Provider: "test", StatusCode: 400, Body: "one of the texts is refused"}
		}
		return nil
	}
	s.db = openEmbeddingPauseDB(t, t.TempDir(), append(change, func(c *Config) { c.Memory.SearchRelationshipsEnabled = true })...)
	s.manager = wireServer(t, s.db)
	require.NoError(t, s.manager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: "last", Options: map[string]string{multidb.OptionStorageLayout: multidb.StorageShared}}))
	s.db.SetEmbeddingLabelPolicy("", nil, []string{"Secret"})
	queue := s.db.GetEmbedQueue()
	// A failed node would not be tried again while the test runs: whatever waits here is
	// woken by what it waits for.
	queue.config.ProviderRetryBackoff, queue.config.ProviderRetryBackoffMax = time.Hour, time.Hour
	queue.config.EmbedBatchSize = 2
	worker := provider(s.provider)
	require.True(t, s.db.SetEmbedder(worker))
	if resolved {
		queue.SetEmbedderResolver(func(id storage.NodeID) (embed.Embedder, error) {
			s.halts[whenClaimed].at(string(id))
			return worker, nil
		})
	}
	return s
}

func (s *sendingServer) view(database string) storage.Engine {
	view, err := s.manager.GetStorage(database)
	require.NoError(s, err)
	return view
}

func (s *sendingServer) run(database, statement string) error {
	view, err := s.manager.GetStorage(database)
	if err == nil {
		_, err = cypher.NewStorageExecutor(view).Execute(s.Context(), statement, nil)
	}
	return err
}

func (s *sendingServer) status(database, status string) error {
	return s.manager.SetDatabaseStatus(s.Context(), database, status)
}

func (s *sendingServer) pause(paused bool) error {
	_, err := s.db.SetEmbeddingPaused(s.Context(), paused)
	return err
}

func (s *sendingServer) switched(database string, on bool) error {
	s.db.SetDatabaseEmbeddingsEnabled(database, on)
	return nil
}

func (s *sendingServer) idle() bool { return s.db.GetEmbedQueue().Stats().InFlight == 0 }

// goesOn shows that the queue works: a node of another database is embedded.
func (s *sendingServer) goesOn(text string) {
	_, err := s.view("last").CreateNode(s.Context(), &storage.Node{ID: storage.NodeID(text), Labels: []string{"Doc"}, Properties: map[string]any{"content": text}})
	require.NoError(s, err)
	s.db.GetEmbedQueue().TriggerImmediate()
	require.Eventually(s, func() bool { return s.provider.sent(text) == 1 && s.idle() }, 10*time.Second, time.Millisecond, "the queue does not go on")
}

// embedded reports whether the first node or relationship of a database has its vectors.
func (s *sendingServer) embedded(database, id string, relationship bool) bool {
	if relationship {
		service, err := s.db.GetOrCreateSearchService(database, s.view(database))
		return err == nil && service.RelationshipEmbeddingCount() == 2
	}
	node, err := storeOf(s.T, s.manager, database).GetNode(s.Context(), storage.NodeID(database+":"+id))
	return err == nil && len(node.ChunkEmbeddings) > 0
}

func (s *sendingServer) keeps(id string) (what []string) {
	queue := s.db.GetEmbedQueue()
	queue.claimMu.Lock()
	defer queue.claimMu.Unlock()
	queue.applyNodeUpdatesLocked()
	queue.mu.Lock()
	defer queue.mu.Unlock()
	if queue.nodeRetries[storage.NodeID(id)] != nil {
		what = append(what, "a retry")
	}
	if queue.claimedNodes[id] != nil {
		what = append(what, "a claim")
	}
	if queue.callerJobs[id] != nil {
		what = append(what, "a caller")
	}
	return what
}

// change runs one case of TestNoRequestAfterAChange: two nodes, or two relationships, whose
// texts have two pieces each come to the moment together. Then the change happens, and what
// was held goes on.
func (s *sendingServer) change(way, moment, change, layout int, database string) {
	how, when, what := sendingWays[way], sendingWays[way].moments[moment], sendingChanges[change]
	relationship := how.name == relationshipWay
	storageLayout := multidb.StorageShared
	if sendingStores[layout] == "own" {
		storageLayout = multidb.StorageIsolated
	}
	require.NoError(s, s.manager.CreateDatabase(s.Context(), multidb.DatabaseCreateRequest{Name: database, Options: map[string]string{multidb.OptionStorageLayout: storageLayout}}))
	first, second := database+"-first", database+"-second"
	// Each piece holds its mark, so none passes unseen, whatever the cut.
	text := func(mark string) string {
		return fmt.Sprintf("%[1]s.1 | %[1]s.2 | %[1]s.3 | %[1]s.4", mark)
	}

	firstID, secondID := "a", "b" // the order in a call
	if when == whenOther {
		firstID, secondID = secondID, firstID
	}

	setEmbeddingPaused(s.T, s.db, true)
	if relationship {
		_, err := s.db.GetOrCreateSearchService(database, s.view(database))
		require.NoError(s, err)
		require.NoError(s, s.run(database, fmt.Sprintf("CREATE (:First {embedding_skipped: true})-[:CITES {content: '%s'}]->(:End {embedding_skipped: true}), (:Second {embedding_skipped: true})-[:CITES {content: '%s'}]->(:End {embedding_skipped: true})", text(first), text(second))))
	} else {
		nodes := []*storage.Node{
			{ID: storage.NodeID(firstID), Labels: []string{"First"}, Properties: map[string]any{"content": text(first)}},
			{ID: storage.NodeID(secondID), Labels: []string{"Second"}, Properties: map[string]any{"content": text(second)}},
		}
		if when == whenAsked {
			for _, node := range nodes {
				node.ChunkEmbeddings = [][]float32{{1, 0, 0, 0, 0, 0, 0, 0}}
				node.EmbedMeta = map[string]any{"has_embedding": true, "embedding_model": "one"}
			}
		}
		for _, node := range nodes {
			_, err := s.view(database).CreateNode(s.Context(), node)
			require.NoError(s, err)
		}
	}
	match, pass := first, 0
	switch when {
	case whenClaimed:
		match = database + ":a"
	case whenAsked:
		match, pass = database+":a", 1 // the regeneration itself asks first
	case whenOther:
		match = second
	case whenAnswering:
		pass = how.requests - 1
	}
	held := s.halts[when].arm(s.T, match, pass)
	if when == whenAsked {
		count, err := s.db.RegenerateDatabaseEmbeddingsForCaller(s.Context(), database, askedAuthority{s.halts[whenAsked].at})
		require.NoError(s, err)
		require.Equal(s, 2, count)
	}
	s.split.Store(how.split)
	defer s.split.Store(false)
	setEmbeddingPaused(s.T, s.db, false)
	held.await(s.T)

	before := s.provider.sent(first)
	switch when {
	case whenBetween:
		require.Equal(s, how.pieces/how.requests, before)
	case whenAnswering:
		require.Equal(s, how.pieces, before)
	default:
		require.Zero(s, before, "it is sent before that moment")
	}
	changed := make(chan error, 1)
	go func() { changed <- what.begin(s, database) }()
	if relationship && what.name == "dropped" {
		// It ends the search of the database, and waits for its work, so it is not answered
		// before that is let go: the text may not go on from the moment the search has ended.
		time.Sleep(200 * time.Millisecond)
		held.goOn()
	}
	select {
	case err := <-changed:
		require.NoError(s, err)
	case <-time.After(5 * time.Second):
		s.Fatal("the change waits for what is held")
	}
	if what.alone && how.batch {
		// No node can be claimed now, so the other one is sent by the call it is in.
		s.db.GetEmbedQueue().SetShouldYield(func() bool { return true })
		held.goOn()
		require.Eventually(s, func() bool { return s.provider.sent(second) > 0 && s.idle() }, 10*time.Second, time.Millisecond, "the other text went back too")
		s.db.GetEmbedQueue().SetShouldYield(nil)
	}
	held.goOn()
	if what.name == "paused" || relationship {
		require.Eventually(s, s.idle, 10*time.Second, time.Millisecond)
		time.Sleep(200 * time.Millisecond)
	} else {
		s.goesOn("beside " + database)
	}
	require.Equal(s, before, s.provider.sent(first), "%q was sent after the change", first)
	// Each piece is sent once, but for the batch that the provider refused.
	once := how.pieces
	if how.split {
		once *= 2
	}
	other := func() {
		require.Eventually(s, func() bool { return s.idle() && s.provider.sent(second) >= once }, 10*time.Second, time.Millisecond, "the other text of the request is held up")
		require.Len(s, s.provider.pieces(second), once, "the other text: %q", s.provider.pieces(second))
	}
	if what.alone {
		other()
	}

	if what.end == nil {
		require.Eventually(s, func() bool { return len(s.keeps(database+":"+firstID)) == 0 && s.db.PendingEmbeddingsCount() == 0 }, 5*time.Second, 10*time.Millisecond,
			"the queue keeps %v, %d wait", s.keeps(database+":"+firstID), s.db.PendingEmbeddingsCount())
		require.Equal(s, before, s.provider.sent(first))
		if what.alone {
			other()
		} else {
			require.LessOrEqual(s, s.provider.sent(second), once)
		}
		return
	}
	require.NoError(s, what.end(s, database))
	require.Eventually(s, func() bool { return s.embedded(database, firstID, relationship) }, 10*time.Second, 5*time.Millisecond, "no vector when it has ended")
	require.Eventually(s, func() bool { return s.idle() && s.db.PendingEmbeddingsCount() == 0 }, 10*time.Second, time.Millisecond)
	failures, err := s.db.EmbeddingFailures(s.Context(), 0)
	require.NoError(s, err)
	require.Empty(s, failures)
	want := once
	if when == whenBetween && !how.split {
		want += before // nothing keeps the vectors of half a text, so its pieces are sent again
	}
	require.Len(s, s.provider.pieces(first), want, "%q", s.provider.pieces(first))
	other()
}

// Every mechanism by which a text is sent, against everything that can happen meanwhile, at
// every moment between the claim and the vector. No request leaves with the text once the
// change has been answered, whatever was on its way. What waits is sent afterwards, for
// the same caller and once; the rest is gone from the queue. The other text of the same
// request is not held up. A request that was with the provider already counts: its answer
// is saved.
func TestNoRequestAfterAChange(t *testing.T) {
	count := 0
	for way, how := range sendingWays {
		for layout, stores := range sendingStores {
			t.Run(how.name+"/"+stores, func(t *testing.T) {
				var s *sendingServer
				for moment, when := range how.moments {
					for change, what := range sendingChanges {
						if what.nodesOnly && how.name == relationshipWay {
							continue // relationships have no labels
						}
						count++
						database := fmt.Sprintf("d%03d", count)
						if s == nil {
							s = openSendingServer(t, how.provider, how.resolved, func(c *Config) { c.Database.AsyncWritesEnabled = stores == "buffered" })
						}
						passed := t.Run(when+"/"+what.name, func(t *testing.T) {
							s.T = t
							s.change(way, moment, change, layout, database)
						})
						if !passed {
							s = nil // it can be left in any state
						}
					}
				}
			})
		}
	}
}
