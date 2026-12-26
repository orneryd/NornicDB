package search

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// hitReadSpy records how a search reads the nodes of its hits.
type hitReadSpy struct {
	*storage.NamespacedEngine
	mu         sync.Mutex // the branches of a hybrid search read at the same time
	whole      int
	selections []storage.NodeSelection
}

func (s *hitReadSpy) count(nodes int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.whole += nodes
}

func (s *hitReadSpy) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	s.count(1)
	return s.NamespacedEngine.GetNode(ctx, id)
}

func (s *hitReadSpy) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	s.count(1)
	return s.NamespacedEngine.GetNodeWithoutEmbeddings(ctx, id)
}

func (s *hitReadSpy) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	s.count(len(ids))
	return s.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

func (s *hitReadSpy) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	s.mu.Lock()
	s.selections = append(s.selections, selection)
	s.mu.Unlock()
	return s.NamespacedEngine.ReadNodeSelection(ctx, selection, visit)
}

func (s *hitReadSpy) reset() { s.whole, s.selections = 0, nil }

// newHitReadService is a word search over 40 nodes that share a word, half of
// them labelled Article. Many of them score the same.
func newHitReadService(t *testing.T) (*Service, *hitReadSpy) {
	t.Helper()
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	spy := &hitReadSpy{NamespacedEngine: storage.NewNamespacedEngine(engine, "docs")}
	service := NewService(spy, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetFulltextProperties([]string{"text"})
	for index := 0; index < 40; index++ {
		label, text := "Article", "common"
		if index%2 != 0 {
			label = "Note"
		}
		if index%5 == 0 {
			text = "common common other"
		}
		_, err := spy.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", index)), Labels: []string{label},
			Properties: map[string]any{"text": text, "title": fmt.Sprintf("title %d", index), "group": fmt.Sprint(index % 4)}})
		require.NoError(t, err)
	}
	require.NoError(t, service.BuildIndexes(t.Context()))
	spy.reset()
	return service, spy
}

func hitReadOptions(change func(*SearchOptions)) *SearchOptions {
	opts := DefaultSearchOptions()
	opts.Limit, opts.MinRRFScore, opts.SkipMatches = 100, 0, true
	if change != nil {
		change(opts)
	}
	return opts
}

func materialized(t *testing.T, response *SearchResponse) []*storage.Node {
	t.Helper()
	nodes, err := response.MaterializedNodes(t.Context(), "docs")
	require.NoError(t, err)
	return nodes
}

type rankedHit struct {
	id         storage.NodeID
	score, rrf float64
	vector     int
	keyword    int
}

func rankedHits(response *SearchResponse) []rankedHit {
	hits := make([]rankedHit, len(response.Results))
	for index, result := range response.Results {
		hits[index] = rankedHit{result.NodeID, result.Score, result.RRFScore, result.VectorRank, result.BM25Rank}
	}
	return hits
}

// A search reads of its hits' nodes what the caller uses, and finds, orders and
// scores them the same whatever that is.
func TestSearchReadsOnlyTheUsedPartOfItsHits(t *testing.T) {
	service, spy := newHitReadService(t)
	for name, search := range map[string]struct {
		embedding []float32
		change    func(*SearchOptions)
	}{
		"keyword":         {},
		"one label":       {change: func(o *SearchOptions) { o.Types = []string{"article"} }},
		"limit":           {change: func(o *SearchOptions) { o.Limit = 7 }},
		"property filter": {change: func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"1", "2"}} }},
		"hybrid":          {embedding: []float32{1, 0}},
	} {
		t.Run(name, func(t *testing.T) {
			run := func(read HitNodeRead, properties ...string) *SearchResponse {
				spy.reset()
				response, err := service.Search(t.Context(), "common", search.embedding, hitReadOptions(func(o *SearchOptions) {
					if search.change != nil {
						search.change(o)
					}
					o.HitNodes, o.HitProperties = read, properties
				}))
				require.NoError(t, err)
				return response
			}
			whole := run(HitNodeWhole)
			require.NotEmpty(t, whole.Results)
			require.Equal(t, len(whole.Results), spy.whole)

			identity := run(HitNodeIdentity)
			require.Equal(t, rankedHits(whole), rankedHits(identity))
			require.Zero(t, spy.whole, "no node is read for its ID and score")
			require.Equal(t, name != "property filter", spy.selections[len(spy.selections)-1].Presence, "a filter knows from its own read that they are there")
			for _, node := range materialized(t, identity) {
				require.Empty(t, node.Properties)
				require.Equal(t, "docs", node.RuntimeMetadata().Database)
			}

			part := run(HitNodeProperties, "title")
			require.Equal(t, rankedHits(whole), rankedHits(part))
			require.Zero(t, spy.whole)
			require.Equal(t, []string{"title"}, spy.selections[len(spy.selections)-1].Properties)
			wholeNodes := materialized(t, whole)
			for index, node := range materialized(t, part) {
				require.Equal(t, wholeNodes[index].ID, node.ID)
				require.Equal(t, wholeNodes[index].Labels, node.Labels)
				require.Equal(t, map[string]any{"title": wholeNodes[index].Properties["title"]}, node.Properties)
			}
		})
	}
	t.Run("matches need the whole node", func(t *testing.T) {
		spy.reset()
		response, err := service.Search(t.Context(), "common", nil, hitReadOptions(func(o *SearchOptions) { o.SkipMatches, o.HitNodes = false, HitNodeIdentity }))
		require.NoError(t, err)
		require.NotEmpty(t, response.Results[0].Matches)
		require.NotEmpty(t, response.Results[0].Properties)
		require.Empty(t, spy.selections)
	})
}

// Storage decides whether a hit still exists: a node deleted while the index
// still holds it is no hit, and it leaves the index.
func TestSearchIdentityHitsExistInStorage(t *testing.T) {
	for name, read := range map[string]HitNodeRead{"identity": HitNodeIdentity, "properties": HitNodeProperties} {
		t.Run(name, func(t *testing.T) {
			service, spy := newHitReadService(t)
			require.NoError(t, spy.DeleteNode(t.Context(), "n04"))
			_, indexed := service.fulltext().GetDocument("n04")
			require.True(t, indexed, "the index has not heard of the deletion")
			response, err := service.Search(t.Context(), "common", nil, hitReadOptions(func(o *SearchOptions) { o.HitNodes = read }))
			require.NoError(t, err)
			require.Len(t, response.Results, 39)
			for index, result := range response.Results {
				require.NotEqual(t, storage.NodeID("n04"), result.NodeID)
				require.Equal(t, index+1, result.BM25Rank)
			}
			_, indexed = service.fulltext().GetDocument("n04")
			require.False(t, indexed)
		})
	}
}

// What the result cache keeps for one kind of read never answers another, and
// a caller that changes its nodes does not change the cached ones.
func TestSearchCacheKeepsHitReadsApart(t *testing.T) {
	service, spy := newHitReadService(t)
	search := func(read HitNodeRead, properties ...string) *SearchResponse {
		response, err := service.Search(t.Context(), "common", nil, hitReadOptions(func(o *SearchOptions) { o.HitNodes, o.HitProperties = read, properties }))
		require.NoError(t, err)
		return response
	}
	require.Empty(t, search(HitNodeIdentity).Results[0].Properties)
	require.Len(t, search(HitNodeProperties, "title").Results[0].Properties, 1)
	require.Len(t, search(HitNodeProperties, "title", "group").Results[0].Properties, 2)
	require.Len(t, search(HitNodeWhole).Results[0].Properties, 3)

	spy.reset()
	for _, attempt := range []string{"first", "again"} {
		nodes := materialized(t, search(HitNodeProperties, "title"))
		require.NotEqual(t, "changed", nodes[0].Properties["title"], attempt)
		nodes[0].Properties["title"] = "changed"
	}
	require.Empty(t, spy.selections, "both came from the cache")
}

// A types filter asks a node's labels by the text of its ID once. Afterwards the
// number beside the index entry decides, whatever word is searched.
func TestTypesFilterReadsLabelsOncePerEntry(t *testing.T) {
	service, _ := newHitReadService(t)
	ids := func(query string, types ...string) []string {
		var found []string
		for _, result := range service.searchTypes(service.fulltext().(*FulltextIndexV2), query, 100, types) {
			require.True(t, result.typed)
			found = append(found, result.ID)
		}
		return found
	}
	first := ids("common", "Article")
	require.Len(t, first, 20)
	labels := service.nodeLabels
	service.nodeLabels = nil // a lookup by ID would now find no node
	require.Equal(t, first, ids("common", "ARTICLE"))
	require.Len(t, ids("other", "Article"), 4)
	require.Len(t, ids("common", "Note", "Article"), 40)
	require.Empty(t, ids("common", "Missing"))
	service.nodeLabels = labels
	require.Len(t, service.documentKinds.kinds, 2, "one number for each kind of node, not for each node")
}

// The filter follows every change of a node's labels, type and index entry, and
// decides as the metadata lookup does.
func TestTypesFilterFollowsTheNodes(t *testing.T) {
	service, spy := newHitReadService(t)
	ctx := t.Context()
	random := rand.New(rand.NewSource(7))
	index := service.fulltext().(*FulltextIndexV2)
	check := func(step string) {
		t.Helper()
		for _, types := range [][]string{{"Article"}, {"note"}, {"Draft", "Article"}, {"special"}} {
			var want []indexResult
			service.indexMu.RLock()
			want = index.SearchAllowed("common", 100, service.indexedTypeAdmitter(types))
			service.indexMu.RUnlock()
			got := service.searchTypes(index, "common", 100, types)
			require.Len(t, got, len(want), "%s %v", step, types)
			for position := range want {
				require.Equal(t, want[position].ID, got[position].ID, "%s %v", step, types)
				require.Equal(t, want[position].Score, got[position].Score, "%s %v", step, types)
			}
		}
	}
	check("built")
	for step := 0; step < 60; step++ {
		id := storage.NodeID(fmt.Sprintf("n%02d", random.Intn(45)))
		node, err := spy.GetNode(ctx, id)
		if err != nil {
			node = &storage.Node{ID: id, Properties: map[string]any{"text": "common again"}}
		}
		node.Labels = []string{[]string{"Article", "Note", "Draft"}[random.Intn(3)]}
		delete(node.Properties, "type")
		if random.Intn(3) == 0 {
			node.Properties["type"] = "Special"
		}
		if random.Intn(4) == 0 {
			node.Properties["text"] = fmt.Sprintf("common %d", step)
		}
		require.NoError(t, service.IndexNode(node))
		if random.Intn(6) == 0 {
			require.NoError(t, service.RemoveNode(id))
		}
		check(fmt.Sprintf("step %d %s", step, id))
	}
	index.Clear()
	require.NoError(t, service.IndexNode(&storage.Node{ID: "n00", Labels: []string{"Note"}, Properties: map[string]any{"text": "common"}}))
	check("index cleared and slots given again")
}

func TestTypesFilterWhileNodesChange(t *testing.T) {
	service, _ := newHitReadService(t)
	index := service.fulltext().(*FulltextIndexV2)
	var writers sync.WaitGroup
	for writer := 0; writer < 2; writer++ {
		writers.Go(func() {
			for round := 0; round < 200; round++ {
				node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("w%d-%d", writer, round%20)), Labels: []string{"Moving"}, Properties: map[string]any{"text": "common"}}
				if round%2 == 0 {
					node.Labels = []string{"Resting"}
				}
				if err := service.IndexNode(node); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for round := 0; round < 200; round++ {
		if found := service.searchTypes(index, "common", 1000, []string{"Article"}); len(found) != 20 {
			t.Fatalf("round %d: %d Article hits", round, len(found))
		}
	}
	writers.Wait()
	moving, resting := service.searchTypes(index, "common", 1000, []string{"Moving"}), service.searchTypes(index, "common", 1000, []string{"Resting"})
	require.Equal(t, 40, len(moving)+len(resting))
}

// Kinds that no node has any more do not pile up.
func TestTypesFilterGivesUpUnusedKinds(t *testing.T) {
	service, _ := newHitReadService(t)
	index := service.fulltext().(*FulltextIndexV2)
	for round := 0; round < 5000; round++ {
		require.NoError(t, service.IndexNode(&storage.Node{ID: "n00", Labels: []string{"Article"}, Properties: map[string]any{"text": "common", "type": fmt.Sprint(round)}}))
		require.Len(t, service.searchTypes(index, "common", 100, []string{fmt.Sprint(round)}), 1)
	}
	require.Less(t, len(service.documentKinds.kinds), 2000)
}

// Storage is asked once whether a hit exists, and again when the node was
// written. What the index holds of it does not matter.
func TestSearchAsksStorageAgainOnlyForWrittenHits(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")
	service := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	create := func(id storage.NodeID) {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"Article"}, Properties: map[string]any{"text": "common"}})
		require.NoError(t, err)
	}
	for index := 0; index < 30; index++ {
		create(storage.NodeID(fmt.Sprintf("n%02d", index)))
	}
	require.NoError(t, service.BuildIndexes(t.Context()))
	word := 0
	hits := func() int {
		word++ // another unknown word each time, so the result cache answers nothing
		response, err := service.Search(t.Context(), fmt.Sprintf("common z%d", word), nil, hitReadOptions(func(o *SearchOptions) { o.HitNodes = HitNodeIdentity }))
		require.NoError(t, err)
		return len(response.Results)
	}
	require.Equal(t, 30, hits())
	presence := service.hitPresence.presence
	require.NotNil(t, presence)
	require.Equal(t, 30, hits())

	require.NoError(t, engine.DeleteNode(t.Context(), "n03"))
	require.Equal(t, 29, hits(), "deleted, and still in the index")
	create("n03")
	require.NoError(t, service.RefreshNode(t.Context(), "n03"))
	require.Equal(t, 30, hits(), "created again under another slot")
	require.Same(t, presence, service.hitPresence.presence)

	service.fulltext().Clear()
	for index := 29; index >= 0; index-- {
		require.NoError(t, service.RefreshNode(t.Context(), storage.NodeID(fmt.Sprintf("n%02d", index))))
	}
	require.NoError(t, engine.DeleteNode(t.Context(), "n00"))
	require.Equal(t, 29, hits(), "slots given anew start a new memory")
	require.NotSame(t, presence, service.hitPresence.presence)
}

// A decay policy hides the same hits and properties whatever is read of them,
// also those storage was seen to hold before the policy applied.
func TestSearchHitReadsFollowTheDecayPolicy(t *testing.T) {
	badger, engine, service := policySearchFixture(t)
	created := time.Now().Add(-20 * 365 * 24 * time.Hour)
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: "decayed", Labels: []string{"Doc"}, Properties: map[string]any{"public": "needle"}, CreatedAt: created, UpdatedAt: created})
	require.NoError(t, err)
	require.NoError(t, service.RefreshNode(t.Context(), "decayed"))
	search := func(read HitNodeRead) []SearchResult {
		response, err := service.Search(t.Context(), "needle", nil, hitReadOptions(func(o *SearchOptions) {
			o.HitNodes, o.HitProperties = read, []string{"public", "body"}
		}))
		require.NoError(t, err)
		return response.Results
	}
	reads := []HitNodeRead{HitNodeWhole, HitNodeProperties, HitNodeIdentity}
	for _, read := range reads {
		require.Len(t, search(read), 3, "read %d without a policy", read)
	}
	badger.SetDecayEnabled(true)
	for _, read := range reads {
		results := search(read)
		require.Len(t, results, 2, "read %d", read)
		for _, result := range results {
			require.NotEqual(t, storage.NodeID("decayed"), result.NodeID)
			require.NotContains(t, result.Properties, "body")
			if read != HitNodeIdentity {
				require.Equal(t, "needle visible", result.Properties["public"])
			}
		}
	}
}

// cancelingReads cancels a search at its first read of a hit's node.
type cancelingReads struct {
	*storage.NamespacedEngine
	cancel func()
}

func (c *cancelingReads) canceled() {
	if c.cancel != nil {
		c.cancel()
	}
}

func (c *cancelingReads) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	c.canceled()
	return c.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
}

func (c *cancelingReads) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	return c.NamespacedEngine.ReadNodeSelection(ctx, selection, func(position int, node *storage.Node) error {
		c.canceled()
		return visit(position, node)
	})
}

// A search cancelled while it reads its hits is an error, not an answer with
// fewer hits: nothing of it is cached, and no hit is taken for a node that is
// gone. That holds whether the hits were seen before or not.
func TestCanceledSearchIsNoAnswer(t *testing.T) {
	engine := &cancelingReads{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs")}
	const stored = 700
	for index := range stored {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%03d", index)), Labels: []string{"Article"},
			Properties: map[string]any{"text": "common", "title": "title", "group": fmt.Sprint(index % 4)}, ChunkEmbeddings: [][]float32{{1, float32(index)}}})
		require.NoError(t, err)
	}
	services := make([]*Service, 2)
	for index := range services {
		services[index] = NewService(engine, 2, nil)
		t.Cleanup(func() { require.NoError(t, services[index].Close()) })
		services[index].SetFulltextProperties([]string{"text"})
		require.NoError(t, services[index].BuildIndexes(t.Context()))
	}
	service, reference := services[0], services[1]
	word := 0
	for name, search := range map[string]struct {
		query     string
		embedding []float32
		change    func(*SearchOptions)
	}{
		"keyword":         {query: "common"},
		"one label":       {query: "common", change: func(o *SearchOptions) { o.Types = []string{"Article"} }},
		"property filter": {query: "common", change: func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"0", "1", "2", "3"}} }},
		"hybrid":          {query: "common", embedding: []float32{1, 1}},
		"vector":          {embedding: []float32{1, 1}},
	} {
		for _, read := range []HitNodeRead{HitNodeWhole, HitNodeProperties, HitNodeIdentity} {
			t.Run(fmt.Sprintf("%s/%d", name, read), func(t *testing.T) {
				options := hitReadOptions(func(o *SearchOptions) {
					o.Limit, o.HitNodes, o.HitProperties = stored, read, []string{"title"}
					if search.change != nil {
						search.change(o)
					}
				})
				complete, err := reference.Search(t.Context(), search.query, search.embedding, options)
				require.NoError(t, err)
				require.NotEmpty(t, complete.Results)
				for _, seen := range []string{"not seen before", "seen before"} {
					question := search.query
					if question != "" {
						word++ // a question of its own, so the result cache answers nothing
						question = fmt.Sprintf("%s z%d", question, word)
					}
					service.resultCache.Invalidate()
					ctx, cancel := context.WithCancel(t.Context())
					engine.cancel = cancel
					response, err := service.Search(ctx, question, search.embedding, options)
					engine.cancel = nil
					require.ErrorIs(t, err, context.Canceled, seen)
					require.NotErrorIs(t, err, errHitRead, seen)
					require.Nil(t, response, seen)
					response, err = service.Search(t.Context(), question, search.embedding, options)
					require.NoError(t, err)
					require.Len(t, response.Results, len(complete.Results), "%s: the next search is complete", seen)
					canceled, stop := context.WithCancel(t.Context())
					stop()
					_, err = response.MaterializedNodes(canceled, "docs")
					require.ErrorIs(t, err, context.Canceled)
				}
			})
		}
	}
}

// The rows of a fulltext procedure are not cut short by a cancellation either.
func TestCanceledFulltextRowsAreNoRows(t *testing.T) {
	rows := make([]FulltextRow, 300)
	nodes, err := RowIdentities(t.Context(), "docs", rows)
	require.NoError(t, err)
	require.Len(t, nodes, len(rows))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	nodes, err = RowIdentities(canceled, "docs", rows)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, nodes)
	nodes, err = FulltextDocuments{}.RowNodes(canceled, rows, []string{"title"}, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, nodes)
}

// The profile counts the nodes storage returned for a search's hits: every
// visible hit whose node is read, none that is only remembered, and nothing for
// a node that is gone, whether its deletion is still buffered or stored.
func TestHitReadsAreCountedInTheProfile(t *testing.T) {
	const stored = 5
	for name, read := range map[string]struct {
		hits HitNodeRead
		// rows are those of a first search, of the next one, and of one after a
		// node was written or deleted.
		first, again, written, deleted int64
	}{
		"whole":      {HitNodeWhole, stored, stored, stored, stored - 1},
		"properties": {HitNodeProperties, stored, stored, stored, stored - 1},
		"identity":   {HitNodeIdentity, stored, 0, 1, 0},
	} {
		for _, flushed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/flushed %v", name, flushed), func(t *testing.T) {
				for state, rows := range map[string]int64{"unknown": read.first, "known": read.again, "written": read.written, "deleted": read.deleted} {
					badger, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: true, WriteBehindInterval: time.Hour}))
					require.NoError(t, err)
					engine := storage.NewNamespacedEngine(badger, "docs")
					for index := range stored {
						_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", index)), Labels: []string{"Article"}, Properties: map[string]any{"text": "common", "title": "title"}})
						require.NoError(t, err)
					}
					require.NoError(t, badger.FlushWriteBehind(context.Background()))
					service := NewService(engine, 2, nil)
					t.Cleanup(func() { require.NoError(t, service.Close()) })
					require.NoError(t, service.BuildIndexes(t.Context()))
					word := 0
					search := func() (int, int64, int64) {
						word++ // another unknown word each time, so the result cache answers nothing
						observer := &fixtureowner.QueryReadObserver{}
						response, err := service.Search(queryprofile.WithObserver(t.Context(), observer), fmt.Sprintf("common z%d", word), nil,
							hitReadOptions(func(o *SearchOptions) { o.HitNodes, o.HitProperties = read.hits, []string{"title"} }))
						require.NoError(t, err)
						rows, requests, recorded := observer.Reads(queryprofile.KindNodeBatchByIDSeek, "")
						require.True(t, recorded)
						return len(response.Results), rows, requests
					}
					results := stored
					if state != "unknown" {
						search()
					}
					switch state {
					case "written":
						node, err := engine.GetNode(t.Context(), "n1")
						require.NoError(t, err)
						node.Properties["title"] = "changed"
						require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
					case "deleted":
						require.NoError(t, engine.DeleteNode(t.Context(), "n1"))
						results--
					}
					if flushed {
						require.NoError(t, badger.FlushWriteBehind(context.Background()))
					}
					found, counted, requests := search()
					require.Equal(t, results, found, state)
					require.Equal(t, rows, counted, state)
					require.Equal(t, int64(1), requests, state)
				}
			})
		}
	}
}
