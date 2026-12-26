package search

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// mustRead is what a reader of candidates or hits answered, and mustRank what a
// reranking of them did, where the test lets every read succeed.
func mustRead[T any](answer T, err error) T {
	if err != nil {
		panic(err)
	}
	return answer
}

func mustRank[T any](order []T, outcome rerankOutcome, err error) ([]T, rerankOutcome) {
	return mustRead(order, err), outcome
}

var errTestHitRead = errors.New("the store cannot be read")

// hitReads is a store that lists the reads of nodes and relationships a search
// makes, and lets one of them fail, or finds one entity gone.
type hitReads struct {
	*storage.NamespacedEngine
	single bool // it reads nodes one by one only

	mu     sync.Mutex
	armed  bool
	seen   []string
	fail   int    // the read that fails, from 1
	late   bool   // a selection returns its first node before it fails
	onFail func() // called before the read fails
	gone   string

	change   func() // called before the read changeAt, from 1
	changeAt int
}

func (r *hitReads) GetInnerEngine() storage.Engine { return r.NamespacedEngine }
func (*hitReads) PreservesEventView()              {}

func (r *hitReads) read(kind string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.armed {
		return nil
	}
	r.seen = append(r.seen, kind)
	if r.change != nil && len(r.seen) == r.changeAt {
		r.change()
	}
	if len(r.seen) != r.fail {
		return nil
	}
	if r.onFail != nil {
		r.onFail()
	}
	return errTestHitRead
}

func (r *hitReads) isGone(id string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.armed && r.gone == id
}

func readOne[ID ~string, T any](r *hitReads, kind string, id ID, read func() (T, error)) (T, error) {
	var none T
	if err := r.read(kind); err != nil {
		return none, err
	}
	if r.isGone(string(id)) {
		return none, storage.ErrNotFound
	}
	return read()
}

func (r *hitReads) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readOne(r, "node", id, func() (*storage.Node, error) { return r.NamespacedEngine.GetNode(ctx, id) })
}

func (r *hitReads) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return readOne(r, "body", id, func() (*storage.Node, error) { return r.NamespacedEngine.GetNodeWithoutEmbeddings(ctx, id) })
}

func (r *hitReads) GetNodeEmbeddingMeta(ctx context.Context, id storage.NodeID) (map[string]any, error) {
	return readOne(r, "metadata", id, func() (map[string]any, error) { return r.NamespacedEngine.GetNodeEmbeddingMeta(ctx, id) })
}

func (r *hitReads) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	return readOne(r, "relationship", id, func() (*storage.Edge, error) { return r.NamespacedEngine.GetEdge(ctx, id) })
}

func (r *hitReads) batch(kind string, read func() (map[storage.NodeID]*storage.Node, error)) (map[storage.NodeID]*storage.Node, error) {
	if err := r.read(kind); err != nil {
		return nil, err
	}
	nodes, err := read()
	for id := range nodes {
		if r.isGone(string(id)) {
			delete(nodes, id)
		}
	}
	return nodes, err
}

func (r *hitReads) BatchGetNodes(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	return r.batch("nodes", func() (map[storage.NodeID]*storage.Node, error) { return r.NamespacedEngine.BatchGetNodes(ctx, ids) })
}

func (r *hitReads) BatchGetNodesWithoutEmbeddingsSupported() bool { return !r.single }

func (r *hitReads) BatchGetNodesWithoutEmbeddings(ctx context.Context, ids []storage.NodeID) (map[storage.NodeID]*storage.Node, error) {
	if r.single {
		return nil, storage.ErrNotImplemented
	}
	return r.batch("bodies", func() (map[storage.NodeID]*storage.Node, error) {
		return r.NamespacedEngine.BatchGetNodesWithoutEmbeddings(ctx, ids)
	})
}

func (r *hitReads) ReadNodeSelection(ctx context.Context, selection storage.NodeSelection, visit func(int, *storage.Node) error) error {
	if r.single {
		return storage.ErrNotImplemented
	}
	failure := r.read("selection")
	if failure != nil && !r.late {
		return failure
	}
	return errors.Join(failure, r.NamespacedEngine.ReadNodeSelection(ctx, selection, func(position int, node *storage.Node) error {
		if r.isGone(string(selection.IDs[position])) {
			return nil
		}
		return errors.Join(visit(position, node), failure)
	}))
}

// kinds is the reads by kind with their number, as "body 2, selection 1".
func (r *hitReads) kinds() string {
	number := map[string]int{}
	for _, kind := range r.seen {
		number[kind]++
	}
	var kinds []string
	for kind, count := range number {
		kinds = append(kinds, fmt.Sprintf("%s %d", kind, count))
	}
	slices.Sort(kinds)
	return strings.Join(kinds, ", ")
}

const hitReadNodes = 4 // n0 to n3, and one relationship fewer, r0 to r2

// newHitReads is a store and its search. Every node has vectors chunks of a text.
func newHitReads(t *testing.T, single bool, vectors int) (*hitReads, *Service) {
	t.Helper()
	store := &hitReads{NamespacedEngine: storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "docs"), single: single}
	for index := range hitReadNodes {
		var chunks [][]float32
		for chunk := range max(vectors, 1) {
			chunks = append(chunks, []float32{1, float32(index) + float32(chunk)/10})
		}
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%d", index)), Labels: []string{"Article"},
			Properties: map[string]any{"text": "common", "title": "title", "group": fmt.Sprint(index % 2)}, ChunkEmbeddings: chunks})
		require.NoError(t, err)
	}
	for index := range hitReadNodes - 1 {
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("r%d", index)), Type: "CITES",
			StartNode: storage.NodeID(fmt.Sprintf("n%d", index)), EndNode: storage.NodeID(fmt.Sprintf("n%d", index+1)),
			Properties: map[string]any{"reason": "common", "position": []float32{1, float32(index)}}}))
	}
	service := NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetSearchResultCachePolicy(10, time.Minute)
	service.SetFulltextProperties([]string{"text"})
	service.SetRelationshipFulltextProperties([]string{"reason"})
	service.SetReranker(&windowRecordingReranker{})
	require.NoError(t, service.BuildIndexes(t.Context()))
	service.EnableRelationshipSearch(nil)
	service.StartRelationshipIndex()
	<-service.relationshipSearch().loaded.Done()
	return store, service
}

// hitReadUsers are a user with limited rights who may read everything, so the
// shared word index answers and every candidate is checked, and one who may read
// some properties only, who gets a word index of their own.
func hitReadUsers(t *testing.T) map[string]*auth.FineGrainedRequest {
	t.Helper()
	database := auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}
	node, edge := auth.FineGrainedScope{Kind: auth.FineGrainedNode}, auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}
	text, reason := node, edge
	text.Properties, reason.Properties = []string{"text", "title", "group"}, []string{"reason", "position"}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database", Action: "database.access", Scope: database},
			{ID: "nodes", Action: "graph.node.traverse", Scope: node},
			{ID: "edges", Action: "graph.relationship.traverse", Scope: edge},
			{ID: "node-properties", Action: "graph.node.property.read", Scope: node},
			{ID: "edge-properties", Action: "graph.relationship.property.read", Scope: edge},
			{ID: "node-vectors", Action: "graph.node.embedding.read", Scope: node},
			{ID: "edge-vectors", Action: "graph.relationship.embedding.read", Scope: edge},
			{ID: "node-text", Action: "graph.node.property.read", Scope: text},
			{ID: "edge-text", Action: "graph.relationship.property.read", Scope: reason},
		},
		Assignments: map[string][]string{
			"everything":      {"database", "nodes", "edges", "node-properties", "edge-properties", "node-vectors", "edge-vectors"},
			"some properties": {"database", "nodes", "edges", "node-text", "edge-text"},
		},
	})
	require.NoError(t, err)
	users := map[string]*auth.FineGrainedRequest{}
	for _, role := range []string{"everything", "some properties"} {
		users[role] = &auth.FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(string) string { return "docs-id" }, Fingerprint: role}
	}
	return users
}

// Every read of a candidate or a hit in this package, reached through the public
// searches. If it fails, the search ends with the cause: no hit is left out, no
// other search and no new scan answers, nothing is cached, and the same question
// reads again. If the search was cancelled, it returns the cancellation. If the
// node or relationship is gone, it is left out. reads names what a search reads,
// so a reader that is no longer reached is noticed.
func TestEveryReadOfAHitEndsTheSearchWhenItFails(t *testing.T) {
	type question func(context.Context, *Service) ([]string, error)
	type row struct {
		reads   string
		ask     question
		user    string         // its rights are not limited if empty
		single  bool           // the store reads nodes one by one
		vectors int            // each node has so many, 1 if 0
		prepare func(*Service) // before the search
		gone    string         // n0 if empty
		left    int            // the hits without the one that is gone, one fewer if 0
	}
	ids := func(response *SearchResponse, err error) ([]string, error) {
		if err != nil {
			if response != nil {
				return []string{"a response beside the error"}, err
			}
			return nil, err
		}
		found := []string{}
		for _, result := range response.Results {
			found = append(found, result.ID)
		}
		return found, nil
	}
	search := func(query string, embedding []float32, change func(*SearchOptions)) question {
		return func(ctx context.Context, service *Service) ([]string, error) {
			return ids(service.Search(ctx, query, embedding, hitReadOptions(func(o *SearchOptions) {
				if change != nil {
					change(o)
				}
			})))
		}
	}
	vectorHits := func(hits []VectorQueryHit, err error) ([]string, error) {
		var found []string
		for _, hit := range hits {
			found = append(found, hit.ID)
		}
		return found, err
	}
	admitAll := func(o *SearchOptions) {
		o.Where = func(context.Context, *storage.Node) (bool, error) { return true, nil }
	}
	grouped := func(o *SearchOptions) { o.Filters = map[string][]string{"group": {"0", "1"}} }
	relationships := func(o *SearchOptions) { o.Relationships = true }
	page := func(change func(*SearchOptions), hits HitNodeRead, embed EmbedQueryFunc) question {
		return func(ctx context.Context, service *Service) ([]string, error) {
			search := func(ctx context.Context, query string, embedding []float32, opts *SearchOptions) (*SearchResponse, error) {
				own := *opts
				own.HitNodes = hits
				return service.Search(ctx, query, embedding, &own)
			}
			page, err := service.SearchTextContinuation(ctx, "common", hitReadOptions(change), SearchContinuationRequest{Owner: "reader", N: 10}, nil, embed, search, ChunkedSearchErrorPolicy{})
			if err != nil {
				return nil, err
			}
			found := []string{}
			for _, result := range page.Results {
				found = append(found, result.ID)
			}
			return found, nil
		}
	}
	vector := []float32{1, 1}
	rows := map[string]row{}
	for name, one := range map[string]struct {
		query     string
		embedding []float32
		change    func(*SearchOptions)
		filtered  bool // by a property
	}{
		"keyword":                 {query: "common"},
		"one label":               {query: "common", change: func(o *SearchOptions) { o.Types = []string{"Article"} }},
		"property filter":         {query: "common", change: grouped, filtered: true},
		"vector":                  {embedding: vector},
		"hybrid":                  {query: "common", embedding: vector},
		"hybrid, property filter": {query: "common", embedding: vector, change: grouped, filtered: true},
	} {
		for form, hits := range map[string]HitNodeRead{"whole": HitNodeWhole, "named properties": HitNodeProperties, "number or score": HitNodeIdentity} {
			// The filter reads each candidate once and knows then that it is there.
			reads := map[HitNodeRead]string{HitNodeWhole: "bodies 1", HitNodeProperties: "selection 1", HitNodeIdentity: "selection 1"}[hits]
			if one.filtered && hits != HitNodeIdentity {
				reads = map[HitNodeRead]string{HitNodeWhole: "bodies 1, selection 1", HitNodeProperties: "selection 2"}[hits]
			}
			rows[name+", "+form] = row{reads: reads, ask: search(one.query, one.embedding, func(o *SearchOptions) {
				o.HitNodes, o.HitProperties = hits, []string{"title"}
				if one.change != nil {
					one.change(o)
				}
			})}
		}
	}
	for name, one := range map[string]row{
		"single reads":                  {reads: "body 4", single: true, ask: search("common", nil, nil)},
		"single reads, property filter": {reads: "body 8", single: true, ask: search("common", nil, grouped)},
		"where":                         {reads: "bodies 1", ask: search("common", nil, admitAll)},
		"hybrid, where":                 {reads: "bodies 1", ask: search("common", vector, admitAll)},
		"vector, where":                 {reads: "bodies 1", ask: search("", vector, admitAll)},
		"single reads, where":           {reads: "body 4", single: true, ask: search("common", nil, admitAll)},
		"hybrid, MMR":                   {reads: "bodies 1, node 4", ask: search("common", vector, func(o *SearchOptions) { o.MMREnabled, o.MMRLambda = true, 0.5 })},
		"hybrid, reranker":              {reads: "bodies 1, metadata 4", ask: search("common", vector, func(o *SearchOptions) { o.RerankEnabled = true })},
		"vector, matches":               {reads: "bodies 1, metadata 4", ask: search("", vector, func(o *SearchOptions) { o.SkipMatches = false })},

		"sees everything, keyword":   {reads: "bodies 2", user: "everything", ask: search("common", nil, nil)},
		"sees everything, one label": {reads: "bodies 2, selection 1", user: "everything", ask: search("common", nil, func(o *SearchOptions) { o.Types = []string{"Article"} })},
		"sees everything, vector":    {reads: "bodies 1, node 4", user: "everything", ask: search("", vector, nil)},
		// No public search asks for several vectors of one node, so this one asks the reader.
		"sees everything, many vectors a node": {reads: "nodes 1", user: "everything", vectors: 6, left: 18, ask: func(ctx context.Context, service *Service) ([]string, error) {
			ctx, _, err := service.withIndexedSearchScope(ctx)
			if err != nil {
				return nil, err
			}
			var entries []indexResult
			for index := range hitReadNodes {
				id := fmt.Sprintf("n%d", index)
				for chunk := range 6 {
					entries = append(entries, indexResult{ID: id, MatchID: nodeChunkVectorKey(id, chunk)})
				}
			}
			admitted, err := service.filterIndexedVectors(ctx, entries)
			var found []string
			for _, entry := range admitted {
				found = append(found, entry.ID)
			}
			return found, err
		}},
		"sees everything, hybrid":              {reads: "bodies 2, node 4", user: "everything", ask: search("common", vector, nil)},
		"sees everything, hybrid, reranker":    {reads: "bodies 2, node 4", user: "everything", ask: search("common", vector, func(o *SearchOptions) { o.RerankEnabled = true })},
		"sees some properties, keyword":        {reads: "bodies 1, nodes 1", user: "some properties", ask: search("common", nil, nil)},
		"sees some properties, unknown fields": {reads: "bodies 1, nodes 2", user: "some properties", ask: search("common", nil, nil), prepare: func(s *Service) { clear(s.fulltext().(*FulltextIndexV2).fieldDocuments) }},

		"candidates": {reads: "bodies 1", ask: func(ctx context.Context, service *Service) ([]string, error) {
			candidates, err := service.VectorSearchCandidates(ctx, vector, hitReadOptions(admitAll))
			var found []string
			for _, candidate := range candidates {
				found = append(found, candidate.ID)
			}
			return found, err
		}},
		"vector query, where": {reads: "bodies 1", ask: func(ctx context.Context, service *Service) ([]string, error) {
			options := &SearchOptions{}
			admitAll(options)
			return vectorHits(service.VectorQueryNodesWithOptions(ctx, vector, VectorQuerySpec{Limit: 10}, options))
		}},
		"exact vector query, where": {reads: "node 4", ask: func(ctx context.Context, service *Service) ([]string, error) {
			options := &SearchOptions{}
			admitAll(options)
			return vectorHits(service.VectorQueryNodesWithOptions(ctx, vector, VectorQuerySpec{Limit: 10, Exact: true}, options))
		}},
		"sees everything, vector query": {reads: "node 4", user: "everything", ask: func(ctx context.Context, service *Service) ([]string, error) {
			return vectorHits(service.VectorQueryNodes(ctx, vector, VectorQuerySpec{Limit: 10}))
		}},
		"sees everything, exact vector query": {reads: "node 4", user: "everything", ask: func(ctx context.Context, service *Service) ([]string, error) {
			return vectorHits(service.VectorQueryNodes(ctx, vector, VectorQuerySpec{Limit: 10, Exact: true}))
		}},
		"sees everything, relationship vector query": {reads: "node 6, relationship 3", user: "everything", gone: "r0", ask: func(ctx context.Context, service *Service) ([]string, error) {
			hits, err := service.VectorQueryRelationships(ctx, vector, RelationshipVectorQuerySpec{Property: "position", Limit: 10})
			var found []string
			for _, hit := range hits {
				found = append(found, hit.ID)
			}
			return found, err
		}},

		"relationships": {reads: "relationship 3", gone: "r0", ask: search("common", nil, relationships)},
		"relationships, where": {reads: "node 6, relationship 3", gone: "r0", ask: search("common", nil, func(o *SearchOptions) {
			o.Relationships = true
			o.RelationshipWhere = func(context.Context, *storage.Edge, *storage.Node, *storage.Node) (bool, error) { return true, nil }
		})},
		"relationships, where both ends exist": {reads: "node 6, relationship 3", left: 2, ask: search("common", nil, func(o *SearchOptions) {
			o.Relationships = true
			o.RelationshipWhere = func(_ context.Context, _ *storage.Edge, start, end *storage.Node) (bool, error) {
				return start != nil && end != nil, nil
			}
		})},
		"sees everything, relationships":      {reads: "node 6, relationship 3", user: "everything", gone: "r0", ask: search("common", nil, relationships)},
		"sees some properties, relationships": {reads: "node 12, relationship 6", user: "some properties", gone: "r0", ask: search("common", nil, relationships)},
		"sees some properties, relationships, unknown fields": {reads: "node 14, relationship 7", user: "some properties", gone: "r0", ask: search("common", nil, relationships), prepare: func(s *Service) {
			clear(s.relationshipSearch().fulltext.(*FulltextIndexV2).fieldDocuments)
		}},
		"nodes and relationships, reranker": {reads: "bodies 1, relationship 6, selection 1", ask: search("common", nil, func(o *SearchOptions) { o.Graph, o.RerankEnabled = true, true })},

		"page":                  {reads: "bodies 2", ask: page(nil, HitNodeWhole, nil)},
		"page of relationships": {reads: "relationship 6", gone: "r0", ask: page(relationships, HitNodeWhole, nil)},
		"page, reranker": {reads: "bodies 2, selection 1", ask: page(func(o *SearchOptions) { o.RerankEnabled = true }, HitNodeIdentity,
			func(context.Context, string) ([]float32, error) { return vector, nil })},
	} {
		rows[name] = one
	}
	users := hitReadUsers(t)
	for name, one := range rows {
		t.Run(name, func(t *testing.T) {
			if one.gone == "" {
				one.gone = "n0"
			}
			// ask asks in a new store, so no earlier read is remembered.
			ask := func(t *testing.T, change func(*hitReads, context.CancelFunc)) (found []string, err error, again func() []string, reads *hitReads) {
				store, service := newHitReads(t, one.single, one.vectors)
				if one.prepare != nil {
					one.prepare(service)
				}
				question := func(change func(*hitReads, context.CancelFunc)) ([]string, error) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					if one.user != "" {
						ctx = auth.WithFineGrainedRequest(ctx, users[one.user])
					}
					store.mu.Lock()
					store.armed, store.seen, store.fail, store.late, store.onFail, store.gone = true, nil, 0, false, nil, ""
					if change != nil {
						change(store, cancel)
					}
					store.mu.Unlock()
					defer func() {
						store.mu.Lock()
						store.armed = false
						store.mu.Unlock()
					}()
					return one.ask(ctx, service)
				}
				found, err = question(change)
				return found, err, func() []string {
					found, err := question(nil)
					require.NoError(t, err)
					return found
				}, store
			}
			complete, err, _, store := ask(t, nil)
			require.NoError(t, err)
			require.NotEmpty(t, complete)
			reads := store.seen
			require.Equal(t, one.reads, store.kinds())

			for nth := 1; nth <= len(reads); nth++ {
				for _, late := range []bool{false, true} {
					if late && !slices.Contains(reads, "selection") {
						continue
					}
					found, err, again, store := ask(t, func(r *hitReads, _ context.CancelFunc) { r.fail, r.late = nth, late })
					require.ErrorIs(t, err, errTestHitRead, "read %d of %v", nth, reads)
					require.True(t, IsHitReadError(err))
					require.Nil(t, found)
					require.Equal(t, complete, again(), "the same question afterwards")
					require.NotEmpty(t, store.seen, "it reads again")
				}
				if nth == 1 || nth == len(reads) {
					found, err, _, _ := ask(t, func(r *hitReads, cancel context.CancelFunc) { r.fail, r.onFail = nth, cancel })
					require.ErrorIs(t, err, context.Canceled)
					require.False(t, IsHitReadError(err))
					require.Nil(t, found)
				}
			}

			found, err, _, _ := ask(t, func(r *hitReads, _ context.CancelFunc) { r.gone = one.gone })
			require.NoError(t, err, "a node or relationship that is gone is no failure")
			if one.left == 0 {
				one.left = len(complete) - 1
			}
			require.Len(t, found, one.left)
			if one.left == len(complete)-1 {
				require.NotContains(t, found, one.gone)
			}
		})
	}
}

// A client with limited rights sees where a vector hit matched when it may read the
// vectors, and does not otherwise, although its hits are read without them.
func TestMatchedChunksFollowTheRightToTheVectors(t *testing.T) {
	users := hitReadUsers(t)
	for name, change := range map[string]func(*SearchOptions){
		"hits only": nil,
		"where": func(o *SearchOptions) {
			o.Where = func(context.Context, *storage.Node) (bool, error) { return true, nil }
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, service := newHitReads(t, false, 3)
			chunks := func(ctx context.Context) (chunks []int) {
				response, err := service.Search(ctx, "common", []float32{1, 1}, hitReadOptions(func(o *SearchOptions) {
					o.SkipMatches = false
					if change != nil {
						change(o)
					}
				}))
				require.NoError(t, err)
				require.Len(t, response.Results, hitReadNodes)
				for _, result := range response.Results {
					count := 0
					for _, match := range result.Matches {
						if match.Kind == SearchMatchChunk {
							count++
						}
					}
					chunks = append(chunks, count)
				}
				return chunks
			}
			unlimited := chunks(t.Context())
			require.NotContains(t, unlimited, 0)
			require.Equal(t, unlimited, chunks(auth.WithFineGrainedRequest(t.Context(), users["everything"])))
			require.Equal(t, []int{0, 0, 0, 0}, chunks(auth.WithFineGrainedRequest(t.Context(), users["some properties"])))
		})
	}
}
