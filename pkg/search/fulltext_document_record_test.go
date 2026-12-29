package search

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestPartWordsKeepNumbersAndCounts(t *testing.T) {
	for _, highest := range []uint32{0, 1, 255, 256, 65535, 65536, 1<<24 - 1, 1 << 24, math.MaxUint32} {
		for _, times := range []int{1, 255, 256, 65535, 70000} {
			var numbers []uint32
			for _, number := range []uint32{0, 1, 200, 60000, 70000, 1 << 25} {
				if number < highest {
					numbers = append(numbers, number)
				}
			}
			before := len(numbers)
			for range times {
				numbers = append(numbers, highest)
			}
			packed := packPartWords(numbers)
			var got []uint32
			for number, count := range packed.each {
				want := 1
				if number == highest {
					want = min(times, 65535)
				}
				require.EqualValues(t, want, count)
				require.Equal(t, count, packed.count(number))
				got = append(got, number)
			}
			require.Equal(t, append(slices.Clone(numbers[:before]), highest), got)
			require.Zero(t, packed.count(2))
			require.Zero(t, partWords("").count(highest))
		}
	}
}

// What analyzeParts relies on: the words on both sides of a space are the same with
// and without the other side, for every character there is and for broken ones.
func TestPartsHaveTheWordsOfTheirDocument(t *testing.T) {
	analyzer := DefaultTextAnalyzer()
	check := func(part string) {
		left, right := "a"+part, part+"b"
		want := append(analyzer.Analyze(left), analyzer.Analyze(right)...)
		if got := analyzer.Analyze(left + " " + right); !slices.Equal(want, got) {
			t.Fatalf("%q: parts %q, document %q", part, want, got)
		}
	}
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if utf8.ValidRune(r) {
			check(string(r))
		}
	}
	for _, part := range []string{"\xff", "\xe2\x82", "\xf0\x9f\x98", "\u0308\u0323", "e\u0301", "\u1100\u1161\u11a8", "\u0345\u0301", "\u200d", "ﬁ", "½", "İ"} {
		check(part)
	}
}

// partReaders are users who may read all, only the property public, and only draft.
func partReaders(t *testing.T) map[string]*auth.FineGrainedRequest {
	t.Helper()
	database := auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}
	node, edge := auth.FineGrainedScope{Kind: auth.FineGrainedNode}, auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}
	catalog := auth.FineGrainedCatalog{Definitions: []auth.FineGrainedEntitlement{
		{ID: "database", Action: "database.access", Scope: database},
		{ID: "nodes", Action: "graph.node.traverse", Scope: node},
		{ID: "edges", Action: "graph.relationship.traverse", Scope: edge},
		{ID: "node-all", Action: "graph.node.property.read", Scope: node},
		{ID: "edge-all", Action: "graph.relationship.property.read", Scope: edge},
	}, Assignments: map[string][]string{"all": {"database", "nodes", "edges", "node-all", "edge-all"}}}
	for _, property := range []string{"public", "draft"} {
		node.Properties, edge.Properties = []string{property}, []string{property}
		catalog.Definitions = append(catalog.Definitions,
			auth.FineGrainedEntitlement{ID: "node-" + property, Action: "graph.node.property.read", Scope: node},
			auth.FineGrainedEntitlement{ID: "edge-" + property, Action: "graph.relationship.property.read", Scope: edge})
		catalog.Assignments[property] = []string{"database", "nodes", "edges", "node-" + property, "edge-" + property}
	}
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), catalog)
	require.NoError(t, err)
	readers := map[string]*auth.FineGrainedRequest{}
	for role := range catalog.Assignments {
		readers[role] = &auth.FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(string) string { return "id" }, Fingerprint: role}
	}
	return readers
}

func partService(t *testing.T, engine storage.Engine) *Service {
	s := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetIndexFlags(true, false)
	s.SetFulltextProperties([]string{"public", "draft"})
	require.NoError(t, s.BuildIndexes(t.Context()))
	s.EnableRelationshipSearch(nil)
	s.StartRelationshipIndex()
	<-s.relationshipSearch().loaded.Done()
	return s
}

// partHits are the hits and exact scores of query for each reader, over nodes and
// over relationships.
func partHits(t *testing.T, s *Service, query string, readers map[string]*auth.FineGrainedRequest) map[string]string {
	t.Helper()
	hits := map[string]string{}
	ask := func(name string, reader *auth.FineGrainedRequest) {
		ctx := t.Context()
		if reader != nil {
			ctx = auth.WithFineGrainedRequest(ctx, reader)
		}
		nodes, err := s.Search(ctx, query, nil, &SearchOptions{Limit: 50})
		require.NoError(t, err)
		edges, err := s.SearchRelationships(ctx, query, nil, &SearchOptions{Limit: 50, Relationships: true})
		require.NoError(t, err)
		for _, hit := range nodes.Results {
			hits[name] += fmt.Sprintf("%s %x|", hit.ID, hit.Score)
		}
		for _, hit := range edges.Results {
			hits[name] += fmt.Sprintf("%s %x|", hit.ID, hit.Score)
		}
	}
	ask("no rights asked", nil)
	for name, reader := range readers {
		ask(name, reader)
	}
	return hits
}

// Nodes and relationships are written, their words move from one property to the
// other, and they are removed. After each change every reader gets the hits, scores
// and order of an index that is built from the store, which never read the old text.
func TestRandomPartChangesEqualANewIndex(t *testing.T) {
	words := []string{"alpha", "beta", "gamma", "Größe", "мир", "東京", "delta", "rare"}
	readers := partReaders(t)
	for seed := range int64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			random := rand.New(rand.NewSource(seed))
			engine := newNamespacedMemoryEngine(t)
			for _, id := range []storage.NodeID{"from", "to"} {
				_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id})
				require.NoError(t, err)
			}
			live := partService(t, engine)
			var kept [8][]string // the words of an entity; its first cut[i] are public
			var cut [8]int
			for step := range 60 {
				i := random.Intn(len(kept))
				created := kept[i] == nil
				switch action := random.Intn(5); {
				case action == 0 && !created:
					kept[i] = nil
				case action <= 2 && !created: // the text stays, a word changes its property
					cut[i] = random.Intn(len(kept[i]) + 1)
				default:
					kept[i] = make([]string, 1+random.Intn(8))
					if random.Intn(3) == 0 {
						kept[i] = make([]string, 300)
					}
					for k := range kept[i] {
						kept[i][k] = words[random.Intn(len(words))]
					}
					cut[i] = random.Intn(len(kept[i]) + 1)
				}
				node, edge := storage.NodeID(fmt.Sprint("n", i)), storage.EdgeID(fmt.Sprint("r", i))
				if kept[i] == nil {
					require.NoError(t, engine.DeleteEdge(t.Context(), edge))
					live.RemoveRelationship(edge)
					require.NoError(t, engine.DeleteNode(t.Context(), node))
					require.NoError(t, live.RemoveNode(node))
				} else {
					properties := func() map[string]any {
						return map[string]any{"public": joinWords(kept[i][:cut[i]]), "draft": joinWords(kept[i][cut[i]:])}
					}
					n := &storage.Node{ID: node, Properties: properties()}
					r := &storage.Edge{ID: edge, Type: "T", StartNode: "from", EndNode: "to", Properties: properties()}
					if created {
						_, err := engine.CreateNode(t.Context(), n)
						require.NoError(t, err)
						require.NoError(t, engine.CreateEdge(t.Context(), r))
					} else {
						require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
						require.NoError(t, engine.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: r}))
					}
					require.NoError(t, live.IndexNode(n))
					live.IndexRelationship(r)
				}
				if step%4 != 3 {
					continue
				}
				fresh := partService(t, engine)
				for _, query := range append(words, "alpha rare мир") {
					require.Equal(t, partHits(t, fresh, query, readers), partHits(t, live, query, readers), "step %d, %s", step, query)
				}
				for _, pair := range [][2]bm25Index{{fresh.fulltext(), live.fulltext()}, {fresh.relationshipSearch().fulltext, live.relationshipSearch().fulltext}} {
					want, got := pair[0].(*FulltextIndexV2), pair[1].(*FulltextIndexV2)
					require.Equal(t, livePostings(want), livePostings(got))
					require.Equal(t, len(want.termIndex), len(got.termIndex), "a word that no document has stays")
					require.Equal(t, len(got.vocabulary), len(got.termIndex)+len(got.freeNumbers))
				}
			}
		})
	}
}

func joinWords(words []string) string {
	return joinedText(prepareParts(func() (fields []FulltextField) {
		for _, word := range words {
			fields = append(fields, FulltextField{Text: word})
		}
		return fields
	}()))
}

// While words move between the two properties of the same documents, and new words
// take the numbers of old ones, neither of two readers with opposite rights finds a
// word that is always in the property they may not read.
func TestPartReadersNeverSeeTheOtherPartUnderWrites(t *testing.T) {
	engine := newNamespacedMemoryEngine(t)
	node := func(i, round int) *storage.Node {
		public, draft := fmt.Sprintf("open%d shared", i), fmt.Sprintf("secret%d shared", i)
		if round%2 == 0 {
			public += " moving"
		} else {
			draft = "moving " + draft
		}
		return &storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Properties: map[string]any{
			"public": fmt.Sprintf("%s pub%d", public, round), "draft": fmt.Sprintf("dra%d %s", round, draft)}}
	}
	for i := range 6 {
		_, err := engine.CreateNode(t.Context(), node(i, 0))
		require.NoError(t, err)
	}
	s := partService(t, engine)
	stop := make(chan struct{})
	var group sync.WaitGroup
	defer group.Wait()
	defer close(stop)
	for i := range 6 {
		group.Add(1)
		go func() {
			defer group.Done()
			for round := 1; ; round++ {
				select {
				case <-stop:
					return
				default:
				}
				n := node(i, round)
				if err := engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}); err != nil {
					t.Error(err)
					return
				}
				if err := s.IndexNode(n); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	readers := partReaders(t)
	answered := 0
	for k := range 600 {
		for role, hidden := range map[string]string{"public": "secret", "draft": "open"} {
			found, err := s.Search(auth.WithFineGrainedRequest(t.Context(), readers[role]), fmt.Sprint(hidden, k%6), nil, &SearchOptions{Limit: 10})
			if err != nil {
				require.ErrorIs(t, err, resultstream.ErrInvalidated)
				continue
			}
			answered++
			require.Empty(t, found.Results, "%s found %s", role, hidden)
		}
	}
	require.NotZero(t, answered)
}

// Two texts with the same quickSum are easy to find. A reader who may read everything
// still gets the hit of the former text until the index has taken the change in; that is
// all. A reader with limited rights gets what they get for any other text, and a write
// always replaces the words.
func TestTextsWithTheSameQuickSum(t *testing.T) {
	seen := map[uint32]string{}
	var former, same string
	for i := 0; same == ""; i++ {
		word := fmt.Sprintf("word%d", i)
		if other, found := seen[quickSum(word)]; found {
			former, same = other, word
		}
		seen[quickSum(word)] = word
	}
	require.NotEqual(t, digestText(former), digestText(same))
	readers := partReaders(t)
	hits := func(now string, indexed bool) map[string]string {
		engine := newNamespacedMemoryEngine(t)
		for _, id := range []storage.NodeID{"from", "to"} {
			_, err := engine.CreateNode(t.Context(), &storage.Node{ID: id})
			require.NoError(t, err)
		}
		properties := func(text string) map[string]any { return map[string]any{"public": text, "draft": "hidden"} }
		node := &storage.Node{ID: "n", Properties: properties(former)}
		edge := &storage.Edge{ID: "r", Type: "T", StartNode: "from", EndNode: "to", Properties: properties(former)}
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
		require.NoError(t, engine.CreateEdge(t.Context(), edge))
		s := partService(t, engine)
		node, edge = &storage.Node{ID: "n", Properties: properties(now)}, &storage.Edge{ID: "r", Type: "T", StartNode: "from", EndNode: "to", Properties: properties(now)}
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
		require.NoError(t, engine.UpdateEdge(t.Context(), storage.EdgeUpdateRequest{After: edge}))
		if indexed {
			require.NoError(t, s.IndexNode(node))
			s.IndexRelationship(edge)
		}
		require.Empty(t, partHits(t, s, "hidden", readers)["public"], "a word of the property they may not read")
		return partHits(t, s, former, readers)
	}
	collided, other := hits(same, false), hits("another", false)
	require.NotEmpty(t, collided["all"], "the hit that was right before the change")
	require.Empty(t, other["all"])
	for _, role := range []string{"no rights asked", "public", "draft"} {
		require.Equal(t, other[role], collided[role], role)
	}
	require.Empty(t, hits(same, true), "a write replaces the words")
}
