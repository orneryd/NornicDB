package search

import (
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// earlierWordCharge is what a node took of the two limits of the word index while the
// index kept its text: the text, and its ID and different words.
func earlierWordCharge(s *Service, node *storage.Node) (text, metadata int64) {
	joined := s.extractSearchableText(node)
	if joined == "" {
		return 0, 0
	}
	metadata = int64(len(node.ID) + 16)
	seen := map[string]bool{}
	for _, word := range normalizeAnalyzer(s.bm25Analyzer).Analyze(joined) {
		if !seen[word] {
			seen[word] = true
			metadata += int64(len(word) + 8)
		}
	}
	return int64(len(joined)), metadata
}

// limitedNode is a node with up to eight properties of every length and script.
func limitedNode(random *rand.Rand, i int) *storage.Node {
	words := []string{"a", "Oslo", "ab", "größe", "мир", "東京", "long-word-of-many-letters", "--", "7", "true"}
	node := &storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Properties: map[string]any{}}
	for range random.Intn(4) {
		node.Labels = append(node.Labels, words[random.Intn(len(words))])
	}
	for k := range random.Intn(9) {
		var value any = random.Intn(100000)
		if random.Intn(4) != 0 {
			text := make([]string, []int{0, 1, 2, 5, 200}[random.Intn(5)])
			for w := range text {
				text[w] = words[random.Intn(len(words))]
				if random.Intn(3) == 0 {
					text[w] = fmt.Sprint("w", random.Intn(500))
				}
			}
			value = strings.Join(text, " ")
		}
		node.Properties[[]string{"content", "title", "code", "p", "q", "r", "s", "t"}[k]] = value
	}
	return node
}

// No node takes more of a limit than it did while the index kept its text, so a limit
// that all nodes of a database just fitted is enough for the first start after the
// upgrade, for writes, and is free again when they are removed.
func TestWordIndexTakesNoMoreOfALimitThanItsText(t *testing.T) {
	last := stemmer.Registration{ID: "test.neighbour", StemTokens: func(words []string) []string {
		out := append([]string(nil), words...)
		for i := 1; i < len(out); i++ {
			out[i] = words[i-1][:1] + words[i]
		}
		return out
	}}
	for seed := range int64(8) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewSource(seed))
			options := ServiceOptions{BM25MemoryMaxBytes: 1 << 40, MetadataMemoryMaxBytes: 1 << 40}
			if seed%4 == 3 {
				options.BM25Stemmer = &last
			}
			service := func(engine storage.Engine) *Service {
				s := NewService(engine, 2, &options)
				t.Cleanup(func() { require.NoError(t, s.Close()) })
				s.SetIndexFlags(true, false)
				if seed%4 == 1 {
					s.SetFulltextProperties([]string{"title", "content", "code"})
				}
				return s
			}
			engine := newNamespacedMemoryEngine(t)
			live := service(engine)
			nodes := make([]*storage.Node, 300)
			var text, metadata int64
			for i := range nodes {
				nodes[i] = limitedNode(random, i)
				_, err := engine.CreateNode(t.Context(), nodes[i])
				require.NoError(t, err)
				mostText, sameMetadata := earlierWordCharge(live, nodes[i])
				text, metadata = text+mostText, metadata+sameMetadata
				require.NoError(t, live.IndexNode(nodes[i]))
				charged := live.indexCapacityByNode[string(nodes[i].ID)]
				require.LessOrEqual(t, charged.bm25Resident, mostText, "%v", nodes[i].Properties)
				require.Equal(t, sameMetadata, charged.bm25Metadata)
			}
			indexed := live.fulltext().Count()

			options.BM25MemoryMaxBytes, options.MetadataMemoryMaxBytes = text, metadata
			start := service(engine)
			require.NoError(t, start.BuildIndexes(t.Context()), "all of them fitted these limits")
			require.Equal(t, indexed, start.fulltext().Count())
			require.Equal(t, live.bm25ResidentBytes, start.bm25ResidentBytes, "a start and a write charge the same")
			written := service(newNamespacedMemoryEngine(t))
			for _, node := range nodes {
				require.NoError(t, written.IndexNode(node))
			}
			for _, node := range nodes {
				require.NoError(t, written.RemoveNode(node.ID))
			}
			require.Zero(t, written.bm25ResidentBytes)
			require.Zero(t, written.bm25MetadataBytes)
		})
	}
}

// Many nodes with a label and five short values, under a limit of 100,000 bytes: as many
// as before are written, and an index over 800 of them is built.
func TestShortPropertiesUnderAWordIndexLimit(t *testing.T) {
	node := func(i int) *storage.Node {
		return &storage.Node{ID: storage.NodeID(fmt.Sprintf("p%05d", i)), Labels: []string{"Person"}, Properties: map[string]any{
			"first": fmt.Sprintf("Anna%d", i), "city": "Oslo", "age": i % 90, "active": true, "code": fmt.Sprintf("K%d", i)}}
	}
	engine := newNamespacedMemoryEngine(t)
	service := func() *Service {
		s := NewService(engine, 2, &ServiceOptions{BM25MemoryMaxBytes: 100_000})
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		s.SetIndexFlags(true, false)
		return s
	}
	live := service()
	admitted := 0
	for live.IndexNode(node(admitted)) == nil {
		admitted++
	}
	require.GreaterOrEqual(t, admitted, 1678, "so many were written while the text was charged")
	for i := range 800 {
		_, err := engine.CreateNode(t.Context(), node(i))
		require.NoError(t, err)
	}
	start := service()
	require.NoError(t, start.BuildIndexes(t.Context()))
	require.Equal(t, 800, start.fulltext().Count())
}
