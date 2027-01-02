package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Whatever takes a property out of an image takes back that it is whole, and what takes
// none out leaves a whole image whole (N152-1502).
func TestWhatTakesSomethingOutOfAnImageSaysSo(t *testing.T) {
	now := time.Now()
	node := func() *Node {
		node := &Node{ID: "n", Labels: []string{"N"}, Properties: map[string]any{"a": int64(1), "b": int64(2)}, CreatedAt: now, UpdatedAt: now}
		node.SetRuntimeMetadata(NodeRuntimeMetadata{Database: "db"})
		node.DeclareWhole()
		return node
	}
	for _, tc := range []struct {
		name  string
		cut   func(*Node) *Node
		names []string
		whole bool
	}{
		{"kept, one property", func(n *Node) *Node { n.KeepProperties([]string{"a"}); return n }, []string{"a"}, false},
		{"kept, none", func(n *Node) *Node { n.KeepProperties([]string{}); return n }, nil, false},
		{"kept, all", func(n *Node) *Node { n.KeepProperties([]string{"b", "a", "c"}); return n }, []string{"a", "b"}, true},
		{"kept, all of one that was cut before", func(n *Node) *Node {
			n.NarrowProperties([]string{"a"})
			n.KeepProperties([]string{"a"})
			return n
		}, []string{"a"}, false},
		{"narrowed", func(n *Node) *Node { n.NarrowProperties([]string{"b"}); return n }, []string{"b"}, false},
		{"narrowed, all", func(n *Node) *Node { n.NarrowProperties([]string{"a", "b"}); return n }, []string{"a", "b"}, true},
		{"selected", func(n *Node) *Node { return n.SelectProperties([]string{"b"}) }, []string{"b"}, false},
		{"selected, all", func(n *Node) *Node { return n.SelectProperties([]string{"a", "b"}) }, []string{"a", "b"}, true},
		{"shown", func(n *Node) *Node { n.ShowProperties(map[string]any{"a": int64(1)}); return n }, []string{"a"}, false},
		{"shown, all", func(n *Node) *Node { n.ShowProperties(map[string]any{"a": int64(1), "b": int64(2)}); return n }, []string{"a", "b"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cut := tc.cut(node())
			var names []string
			for name := range cut.Properties {
				names = append(names, name)
			}
			require.ElementsMatch(t, tc.names, names)
			require.Equal(t, tc.whole, cut.IsWhole())
			require.Equal(t, "db", cut.RuntimeMetadata().Database)
			require.Equal(t, []string{"N"}, cut.Labels)
			require.Equal(t, now, cut.UpdatedAt)
		})
	}
	for _, count := range []int{2, 9} {
		none := &Node{ID: "none", Properties: make(map[string]any)}
		for index := range count {
			none.Properties[string(rune('a'+index))] = index
		}
		none.DeclareWhole()
		none.NarrowProperties([]string{})
		require.Equal(t, map[string]any{}, none.Properties, "no property is an empty map, not null")
		require.False(t, none.IsWhole())
	}
	whole := node()
	require.Len(t, whole.SelectProperties([]string{"a"}).Properties, 1)
	require.Len(t, whole.Properties, 2, "the image that something is selected of stays as it is")
	require.True(t, whole.IsWhole())

	wide := &Node{ID: "wide", Properties: make(map[string]any)}
	for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
		wide.Properties[name] = name
	}
	body := wide.Properties
	wide.KeepProperties([]string{"i"})
	require.Equal(t, map[string]any{"i": "i"}, wide.Properties)
	require.Len(t, body, 9, "a wide map is not kept for one property")

	edge := &Edge{ID: "r", Properties: map[string]any{"a": int64(1)}}
	edge.DeclareWhole()
	header := AdjacentEdgeRead{Headers: true}.header(edge)
	require.Nil(t, header.Properties)
	require.False(t, header.IsWhole())
	require.True(t, edge.IsWhole())
	require.True(t, AdjacentEdgeRead{}.header(edge).IsWhole())
	edge.ShowProperties(map[string]any{"a": int64(1)})
	require.True(t, edge.IsWhole())
}

// Nobody is taken to have built a whole image without saying so, and copies take the word
// along.
func TestAnImageIsWholeOnlyIfItsBuilderSaysSo(t *testing.T) {
	node, edge := &Node{ID: "n", Properties: map[string]any{"a": 1}}, &Edge{ID: "r", Properties: map[string]any{"a": 1}}
	require.False(t, node.IsWhole())
	require.False(t, edge.IsWhole())
	require.False(t, CopyNode(node).IsWhole())
	require.False(t, CopyEdge(edge).IsWhole())
	node.DeclareWhole()
	edge.DeclareWhole()
	require.True(t, CopyNode(node).IsWhole())
	require.True(t, CopyEdge(edge).IsWhole())
	node.SetRuntimeMetadata(NodeRuntimeMetadata{Database: "db"})
	require.True(t, node.IsWhole(), "what else is noted of an image does not touch it")
	require.False(t, (*Node)(nil).IsWhole())
	require.False(t, (*Edge)(nil).IsWhole())

	// Rows that are cut from one image share a record, whatever that image knows of its body.
	state := node.runtimeState()
	state.embeddingOwnerID, state.embeddingRevision = "n", EmbeddingBodyRevision{physical: 7}
	node.setRuntimeState(state)
	one, two := *node, *node
	one.DeclareCut()
	two.DeclareCut()
	require.False(t, one.IsWhole())
	require.Same(t, one.runtime, two.runtime)
	require.Equal(t, "db", one.RuntimeMetadata().Database)
	require.True(t, node.IsWhole())
}

// Who reads an image from its record does not say whether it is whole. The number of
// properties that the record has decides.
func TestARecordDecidesWhetherWhatWasReadOfItIsWhole(t *testing.T) {
	for _, tc := range []struct {
		name         string
		read, stored int
		whole        bool
	}{{"all", 2, 2, true}, {"a part", 1, 2, false}, {"none of two", 0, 2, false}, {"it has none", 0, 0, true}, {"names alone", 2, -1, false}, {"names alone, and it has none", 0, -1, false}} {
		t.Run(tc.name, func(t *testing.T) {
			properties := map[string]any{"a": int64(1), "b": int64(2)}
			selected, _ := selectProperties(properties, []string{"a", "b"}[:tc.read])
			node, edge := &Node{ID: "n", Properties: selected}, &Edge{ID: "r", Properties: selected}
			node.declareReadOf(tc.stored)
			edge.declareReadOf(tc.stored)
			require.Equal(t, tc.whole, node.IsWhole())
			require.Equal(t, tc.whole, edge.IsWhole())
		})
	}
}

// A cut image stands in the place of another one only if that one has nothing more.
func TestHasAllOf(t *testing.T) {
	node := func(names ...string) *Node {
		node := &Node{ID: "n", Properties: map[string]any{"a": int64(1), "b": int64(2), "c": int64(3)}}
		node.DeclareWhole()
		if names != nil {
			node.KeepProperties(names)
		}
		return node
	}
	edge := func(names ...string) *Edge {
		edge := &Edge{ID: "r", Properties: map[string]any{"a": int64(1), "b": int64(2), "c": int64(3)}}
		edge.DeclareWhole()
		if names != nil {
			shown, _ := selectProperties(edge.Properties, names)
			edge.ShowProperties(shown)
		}
		return edge
	}
	for _, tc := range []struct {
		one, other []string
		has        bool
	}{
		{nil, nil, true}, {nil, []string{"a"}, true}, {[]string{"a"}, nil, false}, {[]string{"a", "b"}, []string{"a"}, true},
		{[]string{"a"}, []string{"a", "b"}, false}, {[]string{"a"}, []string{"b"}, false}, {[]string{"a"}, []string{"a", "missing"}, true}, {[]string{}, []string{}, true},
	} {
		require.Equal(t, tc.has, node(tc.one...).HasAllOf(node(tc.other...)), "node %v, %v", tc.one, tc.other)
		require.Equal(t, tc.has, edge(tc.one...).HasAllOf(edge(tc.other...)), "relationship %v, %v", tc.one, tc.other)
	}
	// A hit of a search can have as much as the image of the transaction, and is not it.
	hit, found := node(), edge()
	hit.DeclareCut()
	found.DeclareCut()
	require.False(t, hit.HasAllOf(node()))
	require.False(t, found.HasAllOf(edge()))
	require.True(t, node().HasAllOf(hit))
	require.True(t, edge().HasAllOf(found))

	embedded := node("a")
	embedded.EmbedMeta = map[string]any{"has_embedding": true}
	require.False(t, node("a").HasAllOf(embedded))
	require.True(t, embedded.HasAllOf(node("a")))
	require.False(t, node("a").HasAllOf(&Node{ID: "n", ChunkEmbeddings: [][]float32{{1}}}))
	require.False(t, node().HasAllOf(embedded), "a whole image can lack what is stored apart")
	named := func(names ...string) *Node {
		image := &Node{ID: "n", NamedEmbeddings: map[string][]float32{}}
		for _, name := range names {
			image.NamedEmbeddings[name] = []float32{1, 0}
		}
		return image
	}
	require.False(t, named("title").HasAllOf(named("body")))
	require.False(t, named().HasAllOf(named("body")))
	require.True(t, named("title", "body").HasAllOf(named("body")))
	one, two := &Node{ID: "n", ChunkEmbeddings: [][]float32{{1, 0}}}, &Node{ID: "n", ChunkEmbeddings: [][]float32{{1, 0}, {0, 1}}}
	require.False(t, one.HasAllOf(two))
	require.True(t, two.HasAllOf(one))
	labelled := node("a")
	labelled.Labels = []string{"N"}
	require.False(t, node("a").HasAllOf(labelled), "one that was read without labels")
	require.True(t, labelled.HasAllOf(node("a")))
}
