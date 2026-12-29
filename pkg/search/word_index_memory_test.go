package search

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The word index keeps the words of a document once beside its postings, as numbers,
// and no copy of its text, however the document came into it. Kept with the spelled
// words and the text, these documents take 5,000 bytes and more each.
func TestWordIndexKeepsNoTextAndNoSpelledWordsOfADocument(t *testing.T) {
	const documents, most = 4000, 3000
	random := rand.New(rand.NewSource(1))
	vocabulary := make([]string, 20000)
	for i := range vocabulary {
		word := make([]rune, 3+random.Intn(5))
		for k := range word {
			word[k] = 'а' + rune(random.Intn(32))
		}
		vocabulary[i] = string(word)
	}
	zipf := rand.NewZipf(random, 1.1, 20, uint64(len(vocabulary)-1))
	id := func(i int) string { return fmt.Sprintf("%08x-aaaa-4bbb-8ccc-%012x", uint32(i)*2654435761, i) }
	text := func() string {
		words := make([]string, 128)
		for k := range words {
			words[k] = vocabulary[zipf.Uint64()]
		}
		return strings.Join(words, " ")
	}
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	service := func(t *testing.T) *Service {
		s := NewService(newNamespacedMemoryEngine(t), 2, nil)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		s.SetIndexFlags(true, false)
		s.SetFulltextProperties([]string{"content"})
		return s
	}
	fields := func(text string) []FulltextField { return []FulltextField{{Name: "\x01property:content", Text: text}} }
	for name, fill := range map[string]func(t *testing.T, begin func()) any{
		"batch": func(_ *testing.T, begin func()) any {
			begin()
			index := NewFulltextIndexV2WithAnalyzer(nil)
			for i := range documents {
				value := text()
				index.IndexBatch([]FulltextBatchEntry{{ID: id(i), Text: value, Fields: fields(value)}})
			}
			return index
		},
		"without fields": func(_ *testing.T, begin func()) any {
			begin()
			index := NewFulltextIndexV2WithAnalyzer(nil)
			for i := range documents {
				index.Index(id(i), text(), nil, nil, false)
			}
			return index
		},
		"live node": func(t *testing.T, begin func()) any {
			s := service(t)
			begin()
			for i := range documents {
				require.NoError(t, s.IndexNode(&storage.Node{ID: storage.NodeID(id(i)), Properties: map[string]any{"content": text()}}))
			}
			return s
		},
		"relationship": func(t *testing.T, begin func()) any {
			s := service(t)
			s.EnableRelationshipSearch(nil)
			s.StartRelationshipIndex()
			<-s.relationshipSearch().loaded.Done()
			begin()
			for i := range documents {
				s.IndexRelationship(&storage.Edge{ID: storage.EdgeID(id(i)), Type: "T", StartNode: "a", EndNode: "b", Properties: map[string]any{"content": text()}})
			}
			return s
		},
		"saved file": func(t *testing.T, begin func()) any {
			begin()
			index, path := NewFulltextIndexV2WithAnalyzer(nil), filepath.Join(t.TempDir(), "bm25")
			for i := range documents {
				value := text()
				index.IndexFields(id(i), value, fields(value))
			}
			require.NoError(t, index.Save(path))
			index = NewFulltextIndexV2WithAnalyzer(nil)
			require.NoError(t, index.Load(path))
			require.Equal(t, documents, index.Count())
			return index
		},
	} {
		t.Run(name, func(t *testing.T) {
			var before int64
			kept := fill(t, func() { before = heap() })
			each := (heap() - before) / documents
			t.Logf("KEPT %s: %d bytes for each document", name, each)
			require.Less(t, each, int64(most))
			runtime.KeepAlive(kept)
		})
	}
}
