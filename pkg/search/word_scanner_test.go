package search

import (
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Where the words of a text lie, for texts that are normalized, that are not, and that
// change from one to the other within a word.
func TestPlacesOfWords(t *testing.T) {
	words := func(places ...any) (located []locatedTerm) {
		for i := 0; i < len(places); i += 3 {
			located = append(located, locatedTerm{places[i].(string), places[i+1].(int), places[i+2].(int)})
		}
		return located
	}
	analyzer := defaultTextAnalyzer
	for text, want := range map[string][]locatedTerm{
		"to MÜLLER, Straße 1":                     words("to", 0, 2, "müller", 3, 10, "strasse", 12, 19, "1", 20, 21),
		"Ёлка, ёлка — ЁЛКА":                       words("ёлка", 0, 8, "ёлка", 10, 18, "ёлка", 23, 31),
		"и\u0306од и\u0306од":                     words("йод", 0, 8, "йод", 9, 17),
		"а\u0301б \u0301б":                        words("а\u0301б", 0, 6, "\u0301б", 6, 11), // a mark behind a space begins a word there
		"搜索，检索。数据":                                words("搜索", 0, 6, "检索", 9, 15, "数据", 18, 24),
		"ab½cd e½":                                words("ab1", 0, 4, "2cd", 2, 6, "e1", 7, 10, "2", 8, 10), // both words of ½ are read from all of it
		"ＡＢ－ｃ ab":                                 words("ab", 0, 6, "c", 9, 12, "ab", 13, 15),
		"ﬁne İs ŉ":                                words("fine", 0, 5, "i\u0307s", 6, 9, "ʼn", 10, 12),
		"가\u11a8나 =\u0338a":                       words("각나", 0, 9, "a", 13, 14), // ≠ is one sign
		"a\xffб \xd0":                             words("a", 0, 1, "б", 2, 4),
		"x ㄳy z":                                  words("x", 0, 1, "\u11aay", 1, 6, "z", 7, 8), // ㄳ is normalized to the end of a syllable, which joins the space
		"a\xed\x98\u0301b c":                      words("a", 0, 1, "\u0301b", 1, 6, "c", 7, 8), // a mark behind a broken character
		"x\xf3´ б":                                words("x", 0, 1, "\u0301", 2, 4, "б", 5, 7),  // ´ is a space with a mark
		"x\u00a0y«z»":                             words("x", 0, 1, "y", 3, 4, "z", 6, 7),
		"a" + strings.Repeat("\u0301", 40) + " b": words("á"+strings.Repeat("\u0301", 29)+"\u034f"+strings.Repeat("\u0301", 10), 0, 81, "b", 82, 83),
	} {
		require.Equal(t, want, placesOf(analyzer, text), "%q", text)
		require.Equal(t, append(slices.Clone(want), words("end", len(text)+1, len(text)+4)...), placesOf(analyzer, text+" end"), "%q", text)
	}
}

// The table of letters says what the library says, for a character of each kind.
func TestLetterOf(t *testing.T) {
	for text, want := range map[string]rune{
		"a": 'a', "Я": 'я', "\u00e9": '\u00e9', "Ａ": 'a', "漢": '漢', "가": '가', "ı": 'ı', "\u212a": 'k', "７": '7',
		" ": endsWord, "—": endsWord, "，": endsWord, "…": endsWord, "😀": endsWord,
		"\u064b": -0x64b, "\u0e48": -0xe48, "\u094d": -0x94d, // marks that never compose
		"\u0301": 0, "\u0306": 0, "\u1161": 0, "ㄳ": 0, "ﾞ": 0, // they can join the character before
		"ß": 0, "½": 0, "ﬁ": 0, "İ": 0, "´": 0, // they become several
	} {
		letter, size := utf8.DecodeRuneInString(text)
		require.Equal(t, len(text), size)
		require.Equal(t, want, letterOf(letter), "%q", text)
	}
}

// wordCountingService stems words by cutting an ending, and counts how often it is asked.
func wordCountingService(t *testing.T) (*Service, storage.Engine, func() int64) {
	var asked atomic.Int64
	options := DefaultServiceOptions("nornic")
	options.BM25StemmerID = "test.count"
	options.BM25Stemmer = &stemmer.Registration{APIVersion: 1, ID: "test.count", Version: "1", Digest: strings.Repeat("c", 64), Stem: func(word string) string {
		asked.Add(1)
		return strings.TrimSuffix(strings.TrimSuffix(word, "s"), "ы")
	}}
	engine := newNamespacedMemoryEngine(t)
	service := NewService(engine, 2, &options)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	service.SetFulltextProperties([]string{"title", "text", "note"})
	return service, engine, func() int64 { return asked.Swap(0) }
}

// A word that comes again is not stemmed again: not when texts are indexed, and not when
// the words of a question are looked for in the texts of the nodes and relationships found.
func TestEachWordIsStemmedOnce(t *testing.T) {
	service, engine, asked := wordCountingService(t)
	const hits, repeats = 5, 40
	// title: 2 different words; text: 4; note: 2. A text is read at most once for the index
	// or for its places; the garbage collector may take what was remembered in between.
	const words, question = 2 + 4 + 2, 2 * 2
	properties := func(i int) map[string]any {
		return map[string]any{
			"title": fmt.Sprint("Столы number", i),
			"text":  strings.Repeat("дома, cats и столы. ", repeats),
			"note":  "Кошка: столы",
		}
	}
	for i := range hits {
		indexMatchTestNode(t, service, engine, &storage.Node{ID: storage.NodeID(fmt.Sprint("n", i)), Properties: properties(i)})
		assert.LessOrEqual(t, asked(), int64(words), "indexing")
	}
	requirePlaces := func(response *SearchResponse) {
		t.Helper()
		require.Len(t, response.Results, hits)
		for i, result := range response.Results {
			require.Len(t, result.Matches, maxTermMatchesPerHit)
			for _, match := range result.Matches {
				value := []rune(result.Properties[match.Property].(string))
				word := string(value[match.Start:match.End])
				require.Contains(t, []string{"cats", "столы", "Столы"}, word, "%d %+v", i, match)
				require.Equal(t, strings.TrimRight(strings.ToLower(word), "sы"), match.Term)
			}
		}
	}
	options := DefaultSearchOptions()
	options.Limit = hits
	response, err := service.Search(t.Context(), "стол cat", nil, options)
	require.NoError(t, err)
	assert.LessOrEqual(t, asked(), int64(hits*words+question), "places in nodes")
	requirePlaces(response)

	for i := range hits {
		require.NoError(t, engine.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprint("r", i)), Type: "NEXT", StartNode: "n0", EndNode: "n1", Properties: properties(i)}))
	}
	require.NoError(t, service.BuildIndexes(t.Context()))
	service.EnableRelationshipSearch(nil)
	service.StartRelationshipIndex()
	<-service.relationshipSearch().loaded.Done()
	asked()
	options.Relationships = true
	response, err = service.SearchRelationships(t.Context(), "стол cat", nil, options)
	require.NoError(t, err)
	assert.LessOrEqual(t, asked(), int64(hits*words+question), "places in relationships")
	requirePlaces(response)
}

// A reader asks for the stem of a word once, for all texts it reads, however the word is
// written, and also if the word has no stem.
func TestStemsAreKeptFromTextToText(t *testing.T) {
	var asked []string
	reader := &termReader{stem: func(word string) string {
		asked = append(asked, word)
		if word == "и" {
			return ""
		}
		return word[:1]
	}}
	words := func(text string) (words int) {
		reader.read(text, nil, func(string, int, int) { words++ })
		return words
	}
	require.Equal(t, 2, words("Abba и ABBA; и"))
	require.Equal(t, []string{"abba", "и"}, asked)
	require.Equal(t, 2, words("и abba cd"))
	require.Equal(t, []string{"abba", "и", "cd"}, asked)
	require.Len(t, reader.stems, 3)
	long := strings.Repeat("x", 4*maxKeptWord+1)
	require.Equal(t, 1, words(long))
	require.Len(t, reader.stems, 3, "so long a word does not come again")
	require.Nil(t, reader.scanner.word)
}

// Two databases with different languages are indexed and searched at the same time, and a
// stemmer that is loaded anew answers for itself.
func TestStemsBelongToOneAnalyzer(t *testing.T) {
	service := func(id, ending string) *Service {
		options := DefaultServiceOptions("nornic")
		options.BM25StemmerID = id
		options.BM25Stemmer = &stemmer.Registration{APIVersion: 1, ID: id, Version: "1", Digest: strings.Repeat("d", 64), Stem: func(word string) string { return strings.TrimSuffix(word, ending) }}
		s := NewService(newNamespacedMemoryEngine(t), 2, &options)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		return s
	}
	find := func(s *Service, found, not string) {
		for i := range 50 {
			assert.NoError(t, s.IndexNode(&storage.Node{ID: storage.NodeID(fmt.Sprint(i)), Properties: map[string]any{"text": fmt.Sprint("tables столы ", i)}}))
			assert.GreaterOrEqual(t, len(s.fulltext().Search(found, 100)), i+1)
			assert.Empty(t, s.fulltext().Search(not, 100))
		}
	}
	latin, cyrillic := service("test.latin", "s"), service("test.cyrillic", "ы")
	var both sync.WaitGroup
	for range 2 {
		both.Go(func() { find(latin, "table", "стол") })
		both.Go(func() { find(cyrillic, "стол", "table") })
	}
	both.Wait()
	find(service("test.cyrillic", "les"), "tab", "стол") // the same ID, another library
}

// A stemmer that panics leaves nothing behind that a later text could find.
func TestStemmerThatPanics(t *testing.T) {
	fail := true
	analyzer := NewStemmedTextAnalyzer(stemmer.Registration{ID: "test.panic", Stem: func(word string) string {
		if fail && word == "плохо" {
			panic(word)
		}
		return strings.TrimSuffix(word, "ы")
	}})
	require.PanicsWithValue(t, "плохо", func() { analyzer.Analyze("столы плохо домы") })
	require.PanicsWithValue(t, "плохо", func() { analyzer.Analyze("⑴ плохо") })
	require.Equal(t, []string{"дом", "стол"}, analyzer.Analyze("домы столы"))
	fail = false
	require.Equal(t, []string{"стол", "плохо", "дом"}, analyzer.Analyze("столы плохо домы"))
}

// Many goroutines meet the same new characters at once.
func TestLettersMetByManyAtOnce(t *testing.T) {
	const first, pages = 0x1e00, 8
	for page := range pages {
		letterPages[first>>8+page].Store(nil)
	}
	var all sync.WaitGroup
	for range 16 {
		all.Go(func() {
			for r := rune(first); r < first+pages<<8; r++ {
				if got, want := letterOf(r), readLetter(r); got != want {
					t.Errorf("%U: %d, not %d", r, got, want)
				}
			}
		})
	}
	all.Wait()
}

// A search that meets more different words than it keeps stems finds the same places.
func TestPlacesAmongMoreWordsThanAreRemembered(t *testing.T) {
	const different = 2 * maxStemsBytes / stemPlaceBytes
	var text strings.Builder
	var want []locatedTerm
	for i := range different {
		if i%1000 == 0 {
			start := text.Len()
			text.WriteString("Дома")
			want = append(want, locatedTerm{"дом", start, text.Len()})
			text.WriteByte(' ')
		}
		fmt.Fprintf(&text, "сл%d ", i)
	}
	reader := &termReader{stem: func(word string) string { return strings.TrimSuffix(word, "а") }}
	var got []locatedTerm
	reader.read(text.String(), map[string]*queryTerm{"дом": {term: "дом"}}, func(term string, start, end int) {
		got = append(got, locatedTerm{term, start, end})
		require.LessOrEqual(t, reader.size, maxStemsBytes+1024)
	})
	require.Equal(t, want, got)
	require.Less(t, len(reader.stems), different, "it has started anew")
}

func heapInUse() int64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return int64(m.HeapAlloc)
}

// The stems a reader keeps take no more memory than their limit, also when long words
// follow short ones.
func TestStemsStayWithinTheirLimit(t *testing.T) {
	reader := &termReader{stem: strings.Clone}
	before, next := heapInUse(), 0
	for _, length := range []int{6, 240, 6, 24} {
		for full := false; !full; full = reader.size >= maxStemsBytes {
			next++
			reader.read(fmt.Sprintf("%0*d", length, next), nil, func(string, int, int) {})
		}
		require.Less(t, heapInUse()-before, int64(maxStemsBytes+maxStemsBytes/16), "words of %d letters", length)
	}
	runtime.KeepAlive(reader)
}

// A reader waits in a pool for the next text: it must not keep a very long word of the
// last one, whichever way the word was read.
func TestReaderKeepsNoLongWord(t *testing.T) {
	const letters = 4 << 20
	long := strings.Repeat("a", letters)
	for name, end := range map[string]string{
		"at the end of the text":                  "",
		"before a space":                          " b",
		"before a character that becomes several": "½ b",
		"before a mark that joins it":             "\u0301 b",
		"before a broken character":               "\xff b",
	} {
		for _, stem := range []func(string) string{nil, func(word string) string { return word }} {
			reader := &termReader{stem: stem}
			before, longest := heapInUse(), 0
			reader.read(long+end, nil, func(term string, _, _ int) { longest = max(longest, len(term)) })
			require.GreaterOrEqual(t, longest, letters, name)
			reader.read("a short text", nil, func(string, int, int) {})
			require.Less(t, heapInUse()-before, int64(letters/4), "%s, with a stemmer: %t", name, stem != nil)
			runtime.KeepAlive(reader)
		}
	}
	runtime.KeepAlive(long)
}
