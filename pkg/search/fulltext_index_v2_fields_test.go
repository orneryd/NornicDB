package search

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"unique"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestFulltextIndexV2PreparedCustomAnalyzerDoesNotGuessFieldOwnership(t *testing.T) {
	analyzer := NewStemmedTextAnalyzer(stemmer.Registration{
		ID: "test.reorder", StemTokens: func(tokens []string) []string {
			out := append([]string(nil), tokens...)
			for left, right := 0, len(out)-1; left < right; left, right = left+1, right-1 {
				out[left], out[right] = out[right], out[left]
			}
			return out
		},
	})
	index := NewFulltextIndexV2WithAnalyzer(analyzer)
	text := "public secret"
	fields := []FulltextField{{Name: "public", Text: "public"}, {Name: "secret", Text: "secret"}}
	index.install("doc", index.analyzeParts(prepareParts(fields), nil))
	require.False(t, func() bool { _, found := index.FieldProvenance("doc"); return found }())
	index.IndexFields("doc", text, fields)
	_, found := index.FieldProvenance("doc")
	require.False(t, found, "term order across fields cannot be inferred from prepared custom tokens")
	hits := index.Search("public", 1)
	require.Len(t, hits, 1)
	require.Equal(t, "doc", hits[0].ID)
}

// IndexFields must not change what the index already guarantees. The same
// corpus in the same insertion order must produce the same postings, so every
// unrestricted read returns what a corpus indexed through Index returns, while
// the fielded index also holds provenance for each document.
func TestFulltextIndexV2IndexFieldsKeepsUnrestrictedSearch(t *testing.T) {
	t.Setenv("NORNICDB_BM25_PREFIX_MAX_EXPANSIONS", "")
	corpus := []struct {
		id    string
		title string
		body  string
	}{
		{id: "doc-1", title: "Rare Omega", body: "omega beta beta"},
		{id: "doc-2", title: "Common Omega", body: "beta gamma"},
		{id: "doc-3", title: "Kinase report", body: "omega omega rare"},
	}
	plain := NewFulltextIndexV2WithAnalyzer(nil)
	fielded := NewFulltextIndexV2WithAnalyzer(nil)
	for _, document := range corpus {
		composed := document.title + "\n" + document.body
		plain.Index(document.id, composed, nil, nil, false)
		fielded.IndexFields(document.id, composed, []FulltextField{
			{Name: "title", Text: document.title},
			{Name: "body", Text: document.body},
		})
	}

	require.Equal(t, plain.Count(), fielded.Count())
	for _, query := range []string{"omega", "rare", "beta", "omega beta", "kinase", "absent"} {
		require.Equal(t, plain.Search(query, 10), fielded.Search(query, 10), query)
		require.Equal(t, plain.Search(query, 2), fielded.Search(query, 2), query)
	}
	allowed := func(id string) bool { return id != "doc-2" }
	require.Equal(t, plain.SearchAllowed("omega", 10, allowed), fielded.SearchAllowed("omega", 10, allowed))
	require.Equal(t, plain.TermIDF("omega"), fielded.TermIDF("omega"))
	require.Equal(t, plain.LexicalSeedHints(4, 2), fielded.LexicalSeedHints(4, 2))
	require.Equal(t, plain.LexicalSeedDocIDs(4, 2), fielded.LexicalSeedDocIDs(4, 2))
	for _, document := range corpus {
		plainText, plainFound := indexedWords(plain, document.id)
		fieldedText, fieldedFound := indexedWords(fielded, document.id)
		require.Equal(t, plainText, fieldedText)
		require.Equal(t, plainFound, fieldedFound)
	}

	for _, document := range corpus {
		_, found := fielded.FieldProvenance(document.id)
		require.True(t, found, document.id)
		_, found = plain.FieldProvenance(document.id)
		require.False(t, found, "Index stores no field provenance")
	}
}

// Provenance is the analyzed content of each field: its analyzed length and the
// frequency of each distinct term, which is what authorization-aware scoring
// needs and what must partition the document the postings describe.
func TestFulltextIndexV2IndexFieldsStoresFieldProvenance(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("doc", "Rare Omega\nomega beta beta", []FulltextField{
		{Name: "title", Text: "Rare Omega"},
		{Name: "body", Text: "omega beta beta"},
	})

	stored, found := index.FieldProvenance("doc")
	require.True(t, found)
	require.Equal(t, []DocumentFieldProvenance{
		{Name: "title", Length: 2, Terms: []FieldTermFrequency{{Term: "omega", Frequency: 1}, {Term: "rare", Frequency: 1}}},
		{Name: "body", Length: 3, Terms: []FieldTermFrequency{{Term: "beta", Frequency: 2}, {Term: "omega", Frequency: 1}}},
	}, stored)
	require.Equal(t, len(index.analyze("Rare Omega\nomega beta beta")), stored[0].Length+stored[1].Length,
		"the fields partition the document's analyzed text")

	// Callers read a copy: changing it cannot change the index.
	stored[0].Name = "changed"
	stored[1].Terms[0].Frequency = 99
	reloaded, found := index.FieldProvenance("doc")
	require.True(t, found)
	require.Equal(t, "title", reloaded[0].Name)
	require.Equal(t, 2, reloaded[1].Terms[0].Frequency)
}

// A field view the analyzer reads as different terms than the composed text
// cannot be composed with the document's postings. The document is still
// indexed exactly as Index indexes it and no provenance is stored, so a later
// restricted scoring path must project the readable corpus.
func TestFulltextIndexV2IndexFieldsFieldBoundaryFallback(t *testing.T) {
	cases := []struct {
		name       string
		composed   string
		fields     []FulltextField
		searchable bool
	}{
		{
			name:       "field texts joined without an analyzer term boundary",
			composed:   "alphabeta",
			fields:     []FulltextField{{Name: "left", Text: "alpha"}, {Name: "right", Text: "beta"}},
			searchable: true,
		},
		{
			name:       "composed text does not hold a field",
			composed:   "alpha beta",
			fields:     []FulltextField{{Name: "left", Text: "alpha"}, {Name: "right", Text: "gamma"}},
			searchable: true,
		},
		{
			name:       "composed text holds fewer terms than the fields",
			composed:   "alpha",
			fields:     []FulltextField{{Name: "left", Text: "alpha"}, {Name: "right", Text: "beta"}},
			searchable: true,
		},
		{
			name:       "duplicate field names",
			composed:   "alpha beta",
			fields:     []FulltextField{{Name: "body", Text: "alpha"}, {Name: "body", Text: "beta"}},
			searchable: true,
		},
		{
			name:       "unnamed field",
			composed:   "alpha beta",
			fields:     []FulltextField{{Name: "", Text: "alpha"}, {Name: "body", Text: "beta"}},
			searchable: true,
		},
		{
			name:       "no fields",
			composed:   "alpha beta",
			fields:     nil,
			searchable: true,
		},
		{
			name:       "text without terms",
			composed:   "",
			fields:     nil,
			searchable: false,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			index := NewFulltextIndexV2WithAnalyzer(nil)
			index.IndexFields("doc", testCase.composed, testCase.fields)
			_, found := index.FieldProvenance("doc")
			require.False(t, found)

			plain := NewFulltextIndexV2WithAnalyzer(nil)
			plain.Index("doc", testCase.composed, nil, nil, false)
			require.Equal(t, plain.Count(), index.Count())
			for _, query := range []string{"alpha", "beta", "alphabeta", "gamma"} {
				require.Equal(t, plain.Search(query, 10), index.Search(query, 10), query)
			}
			if !testCase.searchable {
				require.Equal(t, 0, index.Count(), "a document without terms is not indexed")
			}
		})
	}
}

// Provenance never outlives the text it describes: every document mutation the
// index owns must drop the entry it no longer describes, and only for the
// document it touches.
func TestFulltextIndexV2IndexFieldsLifecycle(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("doc", "alpha beta", []FulltextField{
		{Name: "title", Text: "alpha"},
		{Name: "body", Text: "beta"},
	})
	index.IndexFields("other", "kappa lambda", []FulltextField{
		{Name: "title", Text: "kappa"},
		{Name: "body", Text: "lambda"},
	})
	requireProvenanceFieldNames(t, index, "doc", "title", "body")

	t.Run("update replaces the document's provenance", func(t *testing.T) {
		index.IndexFields("doc", "gamma delta", []FulltextField{{Name: "body", Text: "gamma delta"}})
		stored := requireProvenanceFieldNames(t, index, "doc", "body")
		require.Equal(t, []DocumentFieldProvenance{
			{Name: "body", Length: 2, Terms: []FieldTermFrequency{{Term: "delta", Frequency: 1}, {Term: "gamma", Frequency: 1}}},
		}, stored)
		require.Contains(t, resultIDs(index.Search("gamma", 10)), "doc")
		require.NotContains(t, resultIDs(index.Search("alpha", 10)), "doc")
		requireProvenanceFieldNames(t, index, "other", "title", "body")
	})

	t.Run("re-index without fields drops the document's provenance", func(t *testing.T) {
		index.Index("doc", "epsilon zeta", nil, nil, false)
		_, found := index.FieldProvenance("doc")
		require.False(t, found)
		require.Contains(t, resultIDs(index.Search("epsilon", 10)), "doc")
		requireProvenanceFieldNames(t, index, "other", "title", "body")
	})

	t.Run("batch re-index drops the document's provenance", func(t *testing.T) {
		index.IndexFields("doc", "alpha beta", []FulltextField{{Name: "body", Text: "alpha beta"}})
		requireProvenanceFieldNames(t, index, "doc", "body")
		index.IndexBatch([]FulltextBatchEntry{{ID: "doc", Text: "alpha beta"}})
		_, found := index.FieldProvenance("doc")
		require.False(t, found)
		require.Contains(t, resultIDs(index.Search("alpha", 10)), "doc")
		requireProvenanceFieldNames(t, index, "other", "title", "body")
	})

	t.Run("remove drops the document's provenance", func(t *testing.T) {
		index.IndexFields("doc", "alpha beta", []FulltextField{{Name: "body", Text: "alpha beta"}})
		requireProvenanceFieldNames(t, index, "doc", "body")
		index.Remove("doc")
		_, found := index.FieldProvenance("doc")
		require.False(t, found)
		require.NotContains(t, resultIDs(index.Search("alpha", 10)), "doc")
		requireProvenanceFieldNames(t, index, "other", "title", "body")
	})

	t.Run("an empty id stores nothing", func(t *testing.T) {
		index.IndexFields("", "alpha beta", []FulltextField{{Name: "body", Text: "alpha beta"}})
		_, found := index.FieldProvenance("")
		require.False(t, found)
	})

	t.Run("clear drops every document's provenance", func(t *testing.T) {
		requireProvenanceFieldNames(t, index, "other", "title", "body")
		index.Clear()
		_, found := index.FieldProvenance("other")
		require.False(t, found)
		require.Equal(t, 0, index.Count())
	})
}

// Saved provenance survives both snapshot writers, and a corpus indexed without
// IndexFields persists no provenance at all.
func TestFulltextIndexV2IndexFieldsSaveLoadRoundTrip(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.Index("plain", "kappa lambda", nil, nil, false)
	index.IndexFields("fielded", "Rare Omega\nomega beta beta", []FulltextField{
		{Name: "title", Text: "Rare Omega"},
		{Name: "body", Text: "omega beta beta"},
	})
	expected, found := index.FieldProvenance("fielded")
	require.True(t, found)
	require.True(t, index.IsDirty())

	path := filepath.Join(t.TempDir(), "bm25-fields.v2")
	require.NoError(t, index.Save(path))
	require.False(t, index.IsDirty())

	written := readBM25Checkpoint(t, path)
	require.Equal(t, bm25V2FormatVersion, written.Version, "field provenance has its own checkpoint format version")
	require.Len(t, written.Records["fielded"], 2)
	require.True(t, written.Records["plain"].whole())

	loaded := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, loaded.Load(path))
	require.False(t, loaded.IsDirty())
	require.Equal(t, index.Count(), loaded.Count())
	require.Equal(t, index.Search("omega", 10), loaded.Search("omega", 10))
	reloaded, found := loaded.FieldProvenance("fielded")
	require.True(t, found)
	require.Equal(t, expected, reloaded)
	_, found = loaded.FieldProvenance("plain")
	require.False(t, found)
	require.Equal(t, index.Search("kappa", 10), loaded.Search("kappa", 10))

	noCopyPath := filepath.Join(t.TempDir(), "bm25-fields-nocopy.v2")
	require.NoError(t, index.SaveNoCopy(noCopyPath))
	noCopyLoaded := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, noCopyLoaded.Load(noCopyPath))
	noCopyProvenance, found := noCopyLoaded.FieldProvenance("fielded")
	require.True(t, found)
	require.Equal(t, expected, noCopyProvenance)
	require.Equal(t, index.Search("omega", 10), noCopyLoaded.Search("omega", 10))

	// A corpus indexed only through Index has records without fields.
	fieldless := NewFulltextIndexV2WithAnalyzer(nil)
	fieldless.Index("plain", "kappa lambda", nil, nil, false)
	fieldlessPath := filepath.Join(t.TempDir(), "bm25-fieldless.v2")
	require.NoError(t, fieldless.Save(fieldlessPath))
	require.True(t, readBM25Checkpoint(t, fieldlessPath).Records["plain"].whole())
	fieldlessLoaded := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, fieldlessLoaded.Load(fieldlessPath))
	require.Equal(t, fieldless.Search("kappa", 10), fieldlessLoaded.Search("kappa", 10))
}

// Load admits provenance only when it accounts for the document the snapshot
// describes, and it rebuilds a checkpoint written before provenance existed.
func TestFulltextIndexV2IndexFieldsCheckpointAdmission(t *testing.T) {
	t.Run("previous checkpoint format is rebuilt", func(t *testing.T) {
		snapshot := indexFieldsCheckpoint()
		snapshot.Version = "2.2.0"
		index := NewFulltextIndexV2WithAnalyzer(nil)
		index.Index("stale", "stale text", nil, nil, false)
		require.NoError(t, index.Load(writeIndexFieldsCheckpoint(t, snapshot)))
		require.Equal(t, 0, index.Count(), "a provenance-free checkpoint is rebuilt, not silently accepted")
	})

	t.Run("previous field ownership is rebuilt", func(t *testing.T) {
		snapshot := indexFieldsCheckpoint()
		snapshot.Version = "2.3.0"
		index := NewFulltextIndexV2WithAnalyzer(nil)
		require.NoError(t, index.Load(writeIndexFieldsCheckpoint(t, snapshot)))
		require.Zero(t, index.Count())
		_, found := index.FieldProvenance("doc")
		require.False(t, found)
	})

	t.Run("current checkpoint format loads provenance", func(t *testing.T) {
		index := NewFulltextIndexV2WithAnalyzer(nil)
		require.NoError(t, index.Load(writeIndexFieldsCheckpoint(t, indexFieldsCheckpoint())))
		require.Equal(t, 1, index.Count())
		stored, found := index.FieldProvenance("doc")
		require.True(t, found)
		require.Equal(t, []DocumentFieldProvenance{
			{Name: "title", Length: 1, Terms: []FieldTermFrequency{{Term: "alpha", Frequency: 1}}},
			{Name: "body", Length: 1, Terms: []FieldTermFrequency{{Term: "beta", Frequency: 1}}},
		}, stored)
	})

	t.Run("a record that does not account for the document is rebuilt", func(t *testing.T) {
		snapshot := indexFieldsCheckpoint()
		snapshot.Records["doc"][1] = bm25Part{name: unique.Make("body")}
		index := NewFulltextIndexV2WithAnalyzer(nil)
		require.NoError(t, index.Load(writeIndexFieldsCheckpoint(t, snapshot)))
		require.Equal(t, 0, index.Count())
	})
}

// IndexFields is safe alongside the reads that observe the same document.
func TestFulltextIndexV2IndexFieldsConcurrentMutation(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	var wait sync.WaitGroup
	for writer := 0; writer < 2; writer++ {
		wait.Add(1)
		go func(writer int) {
			defer wait.Done()
			for document := 0; document < 25; document++ {
				id := fmt.Sprintf("doc-%d-%d", writer, document)
				title := fmt.Sprintf("title%d", document)
				index.IndexFields(id, title+"\nshared omega", []FulltextField{
					{Name: "title", Text: title},
					{Name: "body", Text: "shared omega"},
				})
			}
		}(writer)
	}
	for reader := 0; reader < 2; reader++ {
		wait.Add(1)
		go func(reader int) {
			defer wait.Done()
			for iteration := 0; iteration < 25; iteration++ {
				index.Search("shared", 5)
				index.FieldProvenance(fmt.Sprintf("doc-%d-%d", reader, iteration))
			}
		}(reader)
	}
	wait.Wait()

	require.Equal(t, 50, index.Count())
	require.Len(t, index.Search("shared", 50), 50)
	stored, found := index.FieldProvenance("doc-1-7")
	require.True(t, found)
	require.Equal(t, []DocumentFieldProvenance{
		{Name: "title", Length: 1, Terms: []FieldTermFrequency{{Term: "title7", Frequency: 1}}},
		{Name: "body", Length: 2, Terms: []FieldTermFrequency{{Term: "omega", Frequency: 1}, {Term: "shared", Frequency: 1}}},
	}, stored)
}

// requireProvenanceFieldNames returns the stored provenance of id and requires
// its fields to be exactly the named ones, in field order.
func requireProvenanceFieldNames(t *testing.T, index *FulltextIndexV2, id string, expected ...string) []DocumentFieldProvenance {
	t.Helper()
	stored, found := index.FieldProvenance(id)
	require.True(t, found, id)
	names := make([]string, len(stored))
	for position, field := range stored {
		names[position] = field.Name
	}
	require.Equal(t, expected, names, id)
	return stored
}

// indexFieldsCheckpoint is one admitted two-field document whose provenance
// accounts for the two terms its single posting list describes.
func indexFieldsCheckpoint() bm25V2Snapshot {
	part := func(name, text string, numbers ...uint32) bm25Part {
		return bm25Part{name: unique.Make(name), digest: digestText(text), length: uint32(len(numbers)), words: packPartWords(numbers)}
	}
	return bm25V2Snapshot{
		Version:    bm25V2FormatVersion,
		DocIDToNum: map[string]uint32{"doc": 0},
		DocNumToID: []string{"doc"},
		DocLengths: []uint32{2},
		Vocabulary: []*bm25TermState{
			{Word: "alpha", Postings: []bm25Posting{{DocNum: 0, TF: 1}}},
			{Word: "beta", Postings: []bm25Posting{{DocNum: 0, TF: 1}}},
		},
		AvgDocLength:   2,
		DocCount:       1,
		TotalDocLength: 2,
		Records:        map[string]bm25Document{"doc": {part("title", "alpha", 0), part("body", "beta", 1)}},
	}
}

// writeIndexFieldsCheckpoint writes snapshot through the index's own encoder, so
// the file carries the integrity trailer Load requires and admission is decided
// by the snapshot's content.
func writeIndexFieldsCheckpoint(t *testing.T, snapshot bm25V2Snapshot) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "bm25-checkpoint.v2")
	file, err := os.Create(path)
	require.NoError(t, err)
	require.NoError(t, msgpack.NewEncoder(file).Encode(&snapshot))
	require.NoError(t, file.Close())
	return path
}

// readBM25Checkpoint decodes the snapshot at path, ignoring the integrity
// trailer Load verifies separately.
func readBM25Checkpoint(t *testing.T, path string) bm25V2Snapshot {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var snapshot bm25V2Snapshot
	require.NoError(t, msgpack.NewDecoder(bytes.NewReader(data)).Decode(&snapshot))
	return snapshot
}

// validV2Snapshot is the admission owner for the records. Every rule it enforces
// rejects a snapshot the caller rebuilds instead of trusting parts that do not
// describe the document the snapshot claims.
func TestFulltextIndexV2IndexFieldsAdmissionRules(t *testing.T) {
	for name, testCase := range map[string]struct {
		mutate func(*bm25V2Snapshot, bm25Document)
		admit  bool
	}{
		"parts that partition the document": {func(*bm25V2Snapshot, bm25Document) {}, true},
		"empty part beside one with all words": {func(_ *bm25V2Snapshot, d bm25Document) {
			d[0].length, d[0].words = 2, packPartWords([]uint32{0, 1})
			d[1].length, d[1].words = 0, ""
		}, true},
		"one part without a name": {func(s *bm25V2Snapshot, _ bm25Document) {
			s.Records["doc"] = bm25Document{{name: bm25NoName, length: 2, words: packPartWords([]uint32{0, 1})}}
		}, true},
		"no parts":                   {func(s *bm25V2Snapshot, _ bm25Document) { s.Records["doc"] = bm25Document{} }, false},
		"part without a name of two": {func(_ *bm25V2Snapshot, d bm25Document) { d[0].name = bm25NoName }, false},
		"two parts of one name":      {func(_ *bm25V2Snapshot, d bm25Document) { d[1].name = d[0].name }, false},
		"word beyond the vocabulary": {func(_ *bm25V2Snapshot, d bm25Document) { d[0].words = packPartWords([]uint32{2}) }, false},
		"word whose number is free": {func(s *bm25V2Snapshot, d bm25Document) {
			s.Vocabulary = append(s.Vocabulary, nil)
			d[0].words = packPartWords([]uint32{2})
		}, false},
		"word twice":                   {func(_ *bm25V2Snapshot, d bm25Document) { d[0].length, d[0].words = 2, "\x11\x00\x00\x01\x01" }, false},
		"count of zero":                {func(_ *bm25V2Snapshot, d bm25Document) { d[0].words = "\x11\x00\x00" }, false},
		"widths of zero":               {func(_ *bm25V2Snapshot, d bm25Document) { d[0].words = "\x00\x00\x01" }, false},
		"cut list":                     {func(_ *bm25V2Snapshot, d bm25Document) { d[0].words = d[0].words[:2] }, false},
		"more words than the part has": {func(_ *bm25V2Snapshot, d bm25Document) { d[0].words = packPartWords([]uint32{0, 0}) }, false},
		"more words than the document has": {func(_ *bm25V2Snapshot, d bm25Document) {
			d[1].length, d[1].words = 2, packPartWords([]uint32{1, 1})
		}, false},
		"record of a document that is not there": {func(s *bm25V2Snapshot, d bm25Document) { s.Records["absent"] = d }, false},
		"record of a removed document":           {func(s *bm25V2Snapshot, _ bm25Document) { s.DocLengths[0] = 0 }, false},
		"vocabulary with a word twice":           {func(s *bm25V2Snapshot, _ bm25Document) { s.Vocabulary[1].Word = "alpha" }, false},
	} {
		t.Run(name, func(t *testing.T) {
			snapshot := indexFieldsCheckpoint()
			testCase.mutate(&snapshot, snapshot.Records["doc"])
			require.Equal(t, testCase.admit, NewFulltextIndexV2WithAnalyzer(nil).validV2Snapshot(&snapshot))
		})
	}

	// A count stops at the ceiling of a posting, so a longer part stays admissible
	// while its sum can no longer be exact.
	capped := packPartWords(make([]uint32, 70_000))
	vocabulary := []*bm25TermState{{Word: "alpha"}}
	require.True(t, capped.valid(vocabulary, 70_000))
	require.False(t, capped.valid(vocabulary, 1))
}
