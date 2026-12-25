package search

import (
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestBM25FieldMemoryBound(t *testing.T) {
	terms := make([]string, 256)
	for i := range terms {
		terms[i] = fmt.Sprintf("word%03d", i)
	}
	text := strings.Join(terms, " ")
	f := NewFulltextIndexV2WithAnalyzer(nil)
	f.IndexFields("doc", text, []FulltextField{{"body", text}})
	d := f.previousFields("doc")
	require.Len(t, d.Fields, 1)
	stored := d.Fields[0].Terms
	require.Nil(t, stored.entries())
	require.NotNil(t, stored.compact)
	require.Len(t, stored.compact.terms, len(terms))
	require.Len(t, stored.compact.spelling, 7*len(terms))
	check, ok := f.FieldProvenance("doc")
	require.True(t, ok)
	require.Len(t, check[0].Terms, len(terms))
	for i, term := range terms {
		require.Equal(t, FieldTermFrequency{Term: term, Frequency: 1}, check[0].Terms[i])
	}
	wire, err := msgpack.Marshal(d)
	require.NoError(t, err)
	var restored bm25FieldDocument
	require.NoError(t, msgpack.Unmarshal(wire, &restored))
	require.True(t, validBM25Field(restored.Fields[0]))
}

func TestBM25TermsCheckpointCompatibility(t *testing.T) {
	for _, size := range []int{0, 7, 8, 65534, 65535, 65536} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			var legacy []bm25FieldFrequency
			if size != 0 {
				for i := range 7 {
					legacy = append(legacy, bm25FieldFrequency{fmt.Sprint(i), uint16(i + 1)})
				}
				if size > 7 {
					legacy = append(legacy, bm25FieldFrequency{"δ" + strings.Repeat("x", size-8), 65535})
					// The multibyte term crosses the offset boundary by one byte.
				}
			}
			data, err := msgpack.Marshal(legacy)
			require.NoError(t, err)
			var loaded bm25Terms
			require.NoError(t, msgpack.Unmarshal(data, &loaded))
			require.Equal(t, len(legacy), loaded.count())
			require.Equal(t, size == 8 || size == 65534, loaded.compact != nil)
			for i, want := range legacy {
				require.Equal(t, want, loaded.at(i))
			}
			out, err := msgpack.Marshal(loaded)
			require.NoError(t, err)
			require.Equal(t, data, out)
			var oldReader []bm25FieldFrequency
			require.NoError(t, msgpack.Unmarshal(out, &oldReader))
			require.Equal(t, legacy, oldReader)
			if len(data) > 1 {
				require.Error(t, msgpack.Unmarshal(data[:len(data)-1], &loaded))
			}
		})
	}
}

func TestBM25CompactVisibleFieldsAndRemoval(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	public := "one two three four five six seven eight shared"
	private := "red orange yellow green blue purple pink brown shared shared secret"
	index.IndexFields("doc", public+" "+private, []FulltextField{{"public", public}, {"private", private}})
	path := filepath.Join(t.TempDir(), "checkpoint")
	require.NoError(t, index.Save(path))
	restored := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, restored.Load(path))
	for _, f := range []*FulltextIndexV2{index, restored} {
		doc := f.previousFields("doc")
		require.Len(t, doc.Fields, 2)
		for _, field := range doc.Fields {
			require.NotNil(t, field.Terms.compact)
		}
		num := f.docIDToNum["doc"]
		v := visibleFieldCorpus{index: f, masks: make([]uint64, num+1)}
		v.masks[num] = 1
		require.EqualValues(t, 1, v.visibleTermFrequencyLocked(num, "shared"))
		require.Zero(t, v.visibleTermFrequencyLocked(num, "secret"))
		v.masks[num] = 2
		require.EqualValues(t, 2, v.visibleTermFrequencyLocked(num, "shared"))
		require.EqualValues(t, 1, v.visibleTermFrequencyLocked(num, "secret"))
		f.IndexFields("doc", public, []FulltextField{{"public", public}})
		require.Empty(t, f.Search("secret", 1))
		require.Len(t, f.Search("shared", 1), 1)
		f.Remove("doc")
		require.Empty(t, f.Search("shared", 1))
	}
}

// Reject either the array header or the first term after the header.
type failingFieldWriter int

func (w *failingFieldWriter) Write(p []byte) (int, error) {
	if len(p) > int(*w) {
		return 0, io.ErrShortWrite
	}
	*w -= failingFieldWriter(len(p))
	return len(p), nil
}

func TestBM25CompactReuseAndCheckpointWriteErrors(t *testing.T) {
	require.Zero(t, plainTerms(nil))
	terms := strings.Fields("a b c d e f g h h")
	first := fieldTermFrequencies(terms, false, bm25Terms{}, true)
	require.NotNil(t, first.compact)
	same := fieldTermFrequencies(terms, false, first, true)
	require.Same(t, first.compact, same.compact)
	terms[8] = "a"
	changed := fieldTermFrequencies(terms, false, first, true)
	require.NotSame(t, first.compact, changed.compact)
	require.EqualValues(t, 2, first.at(7).Frequency)
	require.EqualValues(t, 1, changed.at(7).Frequency)
	require.EqualValues(t, 2, changed.at(0).Frequency)
	for _, remaining := range []failingFieldWriter{0, 1} {
		require.ErrorIs(t, changed.EncodeMsgpack(msgpack.NewEncoder(&remaining)), io.ErrShortWrite)
	}
}
