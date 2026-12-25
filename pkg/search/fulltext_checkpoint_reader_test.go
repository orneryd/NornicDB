package search

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"bufio"

	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// DecodeMsgpack lets the general decoder read a whole snapshot, as releases before
// bm25SnapshotReader did: what that reader is compared with here.
func (t *bm25Terms) DecodeMsgpack(dec *msgpack.Decoder) error {
	var entries []bm25FieldFrequency
	if err := dec.Decode(&entries); err != nil {
		return err
	}
	size := 0
	for _, entry := range entries {
		size += len(entry.Term)
	}
	if compactTermsFit(len(entries), size) {
		var b fieldTermBuilder
		b.init(len(entries), size)
		for _, entry := range entries {
			b.add(entry.Term, int(entry.Frequency))
		}
		*t = b.finish()
	} else {
		*t = plainTerms(entries)
	}
	return nil
}

func generalBM25Decode(data []byte) (*bm25V2Snapshot, error) {
	var s bm25V2Snapshot
	return &s, msgpack.NewDecoder(bytes.NewReader(data)).Decode(&s)
}

func directBM25Decode(data []byte) (*bm25V2Snapshot, error) {
	var s bm25V2Snapshot
	in := bufio.NewReaderSize(bytes.NewReader(data), bm25ReadBufferBytes)
	return &s, (&bm25SnapshotReader{in: in, left: int64(len(data))}).snapshot(&s)
}

// requireSameBM25 compares two snapshots by what they hold: how a field keeps its
// words follows from their number and length.
func requireSameBM25(t *testing.T, want, got *bm25V2Snapshot) {
	t.Helper()
	require.Equal(t, want, got)
}

// laterKinds are values of kinds no version has written so far: binary with a length
// of 1, 2 and 4 bytes, and extensions of every size.
var laterKinds = func() []any {
	kinds := []any{[]byte{1, 2}, make([]byte, 300), make([]byte, 70_000)}
	for _, size := range []int{1, 2, 3, 4, 8, 16, 17, 300, 70_000} {
		kinds = append(kinds, msgpack.RawMessage(extension(size)))
	}
	return kinds
}()

func extension(size int) []byte {
	var out bytes.Buffer
	enc := msgpack.NewEncoder(&out)
	_ = enc.EncodeExtHeader(5, size)
	out.Write(make([]byte, size))
	return out.Bytes()
}

func bm25ReaderIndexes(t *testing.T) map[string]*FulltextIndexV2 {
	build := func(fill func(*FulltextIndexV2)) *FulltextIndexV2 {
		index := NewFulltextIndexV2WithAnalyzer(nil)
		fill(index)
		return index
	}
	many := func(index *FulltextIndexV2) {
		for i := range 400 {
			body := fmt.Sprintf("alpha bravo item%d charlie delta echo foxtrot golf hotel number%d", i, i%7)
			index.IndexFields(fmt.Sprintf("doc-%03d", i), "Doc "+body, []FulltextField{{Name: "label", Text: "Doc"}, {Name: "body", Text: body}})
		}
	}
	return map[string]*FulltextIndexV2{
		"empty":     build(func(*FulltextIndexV2) {}),
		"no fields": build(func(i *FulltextIndexV2) { i.Index("a", "orchard orchard citrus", nil, nil, false) }),
		"fields":    build(many),
		"other script": build(func(i *FulltextIndexV2) {
			i.IndexFields("ключ", "Привет мир 東京 naïve", []FulltextField{{Name: "имя", Text: "Привет мир 東京 naïve"}})
		}),
		"long text": build(func(i *FulltextIndexV2) { i.Index("long", strings.Repeat("orchard meadow ", 100_000), nil, nil, false) }), // and a frequency at its limit
		"removed": build(func(i *FulltextIndexV2) {
			many(i)
			for n := 0; n < 400; n += 3 {
				i.Remove(fmt.Sprintf("doc-%03d", n))
			}
		}),
	}
}

// TestBM25SnapshotReaderReadsWhatTheGeneralDecoderReads on the same bytes, whichever
// way they were saved and however wide their numbers are.
func TestBM25SnapshotReaderReadsWhatTheGeneralDecoderReads(t *testing.T) {
	same := func(t *testing.T, data []byte) {
		t.Helper()
		want, err := generalBM25Decode(data)
		require.NoError(t, err)
		got, err := directBM25Decode(data)
		require.NoError(t, err)
		requireSameBM25(t, want, got)
	}
	for name, index := range bm25ReaderIndexes(t) {
		t.Run(name, func(t *testing.T) {
			for way, save := range map[string]func(string) error{"copied": index.Save, "borrowed": index.SaveNoCopy} {
				path := filepath.Join(t.TempDir(), way)
				require.NoError(t, save(path))
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				same(t, data)
				// Numbers in their shortest form, and members nobody knows.
				snapshot, err := generalBM25Decode(data)
				require.NoError(t, err)
				type payload bm25V2Snapshot
				var short bytes.Buffer
				enc := msgpack.NewEncoder(&short)
				enc.UseCompactInts(true)
				require.NoError(t, enc.Encode((*payload)(snapshot)))
				same(t, short.Bytes())
			}
		})
	}
	for name, value := range map[string]any{
		"nothing": map[string]any{},
		"nil values": map[string]any{"v": nil, "docs": nil, "doc_id_to_num": nil, "doc_num_to_id": nil, "doc_lengths": nil, "terms": nil,
			"lexicon": nil, "doc_count": nil, "total_doc_len": nil, "fields": nil},
		"members of a later version": map[string]any{"v": "2.9.0", "later": map[string]any{"x": append([]any{1, "y", 2.5, float32(2.5), true, nil, map[string]any{"z": false}}, laterKinds...)}, "doc_count": 3,
			"terms":  map[string]any{"word": map[string]any{"p": []any{map[string]any{"d": 70000, "t": 3, "later": "x"}}, "i": 1.5, "z": []string{"y"}}, "none": nil},
			"fields": map[string]any{"doc": map[string]any{"f": []any{map[string]any{"n": "body", "l": 300, "t": []any{map[string]any{"t": "word", "f": 2, "q": nil}}, "more": 1}}, "g": 7}}},
		"numbers of every width": map[string]any{"doc_lengths": []any{int8(5), uint8(200), int16(300), uint16(60000), int32(70000), uint32(4000000000), int64(9), uint64(10)},
			"total_doc_len": int64(1) << 40, "doc_count": int64(-1)},
	} {
		t.Run(name, func(t *testing.T) {
			data, err := msgpack.Marshal(value)
			require.NoError(t, err)
			same(t, data)
		})
	}
}

// TestBM25PostingReadsAlikeInBothWays: the form the writer gives every posting, read
// at once, and any form, read member by member.
func TestBM25PostingReadsAlikeInBothWays(t *testing.T) {
	for _, number := range []uint32{0, 1, 127, 128, 255, 256, 65535, 65536, math.MaxUint32} {
		for _, times := range []uint16{0, 1, 127, 128, 255, 256, math.MaxUint16} {
			want := bm25Posting{DocNum: number, TF: times}
			written, err := msgpack.Marshal(&want)
			require.NoError(t, err)
			require.Len(t, written, 13, "the writer's form changed: posting no longer reads it at once")
			swapped := append(append([]byte{written[0]}, written[8:]...), written[1:8]...)
			var short bytes.Buffer
			enc := msgpack.NewEncoder(&short)
			enc.UseCompactInts(true)
			require.NoError(t, enc.Encode(&want))
			for form, data := range map[string][]byte{"written": written, "swapped": swapped, "short": short.Bytes()} {
				for way, read := range map[string]func(*bm25SnapshotReader) (bm25Posting, error){"at once": (*bm25SnapshotReader).posting, "by members": (*bm25SnapshotReader).postingByMembers} {
					d := &bm25SnapshotReader{in: bufio.NewReader(bytes.NewReader(append(bytes.Clone(data), 0xc0))), left: int64(len(data)) + 1}
					got, err := read(d)
					require.NoError(t, err, "%s, %s", form, way)
					require.Equal(t, want, got, "%s, %s", form, way)
					require.Equal(t, int64(1), d.left, "%s, %s", form, way)
				}
			}
		}
	}
}

// TestBM25SnapshotReaderOnDamagedFiles: a file cut anywhere, or with any byte
// changed, is not loaded, and an announced length reserves no memory by itself.
func TestBM25SnapshotReaderOnDamagedFiles(t *testing.T) {
	index := NewFulltextIndexV2WithAnalyzer(nil)
	index.IndexFields("a", "Doc alpha bravo charlie delta echo foxtrot golf hotel", []FulltextField{{Name: "label", Text: "Doc"}, {Name: "body", Text: "alpha bravo charlie delta echo foxtrot golf hotel"}})
	index.Index("b", "alpha citrus", nil, nil, false)
	path := filepath.Join(t.TempDir(), "bm25")
	require.NoError(t, index.Save(path))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	load := func(data []byte) int {
		require.NoError(t, os.WriteFile(path, data, 0o600))
		loaded := NewFulltextIndexV2WithAnalyzer(nil)
		require.NoError(t, loaded.Load(path))
		return loaded.Count()
	}
	require.Equal(t, 2, load(data))
	for size := range data {
		require.Zero(t, load(data[:size]), "cut at %d", size)
		_, err := directBM25Decode(data[:min(size, len(data)-9)])
		require.Error(t, err, "cut at %d", size)
	}
	for at := range data {
		for _, bits := range []byte{0x01, 0x80, 0xff} {
			changed := bytes.Clone(data)
			changed[at] ^= bits
			require.Zero(t, load(changed), "byte %d changed by %x", at, bits)
		}
	}
	changedLengths(t, data)
	for name, header := range map[string]string{"list": "81a7" + hex.EncodeToString([]byte("lexicon")) + "ddffffffff", "map": "81a4" + hex.EncodeToString([]byte("docs")) + "dfffffffff",
		"string": "81a176dbffffffff", "nested": "81a178" + strings.Repeat("91", 100_000) + "c0", "code": "81a176c1", "binary": "81a178c6ffffffff", "extension": "81a178c9ffffffff05", "cut": "81a178d805"} {
		raw, err := hex.DecodeString(header)
		require.NoError(t, err)
		_, err = directBM25Decode(raw)
		require.Error(t, err, name)
	}
}

// changedLengths announces four thousand million elements or bytes in place of every
// byte of data: reading it must fail without reserving room for them.
func changedLengths(t *testing.T, data []byte) {
	t.Helper()
	const readAhead = 2 * bm25ReadBufferBytes
	for at := range data {
		for _, code := range []byte{0xdb, 0xdd, 0xdf, 0xc6, 0xc9} { // string, list, map, binary, extension
			changed := append(append(bytes.Clone(data[:at]), code, 0xff, 0xff, 0xff, 0xff), data[at:]...)
			limit, used := uint64(readAhead+64*len(changed)), uint64(math.MaxUint64)
			for try := 0; try < 5 && used > limit; try++ { // the process may allocate elsewhere meanwhile
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				_, _ = directBM25Decode(changed)
				runtime.ReadMemStats(&after)
				used = after.TotalAlloc - before.TotalAlloc
			}
			require.LessOrEqual(t, used, limit, "length %x at %d", code, at)
		}
	}
}

// TestBM25FilesOfEarlierVersionsLoad: saved by release v1.5.5 and by a23a6130dd, the
// last commit before bm25SnapshotReader.
func TestBM25FilesOfEarlierVersionsLoad(t *testing.T) {
	for _, name := range []string{"bm25-v155", "bm25-a23a6130"} {
		t.Run(name, func(t *testing.T) { earlierBM25FileLoads(t, filepath.Join("testdata", name)) })
	}
}

func earlierBM25FileLoads(t *testing.T, path string) {
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	want, err := generalBM25Decode(data)
	require.NoError(t, err)
	got, err := directBM25Decode(data)
	require.NoError(t, err)
	requireSameBM25(t, want, got)
	index := NewFulltextIndexV2WithAnalyzer(nil)
	require.NoError(t, index.Load(path))
	require.Equal(t, 12, index.Count())
	require.Len(t, index.Search("item3", 10), 1)
	_, found := index.FieldProvenance("doc-03")
	require.True(t, found)
}
