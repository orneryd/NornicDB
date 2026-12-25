package search

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"unsafe"
)

// bm25SnapshotReader reads what bm25V2Snapshot.EncodeMsgpack writes. A snapshot
// holds one entry for each word of each document, twice (postings and fields), so
// the reader goes through the bytes itself instead of having the general decoder
// look up the type of every entry. The caller checks version, integrity trailer
// and structure.
type bm25SnapshotReader struct {
	in    *bufio.Reader
	left  int64  // bytes the file can still hold: no announced length may exceed it
	long  []byte // a string that does not fit the buffer of in
	words []byte // the words of one field, joined
	ends  []uint32
	times []uint16
}

var errBM25Encoding = errors.New("BM25 snapshot: value of an unexpected kind")

// bm25LongPart is how much of a long string is read at a time.
const bm25LongPart = 1 << 20

const bm25Nil = 0xc0

// uint reads a big-endian number of size bytes.
func (d *bm25SnapshotReader) uint(size int) (uint64, error) {
	raw, err := d.bytes(size)
	if err != nil {
		return 0, err
	}
	var value uint64
	for _, b := range raw {
		value = value<<8 | uint64(b)
	}
	return value, nil
}

func (d *bm25SnapshotReader) byte() (byte, error) {
	d.left--
	code, err := d.in.ReadByte()
	if err != nil {
		return 0, io.ErrUnexpectedEOF
	}
	return code, nil
}

// bytes returns the next size bytes, valid until the next read.
func (d *bm25SnapshotReader) bytes(size int) ([]byte, error) {
	if d.left -= int64(size); size < 0 || d.left < 0 {
		return nil, io.ErrUnexpectedEOF
	}
	if size <= d.in.Size() {
		raw, err := d.in.Peek(size)
		if err != nil {
			return nil, io.ErrUnexpectedEOF
		}
		_, err = d.in.Discard(size)
		return raw, err
	}
	d.long = d.long[:0]
	for len(d.long) < size {
		start := len(d.long)
		part := min(size-start, bm25LongPart)
		d.long = append(d.long, make([]byte, part)...)
		if _, err := io.ReadFull(d.in, d.long[start:]); err != nil {
			return nil, io.ErrUnexpectedEOF
		}
	}
	return d.long, nil
}

func (d *bm25SnapshotReader) number() (int64, error) {
	code, err := d.byte()
	switch {
	case err != nil:
		return 0, err
	case code <= 0x7f || code >= 0xe0:
		return int64(int8(code)), nil
	case code == bm25Nil:
		return 0, nil
	case code >= 0xcc && code <= 0xcf: // unsigned, 1 to 8 bytes
		value, err := d.uint(1 << (code - 0xcc))
		return int64(value), err
	case code >= 0xd0 && code <= 0xd3: // signed, 1 to 8 bytes
		size := 1 << (code - 0xd0)
		value, err := d.uint(size)
		unused := 64 - 8*size
		return int64(value<<unused) >> unused, err
	}
	return 0, errBM25Encoding
}

func (d *bm25SnapshotReader) float() (float64, error) {
	code, err := d.byte()
	if err != nil {
		return 0, err
	}
	if code != 0xcb {
		return 0, errBM25Encoding
	}
	bits, err := d.uint(8)
	return math.Float64frombits(bits), err
}

// length reads the length of a list (short form 0x90, long forms from 0xdc) or a
// map (0x80, 0xde); -1 is nil. Each element takes at least one byte.
func (d *bm25SnapshotReader) length(short, long byte) (int, error) {
	code, err := d.byte()
	size := uint64(code & 0x0f)
	switch {
	case err != nil:
		return 0, err
	case code == bm25Nil:
		return -1, nil
	case code == long || code == long+1:
		if size, err = d.uint(2 << (code - long)); err != nil {
			return 0, err
		}
	case code&0xf0 != short:
		return 0, errBM25Encoding
	}
	if int64(size) > d.left {
		return 0, io.ErrUnexpectedEOF
	}
	return int(size), nil
}

// reserve is how many of n announced elements, each of size bytes in memory, to
// make room for at once: no more than the rest of the file would fill.
func (d *bm25SnapshotReader) reserve(n int, size uintptr) int {
	return min(n, int(d.left/int64(size)))
}

// text returns the bytes of a string, valid until the next read.
func (d *bm25SnapshotReader) text() ([]byte, error) {
	code, err := d.byte()
	switch {
	case err != nil:
		return nil, err
	case code == bm25Nil:
		return nil, nil
	case code&0xe0 == 0xa0:
		return d.bytes(int(code & 0x1f))
	case code >= 0xd9 && code <= 0xdb:
		size, err := d.uint(1 << (code - 0xd9))
		if err != nil {
			return nil, err
		}
		return d.bytes(int(size))
	}
	return nil, errBM25Encoding
}

func (d *bm25SnapshotReader) string() (string, error) {
	raw, err := d.text()
	return string(raw), err
}

// key reads the name of a member of an entry; all of them have one letter. Any
// other name is 0, a member this version does not know.
func (d *bm25SnapshotReader) key() (byte, error) {
	name, err := d.text()
	if err != nil || len(name) != 1 {
		return 0, err
	}
	return name[0], nil
}

// skip passes over a value of a member this version does not know.
func (d *bm25SnapshotReader) skip() error { return d.skipNested(8) }

func (d *bm25SnapshotReader) skipNested(depth int) error {
	next, err := d.in.Peek(1)
	if err != nil {
		return io.ErrUnexpectedEOF
	}
	n := 0
	switch code := next[0]; {
	case depth == 0:
		return errBM25Encoding
	case code&0xf0 == 0x90 || code == 0xdc || code == 0xdd:
		n, err = d.length(0x90, 0xdc)
	case code&0xf0 == 0x80 || code == 0xde || code == 0xdf:
		n, err = d.length(0x80, 0xde)
		n *= 2
	case code&0xe0 == 0xa0 || code >= 0xd9 && code <= 0xdb:
		_, err = d.text()
	case code == 0xc2 || code == 0xc3: // false, true
		_, err = d.byte()
	case code == 0xca || code == 0xcb: // floats of 4 and 8 bytes
		_, err = d.bytes(1 + 4<<(code-0xca))
	case code >= 0xd4 && code <= 0xd8: // extension: its type and 1 to 16 bytes
		_, err = d.bytes(2 + 1<<(code-0xd4))
	case code >= 0xc4 && code <= 0xc9: // binary, or extension with its type, and their length
		var size uint64
		if _, err = d.byte(); err == nil {
			size, err = d.uint(1 << ((code - 0xc4) % 3))
		}
		if code >= 0xc7 {
			size++
		}
		if err == nil {
			_, err = d.bytes(int(size))
		}
	default:
		_, err = d.number()
	}
	for i := 0; i < n && err == nil; i++ {
		err = d.skipNested(depth - 1)
	}
	return err
}

func bm25ReadList[T any](d *bm25SnapshotReader, element func() (T, error)) ([]T, error) {
	n, err := d.length(0x90, 0xdc)
	if err != nil || n < 0 {
		return nil, err
	}
	var zero T
	out := make([]T, 0, d.reserve(n, unsafe.Sizeof(zero)))
	for range n {
		value, err := element()
		if err != nil {
			return nil, err
		}
		out = append(out, value)
	}
	return out, nil
}

func bm25ReadMap[T any](d *bm25SnapshotReader, element func() (T, error)) (map[string]T, error) {
	n, err := d.length(0x80, 0xde)
	if err != nil || n < 0 {
		return nil, err
	}
	var zero T
	out := make(map[string]T, d.reserve(n, unsafe.Sizeof("")+unsafe.Sizeof(zero)))
	for range n {
		key, err := d.string()
		if err != nil {
			return nil, err
		}
		if out[key], err = element(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func (d *bm25SnapshotReader) uint32() (uint32, error) {
	value, err := d.number()
	return uint32(value), err
}

// posting reads {"d": document number, "t": frequency}. The writer puts every one
// of them in the same 13 bytes, and there is one for each word of each document, so
// these are read at once. 70 MB of text take 2.1 to 2.5 s that way, and 3.1 to 3.6 s
// member by member, as a posting in any other form is read.
func (d *bm25SnapshotReader) posting() (bm25Posting, error) {
	if raw, _ := d.in.Peek(13); len(raw) == 13 && raw[0] == 0x82 && raw[1] == 0xa1 && raw[2] == 'd' && raw[3] == 0xce &&
		raw[8] == 0xa1 && raw[9] == 't' && raw[10] == 0xcd {
		posting := bm25Posting{DocNum: binary.BigEndian.Uint32(raw[4:]), TF: binary.BigEndian.Uint16(raw[11:])}
		_, err := d.bytes(13)
		return posting, err
	}
	return d.postingByMembers()
}

func (d *bm25SnapshotReader) postingByMembers() (posting bm25Posting, err error) {
	err = d.members(func(key byte) (err error) {
		var value int64
		switch key {
		case 'd':
			posting.DocNum, err = d.uint32()
		case 't':
			value, err = d.number()
			posting.TF = uint16(value)
		default:
			err = d.skip()
		}
		return err
	})
	return posting, err
}

// members reads an entry member by member.
func (d *bm25SnapshotReader) members(member func(key byte) error) error {
	n, err := d.length(0x80, 0xde)
	for i := 0; i < n && err == nil; i++ {
		var key byte
		if key, err = d.key(); err == nil {
			err = member(key)
		}
	}
	return err
}

func (d *bm25SnapshotReader) term() (*bm25TermState, error) {
	if next, err := d.in.Peek(1); err == nil && next[0] == bm25Nil {
		_, err = d.byte()
		return nil, err
	}
	state := &bm25TermState{}
	return state, d.members(func(key byte) (err error) {
		switch key {
		case 'p':
			state.Postings, err = bm25ReadList(d, d.posting)
		case 'i':
			state.IDF, err = d.float()
		default:
			err = d.skip()
		}
		return err
	})
}

// fieldTerms reads a list of {"t": word, "f": frequency}. The words are collected
// first, since their number and joint length decide how they are kept.
func (d *bm25SnapshotReader) fieldTerms() (bm25Terms, error) {
	n, err := d.length(0x90, 0xdc)
	if err != nil || n < 0 {
		return bm25Terms{}, err
	}
	d.words, d.ends, d.times = d.words[:0], d.ends[:0], d.times[:0]
	var times int64
	member := func(key byte) (err error) {
		var word []byte
		switch key {
		case 't':
			word, err = d.text()
			d.words = append(d.words, word...)
		case 'f':
			times, err = d.number()
		default:
			err = d.skip()
		}
		return err
	}
	for range n {
		times = 0
		if err := d.members(member); err != nil {
			return bm25Terms{}, err
		}
		d.ends, d.times = append(d.ends, uint32(len(d.words))), append(d.times, uint16(times))
	}
	words, start := string(d.words), uint32(0)
	if compactTermsFit(n, len(words)) {
		var b fieldTermBuilder
		b.init(n, len(words))
		for i, end := range d.ends {
			b.add(words[start:end], int(d.times[i]))
			start = end
		}
		return b.finish(), nil
	}
	entries := make([]bm25FieldFrequency, n)
	for i, end := range d.ends {
		entries[i] = bm25FieldFrequency{Term: words[start:end], Frequency: d.times[i]}
		start = end
	}
	return plainTerms(entries), nil
}

func (d *bm25SnapshotReader) field() (field bm25Field, err error) {
	err = d.members(func(key byte) (err error) {
		switch key {
		case 'n':
			field.Name, err = d.string()
		case 'l':
			field.Length, err = d.uint32()
		case 't':
			field.Terms, err = d.fieldTerms()
		default:
			err = d.skip()
		}
		return err
	})
	return field, err
}

func (d *bm25SnapshotReader) fieldDocument() (document bm25FieldDocument, err error) {
	err = d.members(func(key byte) (err error) {
		if key == 'f' {
			document.Fields, err = bm25ReadList(d, d.field)
			return err
		}
		return d.skip()
	})
	return document, err
}

func (d *bm25SnapshotReader) snapshot(s *bm25V2Snapshot) error {
	n, err := d.length(0x80, 0xde)
	for i := 0; i < n && err == nil; i++ {
		var name string
		if name, err = d.string(); err != nil {
			return err
		}
		var value int64
		switch name {
		case "v":
			s.Version, err = d.string()
		case "docs":
			s.Documents, err = bm25ReadMap(d, d.string)
		case "doc_id_to_num":
			s.DocIDToNum, err = bm25ReadMap(d, d.uint32)
		case "doc_num_to_id":
			s.DocNumToID, err = bm25ReadList(d, d.string)
		case "doc_lengths":
			s.DocLengths, err = bm25ReadList(d, d.uint32)
		case "terms":
			s.TermIndex, err = bm25ReadMap(d, d.term)
		case "lexicon":
			s.Lexicon, err = bm25ReadList(d, d.string)
		case "avg_doc_len":
			s.AvgDocLength, err = d.float()
		case "doc_count":
			value, err = d.number()
			s.DocCount = int(value)
		case "total_doc_len":
			s.TotalDocLength, err = d.number()
		case "fields":
			s.FieldDocuments, err = bm25ReadMap(d, d.fieldDocument)
		default:
			err = d.skip()
		}
	}
	return err
}
