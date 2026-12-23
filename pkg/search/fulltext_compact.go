package search

import (
	"math"
	"strings"

	"github.com/vmihailenco/msgpack/v5"
)

// bm25Terms is immutable once published. Small fields, large spellings
// and custom analyzers keep the original slice. Ordinary fields share a
// single spelling string with four bytes of metadata per distinct term.
type bm25Terms struct {
	plain   *[]bm25FieldFrequency
	n       int
	compact *compactFieldTerms
}

type compactFieldTerms struct {
	spelling string
	terms    []fieldTermOffset
}

type fieldTermOffset struct {
	end       uint16 // exclusive byte offset into spelling
	frequency uint16
}

func plainTerms(entries []bm25FieldFrequency) bm25Terms {
	if entries == nil {
		return bm25Terms{}
	}
	return bm25Terms{plain: &entries, n: len(entries)}
}

func (t bm25Terms) entries() []bm25FieldFrequency {
	if t.plain == nil {
		return nil
	}
	return *t.plain
}

func compactTermsFit(n, size int) bool {
	return n >= 8 && n <= math.MaxUint16 && size >= 0 && size <= math.MaxUint16
}

func (t bm25Terms) count() int { return t.n }

func (t bm25Terms) at(i int) bm25FieldFrequency {
	c := t.compact
	if c == nil {
		return (*t.plain)[i]
	}
	var start uint16
	if i > 0 {
		start = c.terms[i-1].end
	}
	entry := c.terms[i]
	return bm25FieldFrequency{Term: c.spelling[start:entry.end], Frequency: entry.frequency}
}

// The caller has checked the combined spelling length before narrowing it.
type fieldTermBuilder struct {
	text    strings.Builder
	offsets []fieldTermOffset
}

func (b *fieldTermBuilder) init(n, size int) {
	b.text.Grow(size)
	b.offsets = make([]fieldTermOffset, 0, n)
}

func (b *fieldTermBuilder) add(term string, count int) bool {
	b.text.WriteString(term)
	b.offsets = append(b.offsets, fieldTermOffset{uint16(b.text.Len()), uint16(minInt(count, math.MaxUint16))})
	return true
}

func (b *fieldTermBuilder) finish() bm25Terms {
	return bm25Terms{n: len(b.offsets), compact: &compactFieldTerms{b.text.String(), b.offsets}}
}

// EncodeMsgpack emits the existing array of term maps, never the private
// block. Stream one entry at a time so saving cannot expand the corpus.
func (t bm25Terms) EncodeMsgpack(enc *msgpack.Encoder) error {
	if t.compact == nil {
		return enc.Encode(t.entries())
	}
	n := t.count()
	if err := enc.EncodeArrayLen(n); err != nil {
		return err
	}
	var term bm25FieldFrequency
	for i := range n {
		term = t.at(i)
		if err := enc.Encode(&term); err != nil {
			return err
		}
	}
	return nil
}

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
