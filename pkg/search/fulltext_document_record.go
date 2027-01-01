package search

import (
	"crypto/sha256"
	"math"
	"slices"
	"strings"
	"unique"
	"unsafe"

	"github.com/cespare/xxhash/v2"
	"github.com/vmihailenco/msgpack/v5"
)

// bm25Document is what the word index keeps of a document beside its postings: its
// parts in their order. It holds neither the text nor the spelling of a word, and it
// is never changed, so a reader may use it after the index is unlocked, except for
// the word numbers, which mean the same words only while the document is indexed.
//
// The parts are the document's properties and labels, unless their words are not known
// to be the words of the document. Then there is one part without a name for all of it
// (whole), and a search with limited rights has to read the stored document.
type bm25Document []bm25Part

type bm25Part struct {
	name   unique.Handle[string]
	length uint32 // its words, each occurrence counted
	quick  uint32 // quickSum of its text, for readsAs alone
	digest textDigest
	words  partWords
}

// What a record, each part of it and each different word of a part take in memory. A
// map keeps some of its places free. A word's number takes one to four bytes, as the
// vocabulary grows, and its count one or two.
const (
	bm25RecordBytes   = 64
	bm25PartBytes     = int64(unsafe.Sizeof(bm25Part{}))
	bm25PartWordBytes = 4
)

// textDigest says whether two texts are the same: half of their SHA-256.
type textDigest [16]byte

func digestText(text string) (digest textDigest) {
	sum := sha256.Sum256(unsafe.Slice(unsafe.StringData(text), len(text)))
	copy(digest[:], sum[:])
	return digest
}

// quickSum is a fast checksum of a text. Two texts can have the same one, and somebody
// who wants that can make them, so it decides nothing but readsAs.
func quickSum(text string) uint32 { return uint32(xxhash.Sum64String(text)) }

// bm25NoName is the name of the one part of a document kept as a whole.
var bm25NoName = unique.Make("")

func (d bm25Document) whole() bool { return len(d) == 1 && d[0].name == bm25NoName }

// holds reports whether d was made from exactly these parts.
func (d bm25Document) holds(parts []preparedPart) bool {
	if d.whole() && !wholeText(parts) {
		return d[0].digest == digestText(joinedText(parts))
	}
	return slices.EqualFunc(d, parts, func(kept bm25Part, part preparedPart) bool {
		return kept.digest == part.digest && kept.name.Value() == part.name
	})
}

// readsAs reports whether fields, a node or relationship as it is stored now, are what
// d was made from. It is asked for each hit of a reader who may read every property of
// every document, and only of such a reader: it leaves out a hit whose change the index
// has not taken in yet. Texts that differ and have the same quickSum let this reader see
// a hit that was right a moment ago, and nothing that is hidden. Where a right hides
// something, and at every write, the digest or the stored text decides.
func (d bm25Document) readsAs(fields []FulltextField) bool {
	if d.whole() {
		return d[0].quick == quickSum(joinedText(plainParts(fields)))
	}
	return slices.EqualFunc(d, fields, func(kept bm25Part, field FulltextField) bool {
		return kept.quick == quickSum(field.Text) && kept.name.Value() == field.Name
	})
}

// part returns the kept part with the name and text of part, or nil.
func (d bm25Document) part(part *preparedPart) *bm25Part {
	for i := range d {
		if d[i].digest == part.digest && d[i].name.Value() == part.name {
			return &d[i]
		}
	}
	return nil
}

// partWords are the different words of one part with how often it has each, packed: a
// byte with the widths of a number and of a count, then the numbers in ascending order,
// then the counts. A count stops at the ceiling of a posting.
type partWords string

// packPartWords packs the word numbers in ascending order, one for each occurrence.
func packPartWords(numbers []uint32) partWords {
	if len(numbers) == 0 {
		return ""
	}
	different, highest := 0, 0
	eachRun(numbers, func(_ uint32, count int) {
		different++
		highest = max(highest, count)
	})
	return packWords(different, numbers[len(numbers)-1], highest, func(yield func(uint32, int)) { eachRun(numbers, yield) })
}

func packWords(different int, highest uint32, most int, words func(yield func(number uint32, count int))) partWords {
	width, countWidth := 1, 1
	for highest>>(8*width) != 0 && width < 4 {
		width++
	}
	if most > math.MaxUint8 {
		countWidth = 2
	}
	packed := make([]byte, 1+different*(width+countWidth))
	packed[0] = byte(width<<4 | countWidth)
	number, count := 1, 1+different*width
	words(func(word uint32, times int) {
		for i := width - 1; i >= 0; i-- {
			packed[number+i] = byte(word)
			word >>= 8
		}
		number += width
		times = min(times, math.MaxUint16)
		if countWidth == 2 {
			packed[count] = byte(times >> 8)
			count++
		}
		packed[count] = byte(times)
		count++
	})
	return partWords(packed)
}

// eachRun calls yield with each different number of an ascending list and how often
// the list has it.
func eachRun(numbers []uint32, yield func(number uint32, count int)) {
	for start := 0; start < len(numbers); {
		end := start + 1
		for end < len(numbers) && numbers[end] == numbers[start] {
			end++
		}
		yield(numbers[start], end-start)
		start = end
	}
}

func (w partWords) layout() (width, countWidth, n int) {
	if w == "" {
		return 0, 0, 0
	}
	width, countWidth = int(w[0]>>4), int(w[0]&0x0f)
	return width, countWidth, (len(w) - 1) / (width + countWidth)
}

func bigEndian(packed partWords) (value uint32) {
	for i := range len(packed) {
		value = value<<8 | uint32(packed[i])
	}
	return value
}

func (w partWords) each(yield func(number uint32, count uint16) bool) {
	width, countWidth, n := w.layout()
	counts := 1 + n*width
	for i := range n {
		at, countAt := 1+i*width, counts+i*countWidth
		if !yield(bigEndian(w[at:at+width]), uint16(bigEndian(w[countAt:countAt+countWidth]))) {
			return
		}
	}
}

// count is how often the part has the word.
func (w partWords) count(number uint32) uint16 {
	width, countWidth, n := w.layout()
	low, high := 0, n
	for low < high {
		middle := int(uint(low+high) >> 1)
		at := 1 + middle*width
		switch found := bigEndian(w[at : at+width]); {
		case found < number:
			low = middle + 1
		case found > number:
			high = middle
		default:
			at = 1 + n*width + middle*countWidth
			return uint16(bigEndian(w[at : at+countWidth]))
		}
	}
	return 0
}

// valid reports whether w, read from a file, is a packed list of words of the
// vocabulary that a part of length words can have.
func (w partWords) valid(vocabulary []*bm25TermState, length uint32) bool {
	if w == "" {
		return length == 0
	}
	if width, countWidth := w[0]>>4, w[0]&0x0f; width < 1 || width > 4 || countWidth < 1 || countWidth > 2 {
		return false
	}
	width, countWidth, n := w.layout()
	if n == 0 || len(w) != 1+n*(width+countWidth) {
		return false
	}
	previous, total, capped, ok := int64(-1), uint64(0), false, true
	w.each(func(number uint32, count uint16) bool {
		ok = int64(number) > previous && int(number) < len(vocabulary) && vocabulary[number] != nil && count != 0
		previous = int64(number)
		total += uint64(count)
		capped = capped || count == math.MaxUint16
		return ok
	})
	return ok && (total == uint64(length) || capped && total < uint64(length))
}

// EncodeMsgpack writes a part as the list of its name, length, quick sum, digest and words.
func (p bm25Part) EncodeMsgpack(enc *msgpack.Encoder) error {
	if err := enc.EncodeArrayLen(5); err != nil {
		return err
	}
	if err := enc.EncodeString(p.name.Value()); err != nil {
		return err
	}
	if err := enc.EncodeUint(uint64(p.length)); err != nil {
		return err
	}
	if err := enc.EncodeUint(uint64(p.quick)); err != nil {
		return err
	}
	if err := enc.EncodeBytes(p.digest[:]); err != nil {
		return err
	}
	return enc.EncodeString(string(p.words))
}

// preparedPart is a part of a document that is to be indexed. Its words are taken
// from its text without the index's lock.
type preparedPart struct {
	name   string
	text   string
	digest textDigest
	// words has one entry for each occurrence. A part that is not analyzed was
	// held by the index when it was prepared, and its kept words are used again.
	words    []string
	analyzed bool
}

// prepareParts returns the parts of a document, not yet analyzed.
func prepareParts(fields []FulltextField) []preparedPart {
	parts := plainParts(fields)
	for i := range parts {
		parts[i].digest = digestText(parts[i].text)
	}
	return parts
}

// plainParts are the parts of a document without their digests.
func plainParts(fields []FulltextField) []preparedPart {
	parts := make([]preparedPart, len(fields))
	for i, field := range fields {
		parts[i] = preparedPart{name: field.Name, text: field.Text}
	}
	return parts
}

func preparedWhole(text string, words []string) []preparedPart {
	return []preparedPart{{text: text, digest: digestText(text), words: words, analyzed: true}}
}

func wholeText(parts []preparedPart) bool { return len(parts) == 1 && parts[0].name == "" }

// joinedSize is len(joinedText(parts)).
func joinedSize(parts []preparedPart) int {
	size := max(0, len(parts)-1)
	for i := range parts {
		size += len(parts[i].text)
	}
	return size
}

// joinedText is the text of a document made of parts.
func joinedText(parts []preparedPart) string {
	if len(parts) == 1 {
		return parts[0].text
	}
	var text strings.Builder
	text.Grow(joinedSize(parts))
	for i := range parts {
		if i > 0 {
			text.WriteByte(' ')
		}
		text.WriteString(parts[i].text)
	}
	return text.String()
}

// isJoinedText reports whether text is joinedText(parts).
func isJoinedText(text string, parts []preparedPart) bool {
	for i := range parts {
		var found bool
		if i > 0 {
			if text, found = strings.CutPrefix(text, " "); !found {
				return false
			}
		}
		if text, found = strings.CutPrefix(text, parts[i].text); !found {
			return false
		}
	}
	return text == "" && len(parts) > 0
}

// ownNames reports whether each part has a name and no two have the same.
func ownNames(parts []preparedPart) bool {
	names := make(map[string]struct{}, len(parts))
	for i := range parts {
		names[parts[i].name] = struct{}{}
	}
	_, unnamed := names[""]
	return !unnamed && len(names) == len(parts)
}

// analyzeParts takes the words of the document that joins parts. A part that held,
// the document as the index has it, holds already is not analyzed again.
func (f *FulltextIndexV2) analyzeParts(parts []preparedPart, held bm25Document) []preparedPart {
	analyzer, byWord := normalizeAnalyzer(f.analyzer).(textAnalyzer)
	if !byWord || analyzer.stemTokens != nil || !ownNames(parts) {
		text := joinedText(parts)
		return preparedWhole(text, f.analyze(text))
	}
	// A space ends a word, whatever stands beside it, and each word is stemmed by
	// itself: the words of the parts, one after the other, are those of the document
	// (TestPartsHaveTheWordsOfTheirDocument).
	for i := range parts {
		if part := &parts[i]; held.part(part) == nil {
			part.words, part.analyzed = analyzer.Analyze(part.text), true
		}
	}
	return parts
}

// analyzeText takes the words of text and divides them among fields, if the words of
// the fields, one after the other, are exactly those of the text.
func (f *FulltextIndexV2) analyzeText(text string, fields []FulltextField, held bm25Document) []preparedPart {
	parts := prepareParts(fields)
	if analyzer, byWord := normalizeAnalyzer(f.analyzer).(textAnalyzer); byWord && analyzer.stemTokens == nil && isJoinedText(text, parts) {
		return f.analyzeParts(parts, held)
	}
	words := f.analyze(text)
	whole := preparedWhole(text, words)
	if len(parts) == 0 || !ownNames(parts) {
		return whole
	}
	for i := range parts {
		part := &parts[i]
		part.words, part.analyzed = f.analyze(part.text), true
		if len(part.words) > len(words) || !slices.Equal(part.words, words[:len(part.words)]) {
			return whole
		}
		words = words[len(part.words):]
	}
	if len(words) != 0 {
		return whole
	}
	return parts
}
