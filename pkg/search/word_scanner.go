package search

import (
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// letterPages keeps letterOf every character, 256 characters to a page. A page is read
// from the library when one of its characters is met first.
var letterPages [(utf8.MaxRune + 1) >> 8]atomic.Pointer[[256]rune]

// endsWord is letterOf a character that ends a word.
const endsWord = -1

// letterOf is what a character is in a word, normalized (NFKC) and case-folded:
//   - a letter;
//   - endsWord;
//   - below endsWord, a combining mark that changes nothing before it: the mark, negated;
//   - 0 for one that has to be read with its neighbours: it can join the one before it,
//     or becomes several.
func letterOf(r rune) rune {
	page := letterPages[r>>8].Load()
	if page == nil {
		page = new([256]rune)
		for i := range page {
			page[i] = readLetter(r&^0xff + rune(i))
		}
		letterPages[r>>8].Store(page)
	}
	return page[r&0xff]
}

func readLetter(r rune) rune {
	text := string(r)
	letters := cases.Fold().String(norm.NFKC.String(text))
	letter, size := utf8.DecodeRuneInString(letters)
	switch {
	case !beginsCharacter(text):
		// The library leaves a mark that never composes behind any letter.
		if size == len(letters) && norm.NFKC.QuickSpanString("a"+text) == 1+len(text) {
			return -letter
		}
		return 0
	case !strings.ContainsFunc(letters, func(r rune) bool { return !isBM25WordSeparator(r) }):
		return endsWord
	case size == len(letters):
		return letter
	}
	return 0
}

// beginsCharacter reports whether the first character of text never joins one before it,
// neither as it is written nor normalized.
func beginsCharacter(text string) bool {
	p := norm.NFKC.PropertiesString(text)
	return p.BoundaryBefore() && (p.Decomposition() == nil || norm.NFKC.Properties(p.Decomposition()).BoundaryBefore())
}

// wordScanner cuts texts into words: the one owner of what a word is, whether a text is
// indexed or the words of a question are looked for in it. It keeps its storage from text
// to text.
type wordScanner struct {
	word     []byte
	segments *segmentReader // made when a text needs it
}

// scan calls emit with each word of text, normalized (NFKC) and case-folded, in order,
// with the bytes of text it was read from. The library normalizes and folds a character
// once (letterOf), and not again each time it comes; characters that depend on their
// neighbours go through scanSegments. emit must not keep word.
func (s *wordScanner) scan(text string, emit func(word []byte, start, end int)) {
	word, start := s.word[:0], -1 // the open word
	for pos := 0; pos < len(text); {
		size, letter := 1, rune(endsWord)
		if c := text[pos]; c < utf8.RuneSelf {
			if asciiBM25Word(c) {
				if start < 0 {
					start = pos
				}
				word = append(word, c|0x20) // lower case; a digit has this bit
				pos++
				continue
			}
		} else {
			var r rune
			r, size = utf8.DecodeRuneInString(text[pos:])
			if letter = letterOf(r); size == 1 {
				letter = 0 // broken
			}
			if letter < endsWord {
				// One such mark behind a letter stays as it is; more can change places.
				if before, _ := utf8.DecodeLastRuneInString(text[:pos]); start >= 0 && letterOf(before) > 0 {
					letter = -letter
				} else {
					letter = 0
				}
			}
		}
		switch letter {
		case endsWord:
			if start >= 0 {
				emit(word, start, pos)
				word, start = word[:0], -1
			}
			pos += size
		case 0:
			word, start, pos = s.scanSegments(text, word, start, pos, emit)
		default:
			if start < 0 {
				start = pos
			}
			word = utf8.AppendRune(word, letter)
			pos += size
		}
	}
	if start >= 0 {
		emit(word, start, len(text))
	}
	if s.word = word; cap(word) > maxKeptWord*utf8.UTFMax {
		s.word = nil
	}
	if s.segments != nil {
		s.segments.iter.InitString(norm.NFKC, " ") // it keeps no text
	}
}

// segmentReader is the storage of scanSegments that is kept from text to text. Nothing in
// it grows with a text.
type segmentReader struct {
	iter   norm.Iter
	fold   cases.Caser
	folded [64]byte
}

type heldWord struct {
	word  string
	start int
}

// scanSegments goes on for scan at text[pos:], up to the next character that is known by
// itself, and returns the open word and where it stopped. It normalizes segment by
// segment (norm.Iter), so that each word keeps its bytes of text: a word from a segment
// that NFKC splits ("½" is "1⁄2") gets that whole segment.
func (s *wordScanner) scanSegments(text string, word []byte, start, pos int, emit func(word []byte, start, end int)) ([]byte, int, int) {
	if !beginsCharacter(text[pos:]) {
		// The character it belongs to is read again with it.
		for joined := true; joined && pos > 0; {
			r, size := utf8.DecodeLastRuneInString(text[:pos])
			pos -= size
			letter := letterOf(r)
			if joined = letter < endsWord; joined {
				letter = -letter
			}
			if letter > 0 && start >= 0 {
				word = word[:len(word)-utf8.RuneLen(letter)]
			}
			if start == pos {
				start = -1
			}
		}
	}
	if s.segments == nil {
		s.segments = &segmentReader{fold: cases.Fold()}
	}
	b := s.segments
	// The iterator can return part of a segment's output before it moves
	// past the segment ("½"): words read from it wait until it moves, and
	// end there.
	var few [4]heldWord
	held := few[:0]
	from, end := pos, pos // where the open word ends, or -1 while that is not known
	b.iter.InitString(norm.NFKC, text[from:])
	for {
		segmentStart := pos
		segment := b.iter.Next()
		pos = from + b.iter.Pos()
		var out []byte
		if n, _, err := b.fold.Transform(b.folded[:], segment, true); err == nil {
			out = b.folded[:n]
		} else {
			out = b.fold.Bytes(segment)
		}
		advanced := pos > segmentStart
		if advanced {
			// What was held precedes this segment's words.
			for _, h := range held {
				emit([]byte(h.word), h.start, pos)
			}
			held = held[:0]
			if start >= 0 && end < 0 {
				end = pos
			}
		}
		for index := 0; index < len(out); {
			letter, size := utf8.DecodeRune(out[index:])
			index += size
			if isBM25WordSeparator(letter) {
				if start >= 0 {
					if end < 0 {
						held = append(held, heldWord{word: string(word), start: start})
					} else {
						emit(word, start, end)
					}
					word, start = word[:0], -1
				}
				continue
			}
			if start < 0 {
				start = segmentStart
			}
			word = utf8.AppendRune(word, letter)
			if advanced {
				end = pos
			} else {
				end = -1
			}
		}
		if pos == len(text) {
			return word, start, pos
		}
		if advanced {
			if r, size := utf8.DecodeRuneInString(text[pos:]); r < utf8.RuneSelf || size > 1 && letterOf(r) >= endsWord && letterOf(r) != 0 {
				return word, start, pos
			}
		}
	}
}

const (
	// maxStemsBytes bounds the stems a termReader keeps, about 40,000 words. It then
	// starts anew: the words that are frequent are soon known again.
	maxStemsBytes = 4 << 20
	// stemPlaceBytes is what a map takes for the place of a word and its stem, with the
	// places it leaves free, and stemTextBytes what the two take beyond their letters.
	stemPlaceBytes = 64
	stemTextBytes  = 16
	// maxKeptWord is the longest word whose stem is kept, in bytes. A longer one is data,
	// or a sentence of a language written without spaces: it does not come again.
	maxKeptWord = 256
)

// termReader reads the terms of texts for one analyzer. It keeps the stems of the words it
// has met, in copies of its own, and no text. It serves one goroutine at a time.
type termReader struct {
	stem func(string) string // nil without a stemmer
	// keepsEmpty says what an empty stem means: a word like any other, or none.
	keepsEmpty bool

	stems   map[string]string
	size    int // the bytes stems takes
	places  int // the most words stems has held: it keeps their places when it is cleared
	scanner wordScanner
}

// read calls visit with each term of text that is wanted, or with every one if wanted is
// nil, in order, with the bytes of text it was read from.
func (t *termReader) read(text string, wanted map[string]*queryTerm, visit func(term string, start, end int)) {
	t.scanner.scan(text, func(word []byte, start, end int) {
		var term string
		switch {
		case t.stem != nil:
			if term = t.stemOf(word); term == "" && !t.keepsEmpty || wanted != nil && wanted[term] == nil {
				return
			}
		case wanted != nil:
			query := wanted[string(word)]
			if query == nil {
				return
			}
			term = query.term
		case string(word) == text[start:end]:
			term = text[start:end]
		default:
			term = string(word)
		}
		visit(term, start, end)
	})
}

func (t *termReader) stemOf(word []byte) string {
	stem, known := t.stems[string(word)]
	if known {
		return stem
	}
	own := string(word)
	stem = t.stem(own)
	if len(own) > maxKeptWord || len(stem) > maxKeptWord {
		return stem
	}
	if t.stems == nil {
		t.stems = make(map[string]string)
	} else if t.size >= maxStemsBytes {
		clear(t.stems)
		t.size = t.places * stemPlaceBytes
	}
	t.stems[own] = stem
	t.size += stemTextBytes + len(own) + len(stem)
	if len(t.stems) > t.places {
		t.places++
		t.size += stemPlaceBytes
	}
	return stem
}

// countWords is about how many words a text has: as many, if it is ASCII.
func countWords(text string) (count int) {
	inWord := false
	for i := 0; i < len(text); i++ {
		word := text[i] >= utf8.RuneSelf || asciiBM25Word(text[i])
		if word && !inWord {
			count++
		}
		inWord = word
	}
	return count
}
