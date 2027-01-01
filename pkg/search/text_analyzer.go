package search

import (
	"fmt"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/search/stemmer"
)

const bm25TokenizerVersion = "unicode-nfkc-casefold-v1"

// AnalyzerFingerprint identifies the tokenization and stemming contract used
// to build a BM25 index.
type AnalyzerFingerprint struct {
	Tokenizer         string
	StemmerID         string
	StemmerAPIVersion int
	StemmerVersion    string
	StemmerSHA256     string
}

// BuildSettings renders the stable persisted-index compatibility fragment.
func (f AnalyzerFingerprint) BuildSettings() string {
	stemmerID := f.StemmerID
	if stemmerID == "" {
		stemmerID = stemmer.NoneID
	}
	stemmerAPI := "none"
	if f.StemmerAPIVersion > 0 {
		stemmerAPI = fmt.Sprintf("%d", f.StemmerAPIVersion)
	}
	stemmerVersion := f.StemmerVersion
	if stemmerVersion == "" {
		stemmerVersion = stemmer.NoneID
	}
	stemmerDigest := f.StemmerSHA256
	if stemmerDigest == "" {
		stemmerDigest = stemmer.NoneID
	}
	return fmt.Sprintf("tokenizer=%s;stemmer=%s;stemmer_api=%s;stemmer_version=%s;stemmer_sha256=%s",
		f.Tokenizer, stemmerID, stemmerAPI, stemmerVersion, stemmerDigest)
}

// Analyzer converts text into BM25 terms.
type Analyzer interface {
	Analyze(text string) []string
	Fingerprint() AnalyzerFingerprint
}

type textAnalyzer struct {
	fingerprint AnalyzerFingerprint
	stemTokens  func([]string) []string // of a stemmer without Stem
	readers     *sync.Pool              // of *termReader, with Stem
}

func newTextAnalyzer(fingerprint AnalyzerFingerprint, stem func(string) string, keepsEmpty bool) textAnalyzer {
	return textAnalyzer{fingerprint: fingerprint, readers: &sync.Pool{New: func() any {
		return &termReader{stem: stem, keepsEmpty: keepsEmpty}
	}}}
}

var defaultTextAnalyzer = newTextAnalyzer(AnalyzerFingerprint{
	Tokenizer:         bm25TokenizerVersion,
	StemmerID:         stemmer.NoneID,
	StemmerAPIVersion: 0,
	StemmerVersion:    stemmer.NoneID,
	StemmerSHA256:     stemmer.NoneID,
}, nil, false)

// DefaultTextAnalyzer returns NornicDB's language-neutral BM25 analyzer.
func DefaultTextAnalyzer() Analyzer { return defaultTextAnalyzer }

// NewStemmedTextAnalyzer returns a BM25 analyzer backed by a registered stemmer. It
// asks reg.Stem for a word once and remembers the answer for the texts that follow.
// reg.StemTokens is used only without Stem. A stemmer that has it has empty stems in its
// indexes, as StemTokens returns them; they stay, so that no index has to be built anew.
func NewStemmedTextAnalyzer(reg stemmer.Registration) Analyzer {
	analyzer := newTextAnalyzer(AnalyzerFingerprint{
		Tokenizer:         bm25TokenizerVersion,
		StemmerID:         reg.ID,
		StemmerAPIVersion: reg.APIVersion,
		StemmerVersion:    reg.Version,
		StemmerSHA256:     reg.Digest,
	}, reg.Stem, reg.StemTokens != nil)
	if reg.Stem == nil {
		analyzer.stemTokens = reg.StemTokens
	}
	return analyzer
}

func normalizeAnalyzer(analyzer Analyzer) Analyzer {
	if analyzer == nil {
		return DefaultTextAnalyzer()
	}
	return analyzer
}

func (a textAnalyzer) Fingerprint() AnalyzerFingerprint {
	fp := a.fingerprint
	if fp.Tokenizer == "" {
		fp.Tokenizer = bm25TokenizerVersion
	}
	if fp.StemmerID == "" {
		fp.StemmerID = stemmer.NoneID
	}
	if fp.StemmerVersion == "" {
		fp.StemmerVersion = stemmer.NoneID
	}
	if fp.StemmerSHA256 == "" {
		fp.StemmerSHA256 = stemmer.NoneID
	}
	return fp
}

func asciiBM25Word(c byte) bool {
	letter := c | 0x20
	return ('a' <= letter && letter <= 'z') || ('0' <= c && c <= '9')
}

func isBM25WordSeparator(c rune) bool {
	if c < utf8.RuneSelf {
		return !asciiBM25Word(byte(c))
	}
	return !unicode.IsLetter(c) && !unicode.IsDigit(c) && !unicode.IsMark(c)
}

func (a textAnalyzer) Analyze(text string) []string {
	words := make([]string, 0, countWords(text))
	a.read(text, nil, func(term string, _, _ int) { words = append(words, term) })
	if a.stemTokens != nil && len(words) > 0 {
		return a.stemTokens(words)
	}
	return words
}

// read calls visit with each term of text that is wanted (nil: every one), in order, with
// the bytes of text it was read from. A reader that a stemmer's panic has left halfway is
// not used again.
func (a textAnalyzer) read(text string, wanted map[string]*queryTerm, visit func(term string, start, end int)) {
	reader := a.readers.Get().(*termReader)
	reader.read(text, wanted, visit)
	a.readers.Put(reader)
}

// locatedTerm is one BM25 term of a text with the [start, end) bytes of the
// text it was read from.
type locatedTerm struct {
	term       string
	start, end int
}

// locatingAnalyzer is an Analyzer that can also say where in a text each
// of its terms was read, for a hit's term matches (#1060).
type locatingAnalyzer interface {
	locateIn(text string, terms map[string]*queryTerm, visit func(term *queryTerm, start, end int))
}

// queryTerm is one analyzed query term whose occurrences a search reports.
type queryTerm struct {
	term  string
	idf   float64 // its BM25 weight: higher for a rarer term
	index int     // its position among the query's distinct terms
}

// locateIn calls visit with each occurrence in text of a term in terms, in order, with
// the bytes of text it was read from.
func (a textAnalyzer) locateIn(text string, terms map[string]*queryTerm, visit func(term *queryTerm, start, end int)) {
	if a.stemTokens == nil {
		a.read(text, terms, func(term string, start, end int) { visit(terms[term], start, end) })
		return
	}
	var words []string
	var places []locatedTerm
	a.read(text, nil, func(word string, start, end int) {
		words, places = append(words, word), append(places, locatedTerm{start: start, end: end})
	})
	if len(words) == 0 {
		return
	}
	stems := a.stemTokens(words)
	if len(stems) != len(places) {
		return // nobody can say where one of them was read
	}
	for i, stem := range stems {
		if term, ok := terms[stem]; ok {
			visit(term, places[i].start, places[i].end)
		}
	}
}

func analyzerFingerprint(analyzer Analyzer) AnalyzerFingerprint {
	return normalizeAnalyzer(analyzer).Fingerprint()
}
