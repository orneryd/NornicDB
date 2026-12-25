// Package search provides full-text indexing with BM25 scoring.
package search

import (
	"cmp"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"iter"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/internal/idorder"
	"github.com/orneryd/nornicdb/pkg/envutil"
)

// BM25 parameters (standard values)
const (
	bm25K1              = 1.2  // Term frequency saturation
	bm25B               = 0.75 // Length normalization
	bm25AnalyzerVersion = bm25TokenizerVersion
)

// bm25V2FormatVersion is the semver written into saved BM25 index files.
// On load, a file whose version is not equal to this is not loaded (caller rebuilds).
// Integrity trailer format: Codex NOR-283 lane, 29 October 2026.
// 2.3.0 adds the optional per-document field provenance section
// (bm25V2Snapshot.FieldDocuments) that IndexFields stores. A 2.2.0 checkpoint
// has no provenance, so it is not loaded: its rebuild re-indexes the corpus and
// only IndexFields restores provenance.
// 2.4.0 rebuilds checkpoints that could retain obsolete field boundaries
// after a live node update with unchanged concatenated text.
const bm25V2FormatVersion = "2.4.0"

const (
	bm25PrefixWeight           = 0.8
	bm25SparseMinDocSlots      = 100_000
	bm25DenseMinPostingVisits  = 4096
	bm25DenseDensityDivisor    = 8
	bm25MaxPooledDenseDocSlots = 1 << 20
	bm25MaxPooledSparseScores  = 4096
)

type bm25Posting struct {
	DocNum uint32 `msgpack:"d"`
	TF     uint16 `msgpack:"t"`
}

type bm25TermState struct {
	Postings []bm25Posting `msgpack:"p"`
	IDF      float64       `msgpack:"i"`
	// dead counts postings of removed documents still in Postings. Removing
	// a document only counts its postings dead (its docLengths entry becomes
	// 0, which scoring skips); a term's list is compacted once half of it is
	// dead, so removing N documents that share a term costs O(N) instead of
	// copying the list per removal (O(N²), #826). Not persisted: snapshots
	// write live postings only.
	dead int
	// lastRetiredSlot deduplicates terms across fields during a removal.
	// Slots are append-only for this index generation. Zero means unseen.
	// Like dead, this is local to the live postings and is never persisted.
	lastRetiredSlot uint64
}

// liveDocumentFrequency is the number of live documents holding the term.
func (st *bm25TermState) liveDocumentFrequency() int {
	return len(st.Postings) - st.dead
}

// compactLocked drops the postings of removed documents (docLengths 0, or no
// docLengths entry).
func (st *bm25TermState) compactLocked(docLengths []uint32) {
	live := st.Postings[:0]
	for _, posting := range st.Postings {
		if int(posting.DocNum) < len(docLengths) && docLengths[posting.DocNum] != 0 {
			live = append(live, posting)
		}
	}
	clear(st.Postings[len(live):])
	st.Postings = live
	st.dead = 0
}

// FulltextIndexV2 provides BM25-based full-text search.
// It stores compact postings (docNum/tf) and uses bounded prefix expansion + top-k scoring.
type FulltextIndexV2 struct {
	savedFiles *savedFiles // nil writes and reads files as they are
	mu         sync.RWMutex

	documents map[string]string
	// An edited document has an empty flat slot until checkpoint promotion.
	edits map[string]*bm25DocumentEdit

	docIDToNum         map[string]uint32
	docNumToID         []string
	docLengths         []uint32
	docIDsLexicalByNum bool
	// slotGeneration changes when document slots are renumbered (Clear, Load).
	// Within one generation a slot belongs to one document ID.
	slotGeneration uint64

	termIndex map[string]*bm25TermState
	lexicon   []string
	// lexicon is rebuilt lazily because maintaining a sorted slice on every new
	// term makes vocabulary growth quadratic. Exact-term search uses termIndex;
	// only prefix expansion and persistence require the sorted snapshot.
	lexiconDirty bool

	avgDocLength   float64
	docCount       int
	totalDocLength int64

	version          uint64
	persistedVersion uint64
	// persistedDigest names the file of persistedVersion: it is that file's
	// integrity trailer. Zero until one was saved or loaded.
	persistedDigest  uint64
	queryPlanCache   sync.Map
	scoreScratchPool sync.Pool

	maxPrefixExpansions int
	minPrefixLength     int
	analyzer            Analyzer

	// fieldDocuments holds the opt-in per-field analyzed provenance that
	// IndexFields stores, keyed by document ID. Values are replaced whole and
	// never mutated in place, so a snapshot keeps a stable view. No scoring
	// path reads it: the global postings and unrestricted Search stay exactly
	// as Index leaves them.
	fieldDocuments map[string]bm25FieldDocument
}

// NewFulltextIndexV2WithAnalyzer creates a full-text search index with the supplied analyzer.
// A nil analyzer selects the default analyzer.
func NewFulltextIndexV2WithAnalyzer(analyzer Analyzer) *FulltextIndexV2 {
	maxPrefixExpansions := envutil.GetInt("NORNICDB_BM25_PREFIX_MAX_EXPANSIONS", 0)
	if maxPrefixExpansions < 0 {
		maxPrefixExpansions = 0
	}
	minPrefixLength := envutil.GetInt("NORNICDB_BM25_PREFIX_MIN_LEN", 3)
	if minPrefixLength < 1 {
		minPrefixLength = 1
	}
	return &FulltextIndexV2{
		documents:           make(map[string]string),
		docIDToNum:          make(map[string]uint32),
		termIndex:           make(map[string]*bm25TermState),
		docIDsLexicalByNum:  true,
		maxPrefixExpansions: maxPrefixExpansions,
		minPrefixLength:     minPrefixLength,
		analyzer:            normalizeAnalyzer(analyzer),
	}
}

func (f *FulltextIndexV2) IsDirty() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.version != f.persistedVersion
}

func (f *FulltextIndexV2) markDirtyLocked() {
	f.version++
	f.queryPlanCache.Clear()
}

// savedDigest names the file that holds the index exactly as it is, or is empty.
func (f *FulltextIndexV2) savedDigest() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if f.version != f.persistedVersion || f.persistedDigest == 0 {
		return ""
	}
	return strconv.FormatUint(f.persistedDigest, 16)
}

func (f *FulltextIndexV2) markPersisted(version, digest uint64) {
	f.mu.Lock()
	if f.version == version {
		f.persistedVersion, f.persistedDigest = version, digest
	}
	f.mu.Unlock()
}

func (f *FulltextIndexV2) Count() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.docCount
}

// documentIDs are the IDs of all indexed documents, in no order.
func (f *FulltextIndexV2) documentIDs() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	ids := make([]string, 0, len(f.docIDToNum))
	for id := range f.docIDToNum {
		ids = append(ids, id)
	}
	return ids
}

func (f *FulltextIndexV2) GetDocument(id string) (string, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.documentTextLocked(id)
}

func (f *FulltextIndexV2) Clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.docCount == 0 && len(f.documents) == 0 && len(f.termIndex) == 0 && len(f.fieldDocuments) == 0 {
		return
	}
	f.edits = nil
	f.documents = make(map[string]string)
	f.docIDToNum = make(map[string]uint32)
	f.docNumToID = nil
	f.docLengths = nil
	f.slotGeneration++
	f.docIDsLexicalByNum = true
	f.termIndex = make(map[string]*bm25TermState)
	f.fieldDocuments = nil
	f.lexicon = nil
	f.lexiconDirty = false
	f.docCount = 0
	f.totalDocLength = 0
	f.avgDocLength = 0
	f.markDirtyLocked()
}

// Index adds or updates a document. When prepared is false, it analyzes text
// itself and ignores terms and frequency. When prepared is true, those inputs
// must contain the analyzer's tokens and their frequencies for the text.
func (f *FulltextIndexV2) Index(id, text string, terms []string, frequency map[string]int, prepared bool) {
	if id == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	dirty := f.applyDocumentLocked(id, text, terms, maps.All(frequency), prepared)
	f.updateAvgDocLengthLocked()
	if dirty {
		f.markDirtyLocked()
	}
}

// FulltextBatchEntry is one (id, text) pair for IndexBatch.
type FulltextBatchEntry struct {
	ID     string
	Text   string
	Fields []FulltextField
}

// IndexBatch adds or updates many documents under one lock and updates
// avgDocLength once at the end. Use this during bulk build to reduce lock
// contention and avoid O(N) avg updates.
func (f *FulltextIndexV2) IndexBatch(entries []FulltextBatchEntry) {
	if len(entries) == 0 {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	dirty := false
	for _, entry := range entries {
		if entry.ID == "" {
			continue
		}
		terms := f.analyze(entry.Text)
		provenance, composable := f.composeFieldProvenance(entry.Fields, terms, false, f.fieldDocuments[entry.ID])
		if f.applyDocumentLocked(entry.ID, entry.Text, terms, maps.All(termFrequencies(terms)), true) {
			dirty = true
		}
		if composable && len(terms) != 0 {
			provenance.confirmDocumentAnalysis()
			f.writeFieldProvenanceLocked(entry.ID, provenance)
		}
	}

	f.updateAvgDocLengthLocked()
	if dirty {
		f.markDirtyLocked()
	}
}

// applyDocumentLocked is the shared single-document mutation for live and
// batched indexing. The caller updates aggregate metadata once per batch.
func (f *FulltextIndexV2) applyDocumentLocked(id, text string, terms []string, frequency iter.Seq2[string, int], prepared bool) bool {
	if !prepared {
		terms = f.analyze(text)
		frequency = maps.All(termFrequencies(terms))
	}
	return f.applyCountedLocked(id, bm25TextView{base: text}, len(terms), frequency)
}

func (f *FulltextIndexV2) applyCountedLocked(id string, text bm25TextView, count int, frequency iter.Seq2[string, int]) bool {
	removed := f.removeInternalLocked(id)
	if count == 0 {
		return removed
	}
	docNum, ok := f.docIDToNum[id]
	if !ok {
		docNum = uint32(len(f.docNumToID))
		if f.docIDsLexicalByNum {
			for previous := len(f.docNumToID) - 1; previous >= 0; previous-- {
				if previousID := f.docNumToID[previous]; previousID != "" {
					f.docIDsLexicalByNum = previousID < id
					break
				}
			}
		}
		f.docIDToNum[id] = docNum
		f.docNumToID = append(f.docNumToID, id)
		f.docLengths = append(f.docLengths, 0)
	} else {
		f.docNumToID[docNum] = id
	}
	if text.patched() {
		if f.edits == nil {
			f.edits = make(map[string]*bm25DocumentEdit)
		}
		f.edits[id] = &bm25DocumentEdit{current: text}
		f.documents[id] = ""
	} else {
		f.documents[id] = text.base
	}
	f.docLengths[docNum] = uint32(count)
	f.docCount++
	f.totalDocLength += int64(count)
	for term, tf := range frequency {
		if tf <= 0 {
			continue
		}
		st, exists := f.termIndex[term]
		if !exists {
			// Tokens can be substrings of a whole normalized field. A vocabulary
			// entry can outlive the first document containing the term.
			term = strings.Clone(term)
			st = &bm25TermState{}
			f.termIndex[term] = st
			f.insertLexiconTermLocked(term)
		}
		st.Postings = append(st.Postings, bm25Posting{DocNum: docNum, TF: uint16(minInt(tf, math.MaxUint16))})
	}
	return true
}

// FulltextField is one named field of a document for IndexFields. Name keys the
// stored provenance, so it is what a later authorization rule selects; Text is
// that field's own text.
type FulltextField struct {
	Name string
	Text string
}

// FieldTermFrequency is one analyzed term of a document field and how many
// times that field holds it.
type FieldTermFrequency struct {
	Term      string
	Frequency int
}

// DocumentFieldProvenance is the analyzed content of one named field of an
// indexed document: the field's analyzed length and the frequency of each
// distinct analyzed term in it.
type DocumentFieldProvenance struct {
	Name   string
	Length int
	Terms  []FieldTermFrequency
}

// bm25FieldFrequency is one field term with that field's frequency of it,
// saturated at the uint16 ceiling the document postings use.
type bm25FieldFrequency struct {
	Term      string `msgpack:"t"`
	Frequency uint16 `msgpack:"f"`
}

// bm25Field is the analyzed content of one named field. Terms is sorted by term
// and holds each distinct term once, so Length is their frequency sum unless a
// frequency saturated at the uint16 ceiling, in which case it is at most it.
type bm25Field struct {
	Name                 string    `msgpack:"n"`
	Length               uint32    `msgpack:"l"`
	packed               bool      // Terms own field-local spelling bytes; checkpoint loads reestablish this on the next write.
	fromDocumentAnalysis bool      // The source document's own analysis verified this field's ordered token span.
	Terms                bm25Terms `msgpack:"t"`
}

// bm25FieldDocument is one document's stored field provenance. Its fields
// partition the document's analyzed text in the order IndexFields received
// them, so their lengths sum to the document's analyzed length.
type bm25FieldDocument struct {
	Fields []bm25Field `msgpack:"f"`
}

// confirmDocumentAnalysis is used only after analyzing the stored source text.
// Fields with caller-supplied prepared terms and checkpoint loads remain unmarked.
func (d *bm25FieldDocument) confirmDocumentAnalysis() {
	for i := range d.Fields {
		d.Fields[i].fromDocumentAnalysis = d.Fields[i].packed
	}
}

// IndexFields adds or updates a document together with the provenance of the
// named fields it was composed from. composedText is indexed exactly as
// Index(id, composedText, nil, nil, false) indexes it: the same global BM25
// postings, so Search and SearchAllowed stay unrestricted over the document.
// fields are opt-in extra state: each field's own analysis is retained as its
// analyzed length and per-term frequency, which is what authorization-aware
// scoring needs to score only the fields a caller may read, without
// re-analyzing stored text.
//
// Provenance is stored only when per-field analysis composes with the
// document's analysis: the fields, in order, must reproduce the analysis of
// composedText term for term. That check is what guarantees provenance is
// sound, so a caller whose composedText joins the field texts with a separator
// the analyzer reads as a term boundary gets it, and a caller whose text the
// analyzer reads as different terms does not. When the two do not compose, when
// a field name is empty, or when two fields share a name, the document is still
// indexed and no provenance is kept. Restricted scoring must then use an
// authorized projection; it must never use the unrestricted document score.
//
// Provenance never outlives the text it describes: indexing the document again
// without IndexFields, Remove, Clear, and the rebuild Load performs for an
// incompatible checkpoint all drop it.
func (f *FulltextIndexV2) IndexFields(id, composedText string, fields []FulltextField) {
	if id == "" {
		return
	}
	terms := f.analyze(composedText)
	provenance, composable := f.composeFieldProvenance(fields, terms, false, f.previousFields(id))
	if len(terms) == 0 {
		// The index holds no document for text without terms, so it must hold
		// no provenance for that text either.
		provenance, composable = nil, false
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	changed := f.applyDocumentLocked(id, composedText, terms, maps.All(termFrequencies(terms)), true)
	if composable {
		provenance.confirmDocumentAnalysis()
		f.writeFieldProvenanceLocked(id, provenance)
	}
	f.updateAvgDocLengthLocked()
	if changed {
		f.markDirtyLocked()
	}
}

// IndexFieldsPrepared retains the caller's single analysis of a live write.
// Field boundaries can be derived without another custom analyzer call only
// for the built-in unstemmed analyzer. Other analyzers retain correct shared
// postings; restricted searches safely project those documents if provenance
// is unavailable until a full rebuild.
func (f *FulltextIndexV2) IndexFieldsPrepared(id, composedText string, fields []FulltextField, terms []string, frequency map[string]int) {
	f.indexFieldsPrepared(id, composedText, fields, terms, frequency, false, f.previousFields(id))
}

// ownsTerms permits sorting validated field spans after the service has finished
// consuming token order. The public prepared API keeps its caller-owned order.
func (f *FulltextIndexV2) indexFieldsPrepared(id, composedText string, fields []FulltextField, terms []string, frequency map[string]int, ownsTerms bool, previous bm25FieldDocument) {
	if id == "" {
		return
	}
	var provenance *bm25FieldDocument
	var composable bool
	if usesUnstemmedTokenizer(f.analyzer) {
		provenance, composable = f.composeFieldProvenance(fields, terms, ownsTerms, previous)
	}
	if !composable {
		provenance = nil
	}
	f.installPreparedFields(id, bm25TextView{base: composedText}, len(terms), maps.All(frequency), provenance)
}

func (f *FulltextIndexV2) installPreparedFields(id string, text bm25TextView, n int, frequency iter.Seq2[string, int], provenance *bm25FieldDocument) {
	if id == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	changed := f.applyCountedLocked(id, text, n, frequency)
	if provenance != nil && n > 0 {
		f.writeFieldProvenanceLocked(id, provenance)
	}

	f.updateAvgDocLengthLocked()
	if changed {
		f.markDirtyLocked()
	}
}

func usesUnstemmedTokenizer(a Analyzer) bool {
	analyzer, ok := a.(textAnalyzer)
	return ok && analyzer.stem == nil && analyzer.stemTokens == nil
}

// previousFields captures immutable provenance before replacement. All reads
// below validate current input; the captured value only supplies storage.
func (f *FulltextIndexV2) previousFields(id string) bm25FieldDocument {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.fieldDocuments[id]
}

// composeFieldProvenance analyzes each field on its own and reports whether
// those analyses, in field order, are exactly the document's analysis: stored
// provenance is sound only when its fields partition the text the document's
// postings were built from.
func (f *FulltextIndexV2) composeFieldProvenance(fields []FulltextField, documentTerms []string, ownsTerms bool, previous bm25FieldDocument) (*bm25FieldDocument, bool) {
	if len(fields) == 0 {
		return nil, false
	}
	document := bm25FieldDocument{Fields: make([]bm25Field, 0, len(fields))}
	// A nil entry marks a name already consumed in this input.
	names := make(map[string]*bm25Field, len(fields))
	streamTerms := usesUnstemmedTokenizer(f.analyzer)
	if streamTerms {
		for i := range previous.Fields {
			field := &previous.Fields[i]
			names[field.Name] = field
		}
	}
	consumed := 0
	for _, field := range fields {
		if field.Name == "" {
			return nil, false
		}
		old, exists := names[field.Name]
		if exists && old == nil {
			return nil, false
		}
		names[field.Name] = nil
		start := consumed
		if streamTerms {
			for term := range bm25Words(normalizeBM25Text(field.Text, isASCII(field.Text))) {
				if consumed == len(documentTerms) || documentTerms[consumed] != term {
					return nil, false
				}
				consumed++
			}
		} else {
			fieldTerms := f.analyze(field.Text)
			consumed += len(fieldTerms)
			if consumed > len(documentTerms) || !slices.Equal(fieldTerms, documentTerms[start:consumed]) {
				return nil, false
			}
		}
		fieldTerms := documentTerms[start:consumed]
		var candidate bm25Terms
		if old != nil && old.packed && uint64(old.Length) == uint64(len(fieldTerms)) {
			candidate = old.Terms
		}
		document.Fields = append(document.Fields, bm25Field{
			Name:   field.Name,
			Length: uint32(len(fieldTerms)),
			packed: streamTerms && uint64(len(fieldTerms)) <= math.MaxUint32,
			Terms:  fieldTermFrequencies(fieldTerms, ownsTerms, candidate, streamTerms),
		})
	}
	if consumed != len(documentTerms) {
		return nil, false
	}
	return &document, true
}

// termFrequencies counts each distinct term of terms: the prepared form
// applyDocumentLocked indexes.
func termFrequencies(terms []string) map[string]int {
	frequencies := make(map[string]int, len(terms))
	for _, term := range terms {
		frequencies[term]++
	}
	return frequencies
}

// visitSortedTermCounts yields the exact frequency of each distinct term in
// an already sorted private token slice. A false return stops iteration.
func visitSortedTermCounts(terms []string, yield func(string, int) bool) {
	for start := 0; start < len(terms); {
		end := start + 1
		for end < len(terms) && terms[end] == terms[start] {
			end++
		}
		if !yield(terms[start], end-start) {
			return
		}
		start = end
	}
}

// fieldTermFrequencies returns a field's distinct terms with that field's
// frequency of each, sorted by term and saturated at the uint16 ceiling the
// document postings use.
func fieldTermFrequencies(terms []string, ownsTerms bool, previous bm25Terms, packSpellings bool) bm25Terms {
	if len(terms) == 0 {
		return bm25Terms{}
	}
	sorted := terms
	if !ownsTerms {
		sorted = slices.Clone(terms)
	}
	slices.Sort(sorted)
	distinct, spellingBytes := 0, 0
	priorCount := previous.count()
	matches := priorCount > 0
	visitSortedTermCounts(sorted, func(term string, count int) bool {
		if matches {
			matches = distinct < priorCount
			if matches {
				prev := previous.at(distinct)
				matches = prev.Term == term && prev.Frequency == uint16(minInt(count, math.MaxUint16))
			}
		}
		distinct++
		spellingBytes += len(term)
		return true
	})
	// Field length was matched before lookup; each run uses the same
	// saturation as a fresh field. Global postings still use current counts.
	if matches && distinct == priorCount {
		return previous
	}
	if packSpellings && compactTermsFit(distinct, spellingBytes) {
		var b fieldTermBuilder
		b.init(distinct, spellingBytes)
		visitSortedTermCounts(sorted, b.add)
		return b.finish()
	}
	frequencies := make([]bm25FieldFrequency, 0, distinct)
	// Token substrings can refer to the entire normalized document. A spelling
	// buffer bounded by this field's distinct terms prevents a surviving field
	// from retaining unrelated old text across repeated replacements.
	var spelling strings.Builder
	if packSpellings {
		spelling.Grow(spellingBytes)
	}
	visitSortedTermCounts(sorted, func(term string, count int) bool {
		// Custom analyzers may emit overlapping substrings of arbitrary lengths.
		// Keep their spelling representation and rebuild their frequencies.
		if packSpellings {
			start := spelling.Len()
			spelling.WriteString(term)
			term = spelling.String()[start:]
		}
		frequencies = append(frequencies, bm25FieldFrequency{Term: term, Frequency: uint16(minInt(count, math.MaxUint16))})
		return true
	})

	return plainTerms(frequencies)
}

// writeFieldProvenanceLocked is the only writer of fieldDocuments: a nil or
// empty provenance removes the document's entry. A value is stored whole and
// never mutated in place, so a snapshot read cannot observe a half-updated
// field.
func (f *FulltextIndexV2) writeFieldProvenanceLocked(id string, provenance *bm25FieldDocument) {
	if provenance == nil || len(provenance.Fields) == 0 {
		delete(f.fieldDocuments, id)
		return
	}
	if f.fieldDocuments == nil {
		f.fieldDocuments = make(map[string]bm25FieldDocument)
	}
	f.fieldDocuments[id] = *provenance
}

// FieldProvenance returns the field provenance IndexFields stored for id and
// whether the index holds any. The result is a copy, so changing it cannot
// change the index. A document indexed without IndexFields, indexed again
// without it, removed, or whose fields did not compose with its analyzed text
// has none. Restricted callers must then project the readable corpus.
func (f *FulltextIndexV2) FieldProvenance(id string) ([]DocumentFieldProvenance, bool) {
	if id == "" {
		return nil, false
	}
	f.mu.RLock()
	defer f.mu.RUnlock()
	stored, ok := f.fieldDocuments[id]
	if !ok {
		return nil, false
	}
	fields := make([]DocumentFieldProvenance, len(stored.Fields))
	for fieldIndex, field := range stored.Fields {
		terms := make([]FieldTermFrequency, field.Terms.count())
		for termIndex := range terms {
			term := field.Terms.at(termIndex)
			terms[termIndex] = FieldTermFrequency{Term: term.Term, Frequency: int(term.Frequency)}
		}
		fields[fieldIndex] = DocumentFieldProvenance{
			Name:   field.Name,
			Length: int(field.Length),
			Terms:  terms,
		}
	}
	return fields, true
}

func (f *FulltextIndexV2) Remove(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.removeInternalLocked(id) {
		f.markDirtyLocked()
	}
}

func (f *FulltextIndexV2) removeInternalLocked(id string) bool {
	// A removed document's field provenance describes text the index no longer
	// holds, so removal is also where provenance is dropped. Remove and the
	// re-index inside applyDocumentLocked both reach this function; Clear resets
	// the map wholesale for the same reason.
	provenance, hasProvenance := f.fieldDocuments[id]
	f.writeFieldProvenanceLocked(id, nil)
	docNum, ok := f.docIDToNum[id]
	if !ok {
		return false
	}

	_, hasDoc := f.documents[id]
	if !hasDoc {
		delete(f.docIDToNum, id)
		return false
	}

	// The document is marked removed first (docLengths 0, docNumToID ""):
	// its postings stay in place, counted dead, until their term is
	// compacted (bm25TermState.dead).
	oldLen := f.docLengths[docNum]
	f.docNumToID[docNum] = ""
	f.docLengths[docNum] = 0
	// Repeated occurrences and overlapping fields all retire the same posting.
	// The index write lock serializes this mark with compact, replace and load.
	slot := uint64(docNum) + 1
	retireTerm := func(t string) {
		st := f.termIndex[t]
		if st == nil || st.lastRetiredSlot == slot {
			return
		}
		st.lastRetiredSlot = slot
		st.dead++
		switch {
		case st.liveDocumentFrequency() <= 0:
			delete(f.termIndex, t)
			f.removeLexiconTermLocked(t)
		case st.dead*2 > len(st.Postings):
			st.compactLocked(f.docLengths)
		}
	}
	if hasProvenance {
		// Provenance is stored only when its field terms exactly partitioned
		// the indexed document. Reuse those distinct terms instead of
		// tokenizing a potentially large unchanged text for its removal.
		for _, field := range provenance.Fields {
			for i := range field.Terms.count() {
				retireTerm(field.Terms.at(i).Term)
			}
		}
	} else {
		text, _ := f.documentTextLocked(id)
		for _, term := range f.analyze(text) {
			retireTerm(term)
		}
	}

	delete(f.edits, id)
	delete(f.documents, id)
	delete(f.docIDToNum, id)
	f.docCount--
	f.totalDocLength -= int64(oldLen)
	f.updateAvgDocLengthLocked()
	return true
}

func (f *FulltextIndexV2) Search(query string, limit int) []indexResult {
	return f.SearchAllowed(query, limit, nil)
}

// SearchAllowed is Search over the documents allowed accepts: a document it
// rejects is never scored or returned, so the top limit are the best allowed
// documents however many better ones it rejects (#938). allowed is called at
// most once per document, while the index's read lock is held; nil allows
// every document.
func (f *FulltextIndexV2) SearchAllowed(query string, limit int, allowed func(docID string) bool) []indexResult {
	if allowed == nil {
		return f.searchDocuments(query, limit, nil, nil)
	}
	return f.searchDocuments(query, limit, func(slot uint32) bool { return allowed(f.docNumToID[slot]) }, nil)
}

// documentSlot is the slot id's postings carry.
func (f *FulltextIndexV2) documentSlot(id string) (uint32, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	slot, ok := f.docIDToNum[id]
	return slot, ok
}

// searchDocuments copies the returned hits' document text while the reader
// holds the same lock as scoring. FGAC compares it with authorized text.
// allowed is SearchAllowed's, given the document's slot.
func (f *FulltextIndexV2) searchDocuments(query string, limit int, allowed func(slot uint32) bool, documents map[string]string) []indexResult {
	return f.rankDocuments(query, limit, allowed, func(top []scoredDoc) []indexResult { return f.rankedResultsLocked(top, documents) })
}

// searchSlots is searchDocuments for a caller that uses the hits' slots.
func (f *FulltextIndexV2) searchSlots(query string, limit int, allowed func(slot uint32) bool) []indexResult {
	return f.rankDocuments(query, limit, allowed, func(top []scoredDoc) []indexResult {
		out := make([]indexResult, 0, len(top))
		for _, s := range top {
			if docID := f.docNumToID[s.docNum]; docID != "" {
				out = append(out, indexResult{ID: docID, Score: s.score, slot: s.docNum})
			}
		}
		return out
	})
}

// rankDocuments ranks the documents of query and lets results read the best
// limit of them, best first, before the index is unlocked.
func (f *FulltextIndexV2) rankDocuments(query string, limit int, allowed func(slot uint32) bool, results func(top []scoredDoc) []indexResult) []indexResult {
	if limit <= 0 {
		return nil
	}

	f.lockForSearch()
	defer f.mu.RUnlock()
	if f.docCount == 0 || f.avgDocLength <= 0 {
		return nil
	}

	var weightedTerms []weightedTermPostings
	if cached, ok := f.queryPlanCache.Load(query); ok && cached.(bm25QueryPlan).version == f.version {
		plan := cached.(bm25QueryPlan)
		weightedTerms = plan.terms
	} else {
		queryTerms := f.analyze(query)
		if len(queryTerms) == 0 {
			return nil
		}
		weightedTerms = f.expandAndWeightTermsLocked(queryTerms)
		if len(weightedTerms) == 0 {
			return nil
		}
		if len(query) <= 256 {
			f.queryPlanCache.Store(query, bm25QueryPlan{
				version: f.version,
				terms:   weightedTerms,
			})
		}
	}
	if len(weightedTerms) == 0 {
		return nil
	}

	postingVisits := 0
	for _, weightedTerm := range weightedTerms {
		postingVisits += len(weightedTerm.postings)
	}
	useDenseScores := shouldUseDenseBM25Scores(len(f.docLengths), postingVisits)
	scratch := f.getScoreScratch(useDenseScores, postingVisits)
	lengthNormOffset := bm25K1 * (1 - bm25B)
	lengthNormScale := bm25K1 * bm25B / f.avgDocLength
	denseTouchedAfterFirstTerm := 0
	// The unfiltered dense loop is kept free of the allowed check: with it,
	// unfiltered searches measured about 8% slower (#938).
	if useDenseScores && allowed == nil {
		for termIndex, wt := range weightedTerms {
			termScale := wt.weight * wt.idf * (bm25K1 + 1)
			for _, p := range wt.postings {
				docLen := f.docLengths[p.DocNum]
				if docLen == 0 {
					continue
				}
				if scratch.generations[p.DocNum] != scratch.generation {
					scratch.generations[p.DocNum] = scratch.generation
					scratch.scores[p.DocNum] = 0
					scratch.touched = append(scratch.touched, p.DocNum)
				}
				tf := float64(p.TF)
				denominator := tf + lengthNormOffset + lengthNormScale*float64(docLen)
				scratch.scores[p.DocNum] += termScale * tf / denominator
			}
			if termIndex == 0 {
				denseTouchedAfterFirstTerm = len(scratch.touched)
			}
		}
	} else if useDenseScores {
		for termIndex, wt := range weightedTerms {
			termScale := wt.weight * wt.idf * (bm25K1 + 1)
			for _, p := range wt.postings {
				docLen := f.docLengths[p.DocNum]
				if docLen == 0 {
					continue
				}
				if scratch.generations[p.DocNum] != scratch.generation {
					scratch.generations[p.DocNum] = scratch.generation
					scratch.scores[p.DocNum] = 0
					// A rejected document is never touched, so it is never
					// ranked; later terms may add to its score, which nothing
					// reads.
					if allowed != nil && !allowed(p.DocNum) {
						continue
					}
					scratch.touched = append(scratch.touched, p.DocNum)
				}
				tf := float64(p.TF)
				denominator := tf + lengthNormOffset + lengthNormScale*float64(docLen)
				scratch.scores[p.DocNum] += termScale * tf / denominator
			}
			if termIndex == 0 {
				denseTouchedAfterFirstTerm = len(scratch.touched)
			}
		}
	} else {
		var admitted map[uint32]bool
		if allowed != nil {
			admitted = make(map[uint32]bool)
		}
		for _, wt := range weightedTerms {
			termScale := wt.weight * wt.idf * (bm25K1 + 1)
			for _, p := range wt.postings {
				docLen := f.docLengths[p.DocNum]
				if docLen == 0 {
					continue
				}
				if allowed != nil {
					ok, seen := admitted[p.DocNum]
					if !seen {
						ok = allowed(p.DocNum)
						admitted[p.DocNum] = ok
					}
					if !ok {
						continue
					}
				}
				tf := float64(p.TF)
				denominator := tf + lengthNormOffset + lengthNormScale*float64(docLen)
				scratch.sparseScores[p.DocNum] += termScale * tf / denominator
			}
		}
	}

	var top []scoredDoc
	var tieDocIDs []string
	if !f.docIDsLexicalByNum {
		tieDocIDs = f.docNumToID
	}
	if useDenseScores {
		ascendingLexicalCandidates := tieDocIDs == nil && denseTouchedAfterFirstTerm == len(scratch.touched)
		top = topKFromDenseScores(scratch.scores, scratch.touched, tieDocIDs, ascendingLexicalCandidates, limit, scratch.top)
	} else {
		top = topKFromSparseScores(scratch.sparseScores, tieDocIDs, limit, scratch.top)
	}
	scratch.top = top
	out := results(top)
	f.putScoreScratch(scratch)
	return out
}

func (f *FulltextIndexV2) rankedResultsLocked(top []scoredDoc, documents map[string]string) []indexResult {
	out := make([]indexResult, 0, len(top))
	for _, s := range top {
		docID := f.docNumToID[s.docNum]
		if docID == "" {
			continue
		}
		out = append(out, indexResult{ID: docID, Score: s.score})
		if documents != nil {
			if document, ok := f.documentTextLocked(docID); ok {
				documents[docID] = document
			}
		}
	}
	return out
}

// PhraseSearch ranks the first occurrence of a phrase, breaking ties by document ID.
func (f *FulltextIndexV2) PhraseSearch(phrase string, limit int) []indexResult {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if limit <= 0 {
		return nil
	}
	phrase = strings.ToLower(phrase)
	var top minScoreHeap
	var tieDocIDs []string
	if !f.docIDsLexicalByNum {
		tieDocIDs = f.docNumToID
	}
	for id, docNum := range f.docIDToNum {
		text, _ := f.documentTextLocked(id)
		if idx := strings.Index(strings.ToLower(text), phrase); idx >= 0 {
			if top == nil {
				top = make(minScoreHeap, 0, min(limit, len(f.documents), 64))
			}
			score := 1.0 / (1.0 + float64(idx)/100.0)
			top = offerScoredDoc(top, scoredDoc{docNum: docNum, score: score}, tieDocIDs, limit)
		}
	}
	if top == nil {
		return nil
	}
	return f.rankedResultsLocked(sortScoreHeapDescending(top, tieDocIDs), nil)
}

func (f *FulltextIndexV2) LexicalSeedDocIDs(maxTerms, docsPerTerm int) []string {
	hints := f.LexicalSeedHints(maxTerms, docsPerTerm)
	if len(hints) == 0 {
		return nil
	}
	out := make([]string, len(hints))
	for i := range hints {
		out[i] = hints[i].ID
	}
	return out
}

// LexicalSeedHints returns ranked compact lexical metadata directly from the
// inverted index, without executing a BM25 search for each document.
func (f *FulltextIndexV2) LexicalSeedHints(maxTerms, docsPerTerm int) []LexicalSeedHint {
	if maxTerms <= 0 || docsPerTerm <= 0 {
		return nil
	}
	f.mu.RLock()
	defer f.mu.RUnlock()

	type termEntry struct {
		term string
		idf  float64
		df   int
	}
	terms := make([]termEntry, 0, len(f.termIndex))
	for term, st := range f.termIndex {
		df := st.liveDocumentFrequency()
		if df < lexicalSeedMinDocumentFrequency() {
			continue
		}
		idf := f.calculateIDFLocked(df)
		if idf > 0 {
			terms = append(terms, termEntry{term: term, idf: idf, df: df})
		}
	}
	sort.Slice(terms, func(i, j int) bool {
		if terms[i].idf == terms[j].idf {
			if terms[i].df == terms[j].df {
				return terms[i].term < terms[j].term
			}
			return terms[i].df < terms[j].df
		}
		return terms[i].idf > terms[j].idf
	})
	if len(terms) > maxTerms {
		terms = terms[:maxTerms]
	}

	selectedTerms := make([]lexicalSeedTerm, 0, len(terms))
	for _, t := range terms {
		st := f.termIndex[t.term]
		if st == nil {
			continue
		}
		type docTF struct {
			id string
			tf uint16
		}
		docs := make([]docTF, 0, len(st.Postings))
		for _, p := range st.Postings {
			id := f.docNumToID[p.DocNum]
			if id == "" {
				continue
			}
			docs = append(docs, docTF{id: id, tf: p.TF})
		}
		sort.Slice(docs, func(i, j int) bool {
			if docs[i].tf == docs[j].tf {
				return docs[i].id < docs[j].id
			}
			return docs[i].tf > docs[j].tf
		})
		lim := docsPerTerm
		if lim > len(docs) {
			lim = len(docs)
		}
		selected := lexicalSeedTerm{term: t.term, idf: t.idf, docs: make([]lexicalSeedDocument, lim)}
		for i := 0; i < lim; i++ {
			selected.docs[i] = lexicalSeedDocument{id: docs[i].id, tf: uint32(docs[i].tf)}
		}
		selectedTerms = append(selectedTerms, selected)
	}
	return lexicalSeedHints(selectedTerms)
}

func (f *FulltextIndexV2) updateAvgDocLengthLocked() {
	if f.docCount <= 0 {
		f.docCount = 0
		f.totalDocLength = 0
		f.avgDocLength = 0
		return
	}
	f.avgDocLength = float64(f.totalDocLength) / float64(f.docCount)
}

// TermIDF is the BM25 IDF of an analyzed term, the weight a match on it
// gets: higher for a rarer term, 0 for one no live document holds.
func (f *FulltextIndexV2) TermIDF(term string) float64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	st, ok := f.termIndex[term]
	if !ok {
		return 0
	}
	df := st.liveDocumentFrequency()
	if df == 0 {
		return 0
	}
	return f.calculateIDFLocked(df)
}

func (f *FulltextIndexV2) calculateIDFLocked(df int) float64 {
	if df <= 0 || f.docCount <= 0 {
		return 0
	}
	n := float64(f.docCount)
	d := float64(df)
	idf := math.Log(1 + (n-d+0.5)/(d+0.5))
	if idf < 0 {
		return 0
	}
	return idf
}

func (f *FulltextIndexV2) insertLexiconTermLocked(term string) {
	f.lexiconDirty = true
}

func (f *FulltextIndexV2) removeLexiconTermLocked(term string) {
	f.lexiconDirty = true
}

func (f *FulltextIndexV2) rebuildLexiconLocked() {
	if !f.lexiconDirty {
		return
	}
	lexicon := make([]string, 0, len(f.termIndex))
	for term, state := range f.termIndex {
		if state != nil && state.liveDocumentFrequency() > 0 {
			lexicon = append(lexicon, term)
		}
	}
	sort.Strings(lexicon)
	f.lexicon = lexicon
	f.lexiconDirty = false
}

// lockWithCurrentLexicon returns with the read lock held and guarantees that
// no mutation can make the sorted lexicon stale between rebuilding and use.
func (f *FulltextIndexV2) lockWithCurrentLexicon() {
	for {
		f.mu.RLock()
		if !f.lexiconDirty {
			return
		}
		f.mu.RUnlock()

		f.mu.Lock()
		f.rebuildLexiconLocked()
		f.mu.Unlock()
	}
}

func (f *FulltextIndexV2) lockForSearch() {
	if f.maxPrefixExpansions == 0 {
		f.mu.RLock()
		return
	}
	f.lockWithCurrentLexicon()
}

type weightedTermPostings struct {
	postings []bm25Posting
	idf      float64
	weight   float64
}

type bm25QueryPlan struct {
	version uint64
	terms   []weightedTermPostings
}

type bm25ScoreScratch struct {
	scores       []float64
	generations  []uint32
	touched      []uint32
	sparseScores map[uint32]float64
	top          minScoreHeap
	generation   uint32
}

func shouldUseDenseBM25Scores(docSlots, postingVisits int) bool {
	return docSlots < bm25SparseMinDocSlots ||
		postingVisits >= bm25DenseMinPostingVisits &&
			postingVisits >= (docSlots+bm25DenseDensityDivisor-1)/bm25DenseDensityDivisor
}

func (f *FulltextIndexV2) getScoreScratch(dense bool, postingVisits int) *bm25ScoreScratch {
	var scratch *bm25ScoreScratch
	if pooled := f.scoreScratchPool.Get(); pooled != nil {
		scratch = pooled.(*bm25ScoreScratch)
	} else {
		scratch = &bm25ScoreScratch{}
	}
	if dense {
		if cap(scratch.scores) < len(f.docLengths) {
			scratch.scores = make([]float64, len(f.docLengths))
			scratch.generations = make([]uint32, len(f.docLengths))
		} else {
			scratch.scores = scratch.scores[:len(f.docLengths)]
			scratch.generations = scratch.generations[:len(f.docLengths)]
		}
		scratch.generation++
		if scratch.generation == 0 {
			clear(scratch.generations)
			scratch.generation = 1
		}
		scratch.touched = scratch.touched[:0]
		scratch.sparseScores = nil
	} else {
		scratch.scores = nil
		scratch.generations = nil
		scratch.touched = nil
		if scratch.sparseScores == nil {
			scratch.sparseScores = make(map[uint32]float64, minInt(postingVisits, bm25MaxPooledSparseScores))
		} else {
			clear(scratch.sparseScores)
		}
	}
	return scratch
}

func (f *FulltextIndexV2) putScoreScratch(scratch *bm25ScoreScratch) {
	if cap(scratch.scores) > bm25MaxPooledDenseDocSlots {
		scratch.scores = nil
		scratch.generations = nil
		scratch.touched = nil
	}
	if len(scratch.sparseScores) > bm25MaxPooledSparseScores {
		scratch.sparseScores = nil
	}
	f.scoreScratchPool.Put(scratch)
}

type bm25QueryTerm struct {
	term   string
	weight float64
}

// Keep first-seen order, including lexical prefix expansions. Adding BM25
// contributions in map order can change the last bit of a score and the top hit.
func (f *FulltextIndexV2) weightedQueryTermsLocked(queryTerms []string, visible *visibleFieldCorpus, terms []bm25QueryTerm) []bm25QueryTerm {
	positions := make(map[string]int, len(queryTerms))
	add := func(term string, weight float64) {
		if i, ok := positions[term]; ok {
			terms[i].weight += weight
			return
		}
		positions[term] = len(terms)
		terms = append(terms, bm25QueryTerm{term: term, weight: weight})
	}
	for _, term := range queryTerms {
		add(term, 1)
		if f.maxPrefixExpansions == 0 || utf8.RuneCountInString(term) < f.minPrefixLength {
			continue
		}
		start := sort.SearchStrings(f.lexicon, term)
		added := 0
		for i := start; i < len(f.lexicon); i++ {
			candidate := f.lexicon[i]
			if !strings.HasPrefix(candidate, term) {
				break
			}
			if candidate == term || (visible != nil && visible.visibleDocumentFrequencyLocked(candidate) == 0) {
				continue
			}
			add(candidate, bm25PrefixWeight)
			added++
			if added >= f.maxPrefixExpansions {
				break
			}
		}
	}
	return terms
}

func (f *FulltextIndexV2) expandAndWeightTermsLocked(queryTerms []string) []weightedTermPostings {
	var scratch [8]bm25QueryTerm
	weighted := f.weightedQueryTermsLocked(queryTerms, nil, scratch[:0])
	terms := make([]weightedTermPostings, 0, len(weighted))
	for _, q := range weighted {
		st := f.termIndex[q.term]
		if st == nil || st.liveDocumentFrequency() <= 0 {
			continue
		}
		idf := f.calculateIDFLocked(st.liveDocumentFrequency())
		upper := q.weight * idf * (bm25K1 + 1)
		if upper <= 0 {
			continue
		}
		terms = append(terms, weightedTermPostings{
			postings: st.Postings,
			idf:      idf,
			weight:   q.weight,
		})
	}
	return terms
}

func (f *FulltextIndexV2) analyze(text string) []string {
	return normalizeAnalyzer(f.analyzer).Analyze(text)
}

func lexicalSeedMinDocumentFrequency() int {
	minFrequency := envutil.GetInt("NORNICDB_BM25_IDF_MIN_DOC_FREQ", 2)
	if minFrequency < 1 {
		return 1
	}
	return minFrequency
}

// tokenize splits canonically equivalent Unicode text into exact terms.
func tokenize(text string) []string {
	return DefaultTextAnalyzer().Analyze(text)
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

type scoredDoc struct {
	docNum uint32
	score  float64
}

type minScoreHeap []scoredDoc

func pushMinScore(h minScoreHeap, candidate scoredDoc, docIDs []string) minScoreHeap {
	h = append(h, candidate)
	child := len(h) - 1
	if len(docIDs) == 0 {
		for child > 0 {
			parent := (child - 1) / 2
			if !scoredDocNumRanksBefore(h[parent], h[child]) {
				break
			}
			h[parent], h[child] = h[child], h[parent]
			child = parent
		}
		return h
	}
	for child > 0 {
		parent := (child - 1) / 2
		if !scoredDocRanksBefore(h[parent], h[child], docIDs) {
			break
		}
		h[parent], h[child] = h[child], h[parent]
		child = parent
	}
	return h
}

func replaceMinScore(h minScoreHeap, candidate scoredDoc, docIDs []string) {
	h[0] = candidate
	parent := 0
	if len(docIDs) == 0 {
		for {
			left := parent*2 + 1
			if left >= len(h) {
				return
			}
			smallest := left
			right := left + 1
			if right < len(h) && scoredDocNumRanksBefore(h[left], h[right]) {
				smallest = right
			}
			if !scoredDocNumRanksBefore(h[parent], h[smallest]) {
				return
			}
			h[parent], h[smallest] = h[smallest], h[parent]
			parent = smallest
		}
	}
	for {
		left := parent*2 + 1
		if left >= len(h) {
			return
		}
		smallest := left
		right := left + 1
		if right < len(h) && scoredDocRanksBefore(h[left], h[right], docIDs) {
			smallest = right
		}
		if !scoredDocRanksBefore(h[parent], h[smallest], docIDs) {
			return
		}
		h[parent], h[smallest] = h[smallest], h[parent]
		parent = smallest
	}
}

func sortScoreHeapDescending(h minScoreHeap, docIDs []string) []scoredDoc {
	if len(docIDs) == 0 {
		slices.SortFunc(h, func(left, right scoredDoc) int {
			switch {
			case scoredDocNumRanksBefore(left, right):
				return -1
			case scoredDocNumRanksBefore(right, left):
				return 1
			default:
				return 0
			}
		})
		return h
	}
	// Documents of one length that hold a word equally often score the same, so
	// a common word leaves the order of most hits to their IDs.
	type rankedDoc struct {
		scoredDoc
		key uint64
	}
	_, keys := idorder.Prefixes(len(h), func(index int) string {
		if slot := int(h[index].docNum); slot < len(docIDs) {
			return docIDs[slot]
		}
		return ""
	})
	ranked := make([]rankedDoc, len(h))
	for index := range h {
		ranked[index] = rankedDoc{scoredDoc: h[index], key: keys[index]}
	}
	slices.SortFunc(ranked, func(left, right rankedDoc) int {
		if left.score == right.score && left.key != right.key {
			return cmp.Compare(left.key, right.key)
		}
		switch {
		case scoredDocRanksBefore(left.scoredDoc, right.scoredDoc, docIDs):
			return -1
		case scoredDocRanksBefore(right.scoredDoc, left.scoredDoc, docIDs):
			return 1
		default:
			return 0
		}
	})
	for index := range ranked {
		h[index] = ranked[index].scoredDoc
	}
	return h
}

func scoredDocNumRanksBefore(left, right scoredDoc) bool {
	if left.score != right.score {
		return left.score > right.score
	}
	return left.docNum < right.docNum
}

func scoredDocRanksBefore(left, right scoredDoc, docIDs []string) bool {
	if left.score != right.score {
		return left.score > right.score
	}
	if int(left.docNum) < len(docIDs) && int(right.docNum) < len(docIDs) {
		leftID := docIDs[left.docNum]
		rightID := docIDs[right.docNum]
		if leftID != rightID {
			return leftID < rightID
		}
	}
	return left.docNum < right.docNum
}

func topKMinScore(scores map[uint32]float64, k int) float64 {
	if k <= 0 || len(scores) < k {
		return 0
	}
	h := make(minScoreHeap, 0, k)
	for docNum, score := range scores {
		h = offerScoredDoc(h, scoredDoc{docNum: docNum, score: score}, nil, k)
	}
	if len(h) < k {
		return 0
	}
	return h[0].score
}

func topKFromScores(scores map[uint32]float64, k int) []scoredDoc {
	return topKFromSparseScores(scores, nil, k, nil)
}

func topKFromSparseScores(scores map[uint32]float64, docIDs []string, k int, h minScoreHeap) []scoredDoc {
	if k <= 0 || len(scores) == 0 {
		return nil
	}
	heapCapacity := minInt(k, len(scores))
	if cap(h) < heapCapacity {
		h = make(minScoreHeap, 0, heapCapacity)
	} else {
		h = h[:0]
	}
	for docNum, score := range scores {
		if len(scores) <= k {
			h = append(h, scoredDoc{docNum: docNum, score: score})
			continue
		}
		h = offerScoredDoc(h, scoredDoc{docNum: docNum, score: score}, docIDs, k)
	}
	return sortScoreHeapDescending(h, docIDs)
}

// offerScoredDoc offers candidate to the min-heap h of the k best documents:
// it is added while h has room, and afterwards replaces the weakest kept
// document only when it ranks before it.
func offerScoredDoc(h minScoreHeap, candidate scoredDoc, docIDs []string, k int) minScoreHeap {
	if len(h) < k {
		return pushMinScore(h, candidate, docIDs)
	}
	if scoredDocRanksBefore(candidate, h[0], docIDs) {
		replaceMinScore(h, candidate, docIDs)
	}
	return h
}

func topKFromDenseScores(scores []float64, touched []uint32, docIDs []string, ascendingLexicalCandidates bool, k int, h minScoreHeap) []scoredDoc {
	if k <= 0 || len(touched) == 0 {
		return nil
	}
	heapCapacity := minInt(k, len(touched))
	if cap(h) < heapCapacity {
		h = make(minScoreHeap, 0, heapCapacity)
	} else {
		h = h[:0]
	}
	if len(touched) <= k {
		// Every document is kept: only their order is left to find.
		for _, docNum := range touched {
			h = append(h, scoredDoc{docNum: docNum, score: scores[docNum]})
		}
		return sortScoreHeapDescending(h, docIDs)
	}
	for _, docNum := range touched {
		score := scores[docNum]
		if len(h) < k {
			h = pushMinScore(h, scoredDoc{docNum: docNum, score: score}, docIDs)
			continue
		}
		if score > h[0].score {
			replaceMinScore(h, scoredDoc{docNum: docNum, score: score}, docIDs)
		} else if !ascendingLexicalCandidates && score == h[0].score {
			if len(docIDs) == 0 && docNum < h[0].docNum {
				replaceMinScore(h, scoredDoc{docNum: docNum, score: score}, docIDs)
			} else if len(docIDs) != 0 && scoredDocRanksBefore(scoredDoc{docNum: docNum, score: score}, h[0], docIDs) {
				replaceMinScore(h, scoredDoc{docNum: docNum, score: score}, docIDs)
			}
		}
	}
	return sortScoreHeapDescending(h, docIDs)
}
