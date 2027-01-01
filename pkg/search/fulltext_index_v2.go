// Package search provides full-text indexing with BM25 scoring.
package search

import (
	"cmp"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
	"unique"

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
// after a live node update with unchanged concatenated text (bm25TextVersion).
// 2.5.0 has one record for each document (bm25Document) in place of its text and
// the spelled words of its fields, and each word of the vocabulary once.
const bm25V2FormatVersion = "2.5.0"

// bm25TextVersion names what the index makes of the text of a node, whatever form it
// is written in. It is one of the saved build settings: with another one the start
// uses none of the saved files. A file of another format alone is only built anew
// itself, from the stored nodes, and the vectors and their graph beside it are kept.
const bm25TextVersion = "2.4.0"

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
	// Word is the term. number is its place in FulltextIndexV2.vocabulary, by which
	// the documents name it as long as one of them has it.
	Word     string        `msgpack:"w"`
	Postings []bm25Posting `msgpack:"p"`
	IDF      float64       `msgpack:"i"`
	number   uint32
	// dead counts postings of removed documents still in Postings. Removing
	// a document only counts its postings dead (its docLengths entry becomes
	// 0, which scoring skips); a term's list is compacted once half of it is
	// dead, so removing N documents that share a term costs O(N) instead of
	// copying the list per removal (O(N²), #826). Not persisted: snapshots
	// write live postings only.
	dead uint32
	// lastRetiredSlot deduplicates terms across fields during a removal.
	// Slots are append-only for this index generation. Zero means unseen.
	// Like dead, this is local to the live postings and is never persisted.
	lastRetiredSlot uint32
}

// liveDocumentFrequency is the number of live documents holding the term.
func (st *bm25TermState) liveDocumentFrequency() int {
	return len(st.Postings) - int(st.dead)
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

	// documents holds the record of each indexed document. Values are replaced
	// whole, so a reader or a snapshot keeps a stable one. Scoring without limited
	// rights does not read it.
	documents map[string]bm25Document

	docIDToNum         map[string]uint32
	docNumToID         []string
	docLengths         []uint32
	docIDsLexicalByNum bool
	// slotGeneration changes when document slots are renumbered (Clear, Load).
	// Within one generation a slot belongs to one document ID.
	slotGeneration uint64

	termIndex map[string]*bm25TermState
	// vocabulary has the terms of termIndex by their numbers. The number of a term
	// that no document has any more is nil here and in freeNumbers.
	vocabulary  []*bm25TermState
	freeNumbers []uint32
	lexicon     []string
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
		documents:           make(map[string]bm25Document),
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

// document returns the record of an indexed document.
func (f *FulltextIndexV2) document(id string) (bm25Document, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	document, found := f.documents[id]
	return document, found
}

// documentWords returns how often an indexed document has each of its words.
func (f *FulltextIndexV2) documentWords(id string) map[string]float64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	document := f.documents[id]
	if len(document) == 0 {
		return nil
	}
	words := make(map[string]float64)
	for i := range document {
		for number, count := range document[i].words.each {
			words[f.vocabulary[number].Word] += float64(count)
		}
	}
	return words
}

func (f *FulltextIndexV2) Clear() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.docCount == 0 && len(f.documents) == 0 && len(f.termIndex) == 0 {
		return
	}
	f.documents = make(map[string]bm25Document)
	f.docIDToNum = make(map[string]uint32)
	f.docNumToID = nil
	f.docLengths = nil
	f.slotGeneration++
	f.docIDsLexicalByNum = true
	f.termIndex = make(map[string]*bm25TermState)
	f.vocabulary, f.freeNumbers = nil, nil
	f.lexicon = nil
	f.lexiconDirty = false
	f.docCount = 0
	f.totalDocLength = 0
	f.avgDocLength = 0
	f.markDirtyLocked()
}

// Index adds or updates a document. When prepared is false, it analyzes text
// itself and ignores terms. When prepared is true, terms must be the analyzer's
// tokens for the text, one for each occurrence. frequency is not read, because the
// tokens are counted as they are indexed. It stays so that callers still compile.
func (f *FulltextIndexV2) Index(id, text string, terms []string, frequency map[string]int, prepared bool) {
	if !prepared {
		terms = f.analyze(text)
	}
	f.install(id, preparedWhole(text, terms))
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
		if entry.ID != "" && f.replaceLocked(entry.ID, f.analyzeText(entry.Text, entry.Fields, f.documents[entry.ID])) {
			dirty = true
		}
	}

	f.updateAvgDocLengthLocked()
	if dirty {
		f.markDirtyLocked()
	}
}

// install indexes a prepared document in place of the one with its ID.
func (f *FulltextIndexV2) install(id string, parts []preparedPart) {
	if id == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	changed := f.replaceLocked(id, parts)
	f.updateAvgDocLengthLocked()
	if changed {
		f.markDirtyLocked()
	}
}

// replaceLocked is the shared single-document mutation for live and batched
// indexing. The caller updates aggregate metadata once per batch. The old words
// are retired after the new ones are in, so a word that stays keeps its number.
func (f *FulltextIndexV2) replaceLocked(id string, parts []preparedPart) bool {
	old, oldSlot, replaced := f.detachLocked(id)
	document, length := make(bm25Document, len(parts)), 0
	for i := range parts {
		part, kept := &parts[i], &document[i]
		if !part.analyzed {
			if held := old.part(part); held != nil {
				*kept = *held
				length += int(kept.length)
				continue
			}
			// Another write came between the preparation and this one.
			part.words, part.analyzed = f.analyze(part.text), true
		}
		*kept = bm25Part{name: unique.Make(part.name), quick: quickSum(part.text), digest: part.digest, length: uint32(len(part.words))}
		length += len(part.words)
	}
	if length > 0 {
		slot := f.attachLocked(id, document, length)
		for i := range parts {
			if parts[i].analyzed {
				document[i].words = f.addWordsLocked(slot, parts[i].words)
				continue
			}
			for number, count := range document[i].words.each {
				f.vocabulary[number].addPosting(slot, count)
			}
		}
	}
	if replaced {
		f.retireWordsLocked(oldSlot, old)
	}
	return replaced || length > 0
}

// attachLocked gives the document a new slot and counts it.
func (f *FulltextIndexV2) attachLocked(id string, document bm25Document, length int) uint32 {
	slot := uint32(len(f.docNumToID))
	if f.docIDsLexicalByNum {
		for previous := len(f.docNumToID) - 1; previous >= 0; previous-- {
			if previousID := f.docNumToID[previous]; previousID != "" {
				f.docIDsLexicalByNum = previousID < id
				break
			}
		}
	}
	f.docIDToNum[id] = slot
	f.docNumToID = append(f.docNumToID, id)
	f.docLengths = append(f.docLengths, uint32(length))
	f.documents[id] = document
	f.docCount++
	f.totalDocLength += int64(length)
	return slot
}

// addWordsLocked adds one occurrence of each of words to the postings of the document
// in slot and returns them as its record names them.
func (f *FulltextIndexV2) addWordsLocked(slot uint32, words []string) partWords {
	if len(words) == 0 {
		return ""
	}
	numbers := make([]uint32, len(words))
	for i, word := range words {
		term := f.termIndex[word]
		if term == nil {
			term = f.newTermLocked(word)
		}
		term.addPosting(slot, 1)
		numbers[i] = term.number
	}
	slices.Sort(numbers)
	return packPartWords(numbers)
}

func (f *FulltextIndexV2) newTermLocked(word string) *bm25TermState {
	// Tokens can be substrings of a whole normalized field. A vocabulary
	// entry can outlive the first document containing the term.
	term := &bm25TermState{Word: strings.Clone(word)}
	if free := len(f.freeNumbers); free > 0 {
		term.number = f.freeNumbers[free-1]
		f.freeNumbers = f.freeNumbers[:free-1]
		f.vocabulary[term.number] = term
	} else {
		term.number = uint32(len(f.vocabulary))
		f.vocabulary = append(f.vocabulary, term)
	}
	f.termIndex[term.Word] = term
	f.lexiconDirty = true
	return term
}

// addPosting counts the term count times more in the document of slot, the newest.
func (st *bm25TermState) addPosting(slot uint32, count uint16) {
	if last := len(st.Postings) - 1; last >= 0 && st.Postings[last].DocNum == slot {
		posting := &st.Postings[last]
		posting.TF = uint16(min(uint32(posting.TF)+uint32(count), math.MaxUint16))
		return
	}
	st.Postings = append(st.Postings, bm25Posting{DocNum: slot, TF: count})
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

// IndexFields adds or updates a document together with the named fields it was
// composed from. composedText is indexed exactly as Index(id, composedText, nil, nil,
// false) indexes it: the same global BM25 postings, so Search and SearchAllowed stay
// unrestricted over the document. The words of each field are kept apart in the
// document's record, which is what authorization-aware scoring needs to score only
// the fields a caller may read, without re-analyzing stored text.
//
// They are kept apart only when the fields, in order, reproduce the analysis of
// composedText term for term. A caller whose composedText joins the field texts with a
// separator the analyzer reads as a term boundary gets that, and a caller whose text
// the analyzer reads as different terms does not. When the two do not compose, when a
// field name is empty, or when two fields share a name, the document is still indexed,
// as one part without a name. Restricted scoring must then use an authorized
// projection; it must never use the unrestricted document score.
func (f *FulltextIndexV2) IndexFields(id, composedText string, fields []FulltextField) {
	held, _ := f.document(id)
	f.install(id, f.analyzeText(composedText, fields, held))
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
	document, found := f.documents[id]
	if !found || document.whole() {
		return nil, false
	}
	fields := make([]DocumentFieldProvenance, len(document))
	for i, part := range document {
		_, _, different := part.words.layout()
		terms := make([]FieldTermFrequency, 0, different)
		for number, count := range part.words.each {
			terms = append(terms, FieldTermFrequency{Term: f.vocabulary[number].Word, Frequency: int(count)})
		}
		slices.SortFunc(terms, func(a, b FieldTermFrequency) int { return strings.Compare(a.Term, b.Term) })
		fields[i] = DocumentFieldProvenance{Name: part.name.Value(), Length: int(part.length), Terms: terms}
	}
	return fields, true
}

func (f *FulltextIndexV2) Remove(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if document, slot, found := f.detachLocked(id); found {
		f.retireWordsLocked(slot, document)
		f.updateAvgDocLengthLocked()
		f.markDirtyLocked()
	}
}

// detachLocked takes a document out of everything but the postings. The caller
// retires its words.
func (f *FulltextIndexV2) detachLocked(id string) (document bm25Document, slot uint32, found bool) {
	if slot, found = f.docIDToNum[id]; !found {
		return nil, 0, false
	}
	document = f.documents[id]
	f.docCount--
	f.totalDocLength -= int64(f.docLengths[slot])
	f.docNumToID[slot] = ""
	f.docLengths[slot] = 0
	delete(f.documents, id)
	delete(f.docIDToNum, id)
	return document, slot, true
}

// retireWordsLocked counts the postings of a detached document dead. They stay in
// place until their term is compacted (bm25TermState.dead).
func (f *FulltextIndexV2) retireWordsLocked(slot uint32, document bm25Document) {
	for i := range document {
		for number := range document[i].words.each {
			// Overlapping parts retire the same posting. The index write lock
			// serializes this mark with compact, replace and load.
			st := f.vocabulary[number]
			if st == nil || st.lastRetiredSlot == slot+1 {
				continue
			}
			st.lastRetiredSlot = slot + 1
			st.dead++
			switch {
			case st.liveDocumentFrequency() <= 0:
				delete(f.termIndex, st.Word)
				f.vocabulary[number] = nil
				f.freeNumbers = append(f.freeNumbers, number)
				f.lexiconDirty = true
			case int(st.dead)*2 > len(st.Postings):
				st.compactLocked(f.docLengths)
			}
		}
	}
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

// searchDocuments copies the records of the returned hits while the reader holds
// the same lock as scoring. FGAC compares them with the authorized text.
// allowed is SearchAllowed's, given the document's slot.
func (f *FulltextIndexV2) searchDocuments(query string, limit int, allowed func(slot uint32) bool, documents map[string]bm25Document) []indexResult {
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

func (f *FulltextIndexV2) rankedResultsLocked(top []scoredDoc, documents map[string]bm25Document) []indexResult {
	out := make([]indexResult, 0, len(top))
	for _, s := range top {
		docID := f.docNumToID[s.docNum]
		if docID == "" {
			continue
		}
		out = append(out, indexResult{ID: docID, Score: s.score})
		if documents != nil {
			documents[docID] = f.documents[docID]
		}
	}
	return out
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
