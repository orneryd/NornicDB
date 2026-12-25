// Checkpoint admission validation: Codex NOR-283 implementation lane, 29 October 2026.
package search

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"os"
	"sort"
	"sync"

	"github.com/cespare/xxhash/v2"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/vmihailenco/msgpack/v5"
)

type bm25V2Snapshot struct {
	Version        string                    `msgpack:"v"`
	Documents      map[string]string         `msgpack:"docs"`
	DocIDToNum     map[string]uint32         `msgpack:"doc_id_to_num"`
	DocNumToID     []string                  `msgpack:"doc_num_to_id"`
	DocLengths     []uint32                  `msgpack:"doc_lengths"`
	TermIndex      map[string]*bm25TermState `msgpack:"terms"`
	Lexicon        []string                  `msgpack:"lexicon"`
	AvgDocLength   float64                   `msgpack:"avg_doc_len"`
	DocCount       int                       `msgpack:"doc_count"`
	TotalDocLength int64                     `msgpack:"total_doc_len"`
	// FieldDocuments is the opt-in per-document field provenance IndexFields
	// stores. A corpus indexed only through Index has none, and omitempty keeps
	// such a snapshot a documents-only one.
	FieldDocuments map[string]bm25FieldDocument `msgpack:"fields,omitempty"`
}

// EncodeMsgpack streams the snapshot and then its integrity trailer through
// the existing atomic snapshot writer. The digest covers the exact encoded
// MessagePack object, including its version and every map entry; it excludes
// the trailer itself and unused file capacity. No second index or payload
// buffer is built. Older, digest-free formats are rebuilt once by Load.
func (s *bm25V2Snapshot) EncodeMsgpack(encoder *msgpack.Encoder) error {
	type payload bm25V2Snapshot // Do not recursively invoke this encoder.
	digest := xxhash.New()
	if err := msgpack.NewEncoder(io.MultiWriter(encoder.Writer(), digest)).Encode((*payload)(s)); err != nil {
		return err
	}
	var trailer [8]byte
	binary.LittleEndian.PutUint64(trailer[:], digest.Sum64())
	_, err := encoder.Writer().Write(trailer[:])
	return err
}

var bm25IntegrityBuffers = sync.Pool{
	New: func() any { return new([32 * 1024]byte) },
}

// validBM25Integrity hashes the same payload bytes that were decoded, without
// re-encoding maps or tokenizing documents. The decoder's buffered position
// locates the trailer, so preallocated file capacity is not snapshot content.
func validBM25Integrity(file *os.File, reader *bufio.Reader) bool {
	position, err := file.Seek(0, io.SeekCurrent)
	if err != nil {
		return false
	}
	payloadBytes := position - int64(reader.Buffered())
	var trailer [8]byte
	if _, err := io.ReadFull(reader, trailer[:]); err != nil {
		return false
	}
	buffer := bm25IntegrityBuffers.Get().(*[32 * 1024]byte)
	defer bm25IntegrityBuffers.Put(buffer)
	digest := xxhash.New()
	if _, err := io.CopyBuffer(digest, io.NewSectionReader(file, 0, payloadBytes), buffer[:]); err != nil {
		return false
	}
	return digest.Sum64() == binary.LittleEndian.Uint64(trailer[:])
}

func (f *FulltextIndexV2) Save(path string) error {
	f.lockWithCurrentLexicon()
	docs := make(map[string]string, len(f.documents))
	for k := range f.documents {
		docs[k], _ = f.documentTextLocked(k)
	}
	docIDToNum := make(map[string]uint32, len(f.docIDToNum))
	for k, v := range f.docIDToNum {
		docIDToNum[k] = v
	}
	docNumToID := append([]string(nil), f.docNumToID...)
	docLens := append([]uint32(nil), f.docLengths...)
	termIndex := make(map[string]*bm25TermState, len(f.termIndex))
	for term, st := range f.termIndex {
		// Live postings only: a removed document's postings (docLengths 0)
		// are not persisted (#826).
		postings := make([]bm25Posting, 0, st.liveDocumentFrequency())
		for _, posting := range st.Postings {
			if f.docLengths[posting.DocNum] != 0 {
				postings = append(postings, posting)
			}
		}
		termIndex[term] = &bm25TermState{
			Postings: postings,
			IDF:      st.IDF,
		}
	}
	fieldDocuments := copyBM25FieldDocuments(f.fieldDocuments)
	lexicon := append([]string(nil), f.lexicon...)
	avg := f.avgDocLength
	docCount := f.docCount
	total := f.totalDocLength
	version := f.version
	f.mu.RUnlock()

	return f.saveSnapshot(path, bm25V2Snapshot{
		Version:        bm25V2FormatVersion,
		Documents:      docs,
		DocIDToNum:     docIDToNum,
		DocNumToID:     docNumToID,
		DocLengths:     docLens,
		TermIndex:      termIndex,
		Lexicon:        lexicon,
		AvgDocLength:   avg,
		DocCount:       docCount,
		TotalDocLength: total,
		FieldDocuments: fieldDocuments,
	}, func() {
		f.markPersisted(version)
	})
}

// SaveNoCopy writes a single index revision without allocating another index.
func (f *FulltextIndexV2) SaveNoCopy(path string) error {
	snapshot := bm25BorrowedSnapshot{index: f}
	if err := writeSearchCheckpoint(path, &snapshot, f.checkpointCipher); err != nil {
		return err
	}
	f.markPersisted(snapshot.version)
	return nil
}

// The encoder owns the read lock while it traverses live maps, postings and
// slices. The outer atomic writer flushes, syncs and renames after it returns.
type bm25BorrowedSnapshot struct {
	index   *FulltextIndexV2
	version uint64
}

func (s *bm25BorrowedSnapshot) EncodeMsgpack(enc *msgpack.Encoder) error {
	f := s.index
	release := f.lockBorrowedDocuments()
	defer release()
	s.version = f.version
	snap := bm25V2Snapshot{
		Version:        bm25V2FormatVersion,
		Documents:      f.documents,
		DocIDToNum:     f.docIDToNum,
		DocNumToID:     f.docNumToID,
		DocLengths:     f.docLengths,
		TermIndex:      f.termIndex,
		Lexicon:        f.lexicon,
		AvgDocLength:   f.avgDocLength,
		DocCount:       f.docCount,
		TotalDocLength: f.totalDocLength,
		FieldDocuments: f.fieldDocuments,
	}
	return snap.EncodeMsgpack(enc)
}

func (f *FulltextIndexV2) saveSnapshot(path string, snap bm25V2Snapshot, onSuccess func()) error {
	if err := writeSearchCheckpoint(path, &snap, f.checkpointCipher); err != nil {
		return err
	}
	onSuccess()
	return nil
}

// Load replaces the fulltext index with the one stored at path (msgpack format).
// A missing file leaves the index as it is and no error is returned; a file
// that is not a compatible BM25 snapshot empties the index so the caller
// rebuilds it from graph storage. A checkpoint written before field provenance
// (format 2.2.0) is such an incompatible file: the rebuild re-indexes the
// corpus, and only IndexFields restores provenance. Only
// unexpected I/O (e.g. permission denied) returns an error.
func (f *FulltextIndexV2) Load(path string) error {
	return f.load(path, nil)
}

func (f *FulltextIndexV2) load(path string, logger *slog.Logger) error {
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	defer file.Close()

	var snap bm25V2Snapshot
	if !f.readBM25Checkpoint(file.File, &snap) {
		logSearchPrintfWithLogger(logger, "⚠️ BM25 load: cannot verify %s as v2 snapshot; rebuilding from storage", path)
		f.Clear()
		return nil
	}
	if snap.Version == "" || !searchIndexVersionCompatible(snap.Version, bm25V2FormatVersion, "BM25", logger) {
		f.Clear()
		return nil
	}
	if !f.validV2Snapshot(snap) {
		logSearchPrintfWithLogger(logger, "⚠️ BM25 load: inconsistent checkpoint %s; rebuilding from storage", path)
		f.Clear()
		return nil
	}
	f.applyV2Snapshot(snap)
	return nil
}

// validV2Snapshot is the structural admission owner. The integrity trailer
// binds term names/frequencies to the writer's payload, so loading never
// re-analyzes stored text. One postings pass accumulates lengths and duplicate
// stamps in a preallocated document-number array. SaveNoCopy's dead postings
// and the writer's uint16 frequency cap remain valid.
func (f *FulltextIndexV2) validV2Snapshot(s bm25V2Snapshot) bool {
	if s.DocCount != len(s.Documents) || s.DocCount != len(s.DocIDToNum) ||
		len(s.DocNumToID) != len(s.DocLengths) {
		return false
	}
	live := 0
	var total int64
	for number, id := range s.DocNumToID {
		length := s.DocLengths[number]
		if id == "" {
			if length != 0 {
				return false
			}
			continue
		}
		mapped, ok := s.DocIDToNum[id]
		if !ok || uint64(mapped) != uint64(number) || length == 0 {
			return false
		}
		if _, ok := s.Documents[id]; !ok {
			return false
		}
		live++
		total += int64(length)
	}
	if live != s.DocCount || total != s.TotalDocLength {
		return false
	}
	average := float64(0)
	if live != 0 {
		average = float64(total) / float64(live)
	}
	if s.AvgDocLength != average {
		return false
	}
	for id, number := range s.DocIDToNum {
		if id == "" || uint64(number) >= uint64(len(s.DocNumToID)) || s.DocNumToID[number] != id {
			return false
		}
	}
	if len(s.Lexicon) != len(s.TermIndex) {
		return false
	}
	// Writers already sort the lexicon. Preserve equivalent reordered input
	// without copying it; only that exceptional ordering needs normalization.
	if !sort.StringsAreSorted(s.Lexicon) {
		sort.Strings(s.Lexicon)
	}
	type documentCheck struct {
		tokens uint64
		term   int
	}
	checks := make([]documentCheck, len(s.DocLengths))
	const capped = uint64(1) << 63
	for termNumber, term := range s.Lexicon {
		state := s.TermIndex[term]
		if state == nil {
			return false
		}
		if termNumber > 0 && s.Lexicon[termNumber-1] == term {
			return false
		}
		ordered := true
		for position, posting := range state.Postings {
			if position > 0 && state.Postings[position-1].DocNum > posting.DocNum {
				ordered = false
			}
			if uint64(posting.DocNum) >= uint64(len(s.DocLengths)) {
				return false
			}
			if s.DocLengths[posting.DocNum] == 0 {
				continue // Lazy deletion: applyV2Snapshot compacts these away.
			}
			check := &checks[posting.DocNum]
			if posting.TF == 0 || check.term == termNumber+1 {
				return false
			}
			check.term = termNumber + 1
			check.tokens += uint64(posting.TF)
			if posting.TF == ^uint16(0) {
				check.tokens |= capped
			}
			if check.tokens & ^capped > uint64(s.DocLengths[posting.DocNum]) {
				return false
			}
		}
		if !ordered {
			// Normal writers append document numbers in order. Equivalent
			// reordered input is normalized in place, without another index.
			sort.Slice(state.Postings, func(i, j int) bool { return state.Postings[i].DocNum < state.Postings[j].DocNum })
		}
	}
	for number, check := range checks {
		if s.DocLengths[number] != 0 {
			if check.tokens == 0 || (check.tokens&capped == 0 && check.tokens != uint64(s.DocLengths[number])) {
				return false
			}
		}
	}
	return validBM25FieldDocuments(s)
}

// applyV2Snapshot installs admitted content. Load is its sole production caller.
func (f *FulltextIndexV2) applyV2Snapshot(s bm25V2Snapshot) {
	if s.Documents == nil {
		s.Documents = make(map[string]string)
	}
	if s.DocIDToNum == nil {
		s.DocIDToNum = make(map[string]uint32)
	}
	if s.TermIndex == nil {
		s.TermIndex = make(map[string]*bm25TermState)
	}
	if s.DocNumToID == nil {
		s.DocNumToID = []string{}
	}
	if s.DocLengths == nil {
		s.DocLengths = []uint32{}
	}
	if s.Lexicon == nil {
		s.Lexicon = []string{}
	}
	if s.FieldDocuments == nil {
		s.FieldDocuments = make(map[string]bm25FieldDocument)
	}

	f.mu.Lock()
	f.edits = nil
	f.documents = s.Documents
	f.docIDToNum = s.DocIDToNum
	f.docNumToID = s.DocNumToID
	f.docLengths = s.DocLengths
	f.slotGeneration++
	f.docIDsLexicalByNum = docIDsAreLexicalByNumber(s.DocNumToID)
	f.termIndex = s.TermIndex
	// SaveNoCopy writes the term index as it is, with the postings of
	// removed documents, and dead counts are not persisted: drop those
	// postings, and terms left without any (#826).
	for term, st := range f.termIndex {
		if st != nil {
			st.compactLocked(f.docLengths)
		}
		if st == nil || len(st.Postings) == 0 {
			delete(f.termIndex, term)
		}
	}
	f.fieldDocuments = s.FieldDocuments
	f.lexicon = s.Lexicon
	f.lexiconDirty = len(f.lexicon) != len(f.termIndex) || !sort.StringsAreSorted(f.lexicon)
	f.avgDocLength = s.AvgDocLength
	f.docCount = s.DocCount
	f.totalDocLength = s.TotalDocLength
	if f.totalDocLength == 0 {
		for _, l := range f.docLengths {
			f.totalDocLength += int64(l)
		}
	}
	if f.docCount == 0 {
		f.docCount = len(f.docIDToNum)
	}
	f.version = 1
	f.persistedVersion = 1
	f.queryPlanCache.Clear()
	f.mu.Unlock()
}

func docIDsAreLexicalByNumber(docIDs []string) bool {
	previous := ""
	for _, id := range docIDs {
		if id == "" {
			continue
		}
		if previous != "" && previous >= id {
			return false
		}
		previous = id
	}
	return true
}

// copyBM25FieldDocuments copies stored provenance for a snapshot that outlives
// the index lock. Stored values are immutable, so only the map and the term
// slices need copying.
func copyBM25FieldDocuments(stored map[string]bm25FieldDocument) map[string]bm25FieldDocument {
	if len(stored) == 0 {
		return nil
	}
	copied := make(map[string]bm25FieldDocument, len(stored))
	for id, document := range stored {
		fields := make([]bm25Field, len(document.Fields))
		for fieldIndex, field := range document.Fields {
			fields[fieldIndex] = field
			if field.Terms.entries() != nil {
				fields[fieldIndex].Terms = plainTerms(append([]bm25FieldFrequency(nil), field.Terms.entries()...))
			}
		}
		copied[id] = bm25FieldDocument{Fields: fields}
	}
	return copied
}

// validBM25FieldDocuments is the admission owner for stored field provenance:
// it may describe only a live document, its field names must be unique and
// non-empty, and its fields must account for the document's analyzed length,
// which is what makes composing them with the document's postings sound.
func validBM25FieldDocuments(s bm25V2Snapshot) bool {
	for id, document := range s.FieldDocuments {
		number, mapped := s.DocIDToNum[id]
		if id == "" || !mapped || uint64(number) >= uint64(len(s.DocLengths)) {
			return false
		}
		documentLength := s.DocLengths[number]
		if documentLength == 0 {
			return false
		}
		if _, live := s.Documents[id]; !live {
			return false
		}
		if len(document.Fields) == 0 {
			return false
		}
		names := make(map[string]struct{}, len(document.Fields))
		var total uint64
		for _, field := range document.Fields {
			if field.Name == "" {
				return false
			}
			if _, duplicate := names[field.Name]; duplicate {
				return false
			}
			names[field.Name] = struct{}{}
			if !validBM25Field(field) {
				return false
			}
			total += uint64(field.Length)
		}
		if total != uint64(documentLength) {
			return false
		}
	}
	return true
}

// validBM25Field admits one field's stored frequencies: sorted distinct
// non-empty terms with a positive frequency each, and a length their saturated
// sum accounts for.
func validBM25Field(field bm25Field) bool {
	var total uint64
	saturated := false
	var previous string
	for position := range field.Terms.count() {
		term := field.Terms.at(position)
		if term.Term == "" || term.Frequency == 0 {
			return false
		}
		if previous >= term.Term {
			return false
		}
		previous = term.Term
		total += uint64(term.Frequency)
		if term.Frequency == ^uint16(0) {
			saturated = true
		}
		if total > uint64(field.Length) {
			return false
		}
	}
	return saturated || total == uint64(field.Length)
}

// readBM25Checkpoint retains the existing wire digest inside the encrypted
// stream. Verify it in the decode pass without a second decryption or a
// plaintext temporary file.
func (f *FulltextIndexV2) readBM25Checkpoint(file *os.File, snap *bm25V2Snapshot) bool {
	if f.checkpointCipher == nil {
		reader := bufio.NewReader(file)
		return msgpack.NewDecoder(reader).Decode(snap) == nil && validBM25Integrity(file, reader)
	}
	src, err := f.checkpointCipher.Open(file)
	if err != nil {
		return false
	}
	sum := bm25StreamDigest{digest: xxhash.New()}
	reader := bufio.NewReader(io.TeeReader(src, &sum))
	if err := msgpack.NewDecoder(reader).Decode(snap); err != nil {
		return false
	}
	var trailer [8]byte
	if _, err := io.ReadFull(reader, trailer[:]); err != nil {
		return false
	}
	return checkpointEnd(reader) == nil && sum.digest.Sum64() == binary.LittleEndian.Uint64(trailer[:])
}

// Retain the last eight bytes across arbitrary read boundaries. The decoder
// can read ahead into the trailer even while decoding the first document.
type bm25StreamDigest struct {
	digest *xxhash.Digest
	tail   [8]byte
	n      int
}

func (d *bm25StreamDigest) Write(p []byte) (int, error) {
	n := len(p)
	if n >= len(d.tail) {
		_, _ = d.digest.Write(d.tail[:d.n])
		_, _ = d.digest.Write(p[:n-len(d.tail)])
		d.n = copy(d.tail[:], p[n-len(d.tail):])
		return n, nil
	}
	if flush := d.n + n - len(d.tail); flush > 0 {
		_, _ = d.digest.Write(d.tail[:flush])
		d.n = copy(d.tail[:], d.tail[flush:d.n])
	}
	d.n += copy(d.tail[d.n:], p)
	return n, nil
}
