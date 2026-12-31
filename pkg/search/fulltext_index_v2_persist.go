// Checkpoint admission validation: Codex NOR-283 implementation lane, 29 October 2026.
package search

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sort"
	"unique"

	"github.com/cespare/xxhash/v2"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/vmihailenco/msgpack/v5"
)

type bm25V2Snapshot struct {
	Version        string            `msgpack:"v"`
	DocIDToNum     map[string]uint32 `msgpack:"doc_id_to_num"`
	DocNumToID     []string          `msgpack:"doc_num_to_id"`
	DocLengths     []uint32          `msgpack:"doc_lengths"`
	AvgDocLength   float64           `msgpack:"avg_doc_len"`
	DocCount       int               `msgpack:"doc_count"`
	TotalDocLength int64             `msgpack:"total_doc_len"`
	// Vocabulary has each term at its number, and nil at one that is free.
	Vocabulary []*bm25TermState `msgpack:"vocabulary"`
	// Records names the terms by these numbers.
	Records map[string]bm25Document `msgpack:"records"`

	// digest is the integrity trailer, known once the snapshot is written or read.
	digest uint64
	// termIndex has the terms of Vocabulary by their words, once it is admitted.
	termIndex map[string]*bm25TermState
}

// EncodeMsgpack streams the snapshot and then its integrity trailer through
// the existing atomic snapshot writer. The digest covers the exact encoded
// MessagePack object, including its version and every map entry; it excludes
// the trailer itself and unused file capacity. No second index or payload
// buffer is built. Older, digest-free formats are rebuilt once by Load.
func (s *bm25V2Snapshot) EncodeMsgpack(encoder *msgpack.Encoder) error {
	type payload bm25V2Snapshot // Do not recursively invoke this encoder.
	digest := xxhash.New()
	// The encoder writes a few bytes at a time; both writers get them together.
	both := bufio.NewWriterSize(io.MultiWriter(encoder.Writer(), digest), 32<<10)
	if err := msgpack.NewEncoder(both).Encode((*payload)(s)); err != nil {
		return err
	}
	if err := both.Flush(); err != nil {
		return err
	}
	s.digest = digest.Sum64()
	var trailer [8]byte
	binary.LittleEndian.PutUint64(trailer[:], s.digest)
	_, err := encoder.Writer().Write(trailer[:])
	return err
}

func (f *FulltextIndexV2) Save(path string) error {
	f.mu.RLock()
	vocabulary := make([]*bm25TermState, len(f.vocabulary))
	for number, st := range f.vocabulary {
		if st == nil {
			continue
		}
		// Live postings only: a removed document's postings (docLengths 0)
		// are not persisted (#826).
		postings := make([]bm25Posting, 0, st.liveDocumentFrequency())
		for _, posting := range st.Postings {
			if f.docLengths[posting.DocNum] != 0 {
				postings = append(postings, posting)
			}
		}
		vocabulary[number] = &bm25TermState{Word: st.Word, Postings: postings, IDF: st.IDF}
	}
	snapshot := bm25V2Snapshot{
		Version:        bm25V2FormatVersion,
		DocIDToNum:     maps.Clone(f.docIDToNum),
		DocNumToID:     slices.Clone(f.docNumToID),
		DocLengths:     slices.Clone(f.docLengths),
		AvgDocLength:   f.avgDocLength,
		DocCount:       f.docCount,
		TotalDocLength: f.totalDocLength,
		Vocabulary:     vocabulary,
		Records:        maps.Clone(f.documents), // a record never changes
	}
	version := f.version
	f.mu.RUnlock()
	if err := f.savedFiles.save(path, &snapshot); err != nil {
		return err
	}
	f.markPersisted(version, snapshot.digest)
	return nil
}

// SaveNoCopy writes a single index revision without allocating another index.
func (f *FulltextIndexV2) SaveNoCopy(path string) error {
	snapshot := bm25BorrowedSnapshot{index: f}
	if err := f.savedFiles.save(path, &snapshot); err != nil {
		return err
	}
	f.markPersisted(snapshot.version, snapshot.digest)
	return nil
}

// The encoder owns the read lock while it traverses live maps, postings and
// slices. The outer atomic writer flushes, syncs and renames after it returns.
type bm25BorrowedSnapshot struct {
	index           *FulltextIndexV2
	version, digest uint64
}

func (s *bm25BorrowedSnapshot) EncodeMsgpack(enc *msgpack.Encoder) error {
	f := s.index
	f.mu.RLock()
	defer f.mu.RUnlock()
	s.version = f.version
	snap := bm25V2Snapshot{
		Version:        bm25V2FormatVersion,
		DocIDToNum:     f.docIDToNum,
		DocNumToID:     f.docNumToID,
		DocLengths:     f.docLengths,
		AvgDocLength:   f.avgDocLength,
		DocCount:       f.docCount,
		TotalDocLength: f.totalDocLength,
		Vocabulary:     f.vocabulary,
		Records:        f.documents,
	}
	err := snap.EncodeMsgpack(enc)
	s.digest = snap.digest
	return err
}

// Load replaces the fulltext index with the one stored at path (msgpack format).
// A missing file leaves the index as it is and no error is returned; a file
// that is not a compatible BM25 snapshot empties the index so the caller
// rebuilds it from graph storage. A checkpoint of another format is such an
// incompatible file. Only unexpected I/O (e.g. permission denied) returns an error.
func (f *FulltextIndexV2) Load(path string) error {
	return f.load(path, nil)
}

func (f *FulltextIndexV2) load(path string, logger *slog.Logger) error {
	_, err := f.loadCheckpoint(path, logger)
	return err
}

// loadCheckpoint distinguishes a validated empty checkpoint from a missing
// or invalid file. Load retains its standalone API and rebuild behavior.
func (f *FulltextIndexV2) loadCheckpoint(path string, logger *slog.Logger) (bool, error) {
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	defer file.Close()

	var snap bm25V2Snapshot
	if !f.readBM25Checkpoint(file.File, path, &snap) {
		logSearchPrintfWithLogger(logger, "⚠️ BM25 load: cannot verify %s as v2 snapshot; rebuilding from storage", path)
		f.Clear()
		return false, nil
	}
	if snap.Version == "" || !searchIndexVersionCompatible(snap.Version, bm25V2FormatVersion, "BM25", logger) {
		f.Clear()
		return false, nil
	}
	if !f.validV2Snapshot(&snap) {
		logSearchPrintfWithLogger(logger, "⚠️ BM25 load: inconsistent checkpoint %s; rebuilding from storage", path)
		f.Clear()
		return false, nil
	}
	f.applyV2Snapshot(&snap)
	return true, nil
}

// validV2Snapshot is the structural admission owner. The integrity trailer
// binds term names/frequencies to the writer's payload, so loading never
// re-analyzes stored text. One postings pass accumulates lengths and duplicate
// stamps in a preallocated document-number array. SaveNoCopy's dead postings
// and the writer's uint16 frequency cap remain valid.
func (f *FulltextIndexV2) validV2Snapshot(s *bm25V2Snapshot) bool {
	if s.DocCount != len(s.Records) || s.DocCount != len(s.DocIDToNum) ||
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
		if !s.Records[id].valid(s.Vocabulary, length) {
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
	type documentCheck struct {
		tokens uint64
		term   int
	}
	checks := make([]documentCheck, len(s.DocLengths))
	const capped = uint64(1) << 63
	s.termIndex = make(map[string]*bm25TermState, len(s.Vocabulary))
	for termNumber, state := range s.Vocabulary {
		if state == nil {
			continue
		}
		if s.termIndex[state.Word] != nil {
			return false
		}
		s.termIndex[state.Word] = state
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
	return true
}

// applyV2Snapshot installs admitted content. Load is its sole production caller.
func (f *FulltextIndexV2) applyV2Snapshot(s *bm25V2Snapshot) {
	if s.Records == nil {
		s.Records = make(map[string]bm25Document)
	}
	if s.DocIDToNum == nil {
		s.DocIDToNum = make(map[string]uint32)
	}

	f.mu.Lock()
	f.documents = s.Records
	f.docIDToNum = s.DocIDToNum
	f.docNumToID = s.DocNumToID
	f.docLengths = s.DocLengths
	f.slotGeneration++
	f.docIDsLexicalByNum = docIDsAreLexicalByNumber(s.DocNumToID)
	f.termIndex, f.vocabulary, f.freeNumbers = s.termIndex, s.Vocabulary, nil
	f.lexicon, f.lexiconDirty = nil, len(f.termIndex) != 0
	// SaveNoCopy writes the postings as they are, with those of removed
	// documents, and dead counts are not persisted: drop those postings, and
	// terms left without any (#826).
	for number, st := range f.vocabulary {
		if st != nil {
			st.number = uint32(number)
			if st.compactLocked(f.docLengths); len(st.Postings) != 0 {
				continue
			}
			delete(f.termIndex, st.Word)
			f.vocabulary[number] = nil
		}
		f.freeNumbers = append(f.freeNumbers, uint32(number))
	}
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
	f.persistedVersion, f.persistedDigest = 1, s.digest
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

// valid is the admission of a saved record of a document of length words: its parts
// have their own names, or it is one part without a name, they name words of the
// vocabulary, and together they have as many words as the document.
func (d bm25Document) valid(vocabulary []*bm25TermState, length uint32) bool {
	names := make(map[unique.Handle[string]]struct{}, len(d))
	var total uint64
	for _, part := range d {
		names[part.name] = struct{}{}
		total += uint64(part.length)
		if !part.words.valid(vocabulary, part.length) {
			return false
		}
	}
	_, unnamed := names[bm25NoName]
	return len(names) == len(d) && (!unnamed || len(d) == 1) && total == uint64(length)
}

const bm25ReadBufferBytes = 64 << 10

// readBM25Checkpoint decodes the snapshot and verifies the digest of its
// payload in the same pass, without a second read of the file or a decrypted
// copy of it. What follows the trailer of a plaintext file, unused capacity, is
// not snapshot content.
func (f *FulltextIndexV2) readBM25Checkpoint(file *os.File, path string, snap *bm25V2Snapshot) bool {
	info, err := file.Stat()
	if err != nil {
		return false
	}
	return f.savedFiles.read(file, path, func(src *bufio.Reader) error {
		payload := bm25PayloadDigest{src: src, digest: xxhash.New()}
		reader := bufio.NewReaderSize(&payload, bm25ReadBufferBytes)
		if err := (&bm25SnapshotReader{in: reader, left: info.Size()}).snapshot(snap); err != nil {
			return err
		}
		snap.digest = payload.sum(reader.Buffered())
		var trailer [8]byte
		if _, err := io.ReadFull(reader, trailer[:]); err != nil {
			return err
		}
		if snap.digest != binary.LittleEndian.Uint64(trailer[:]) {
			return errors.New("the digest does not match the content")
		}
		if f.savedFiles.sealed() && reader.Buffered() != 0 {
			return errors.New("the file goes on after its digest")
		}
		return nil
	}) == nil
}

// bm25PayloadDigest hashes what is read through it, except for the last
// bm25ReadBufferBytes: only the reader above knows how many of them it has taken.
type bm25PayloadDigest struct {
	src    io.Reader
	digest *xxhash.Digest
	last   []byte
}

func (d *bm25PayloadDigest) Read(p []byte) (int, error) {
	n, err := d.src.Read(p)
	p = p[:n]
	if n > bm25ReadBufferBytes {
		_, _ = d.digest.Write(d.last)
		_, _ = d.digest.Write(p[:n-bm25ReadBufferBytes])
		d.last, p = d.last[:0], p[n-bm25ReadBufferBytes:]
	} else if len(d.last)+n > 2*bm25ReadBufferBytes {
		done := len(d.last) + n - bm25ReadBufferBytes
		_, _ = d.digest.Write(d.last[:done])
		d.last = d.last[:copy(d.last, d.last[done:])]
	}
	d.last = append(d.last, p...)
	return n, err
}

// sum is the digest of everything read but the last unused bytes.
func (d *bm25PayloadDigest) sum(unused int) uint64 {
	_, _ = d.digest.Write(d.last[:len(d.last)-unused])
	return d.digest.Sum64()
}
