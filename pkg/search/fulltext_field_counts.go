package search

import (
	"container/heap"
	"math"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// prepareFieldCounts indexes large ASCII documents using the exact terms of
// their component fields. ASCII folding cannot join tokens across a space.
// Verify the field names and exact text partition before publishing provenance.
func (f *nodeFulltext) prepareFieldCounts(s *Service, node *storage.Node, index *FulltextIndexV2) bool {
	fields := s.searchableFieldTexts(node, s.FulltextProperties())
	previous := f.previous
	prior := make(map[string]*bm25Field, len(previous.Fields))
	for i := range previous.Fields {
		v := &previous.Fields[i]
		prior[v.Name] = v
	}
	doc := bm25FieldDocument{Fields: make([]bm25Field, 0, len(fields))}
	current := f.text
	pos := 0
	total := 0
	// Equal leading and trailing fields occupy the same token spans, even when
	// intervening properties change. Stop at an unverified or saturated field.
	left, right := 0, len(fields)
	oldText := f.previousText
	oldStart, oldEnd := 0, oldText.size()
	if oldText.ascii() {
		for left < min(len(fields), len(previous.Fields)) {
			field := fields[left]
			end := oldStart + len(field.Text)
			if end > oldEnd || !oldText.matches(oldStart, field.Text) || (end < oldEnd && !oldText.matches(end, " ")) || !matchesVerifiedField(previous.Fields[left], field) {
				break
			}
			oldStart = end
			if oldStart < oldEnd {
				oldStart++
			}
			left++
		}
		for j := len(previous.Fields) - 1; j >= left && right > left; j-- {
			field := fields[right-1]
			start := oldEnd - len(field.Text)
			if start < oldStart || !oldText.matches(start, field.Text) || (start > oldStart && !oldText.matches(start-1, " ")) || !matchesVerifiedField(previous.Fields[j], field) {
				break
			}
			oldEnd = start
			if oldEnd > oldStart {
				oldEnd--
			}
			right--
		}
	}
	maxWords := 0
	for _, field := range fields[left:right] {
		n, ascii := countASCIIWords(field.Text)
		if !ascii {
			return false
		}
		maxWords = max(maxWords, n)
	}
	scratch := make([]string, 0, maxWords)
	// Field postings saturate at uint16. Keep any excess so the document
	// frequency iterator still supplies exact counts.
	var extra map[string]int
	for i, field := range fields {
		if i > 0 {
			if !current.matches(pos, " ") {
				return false
			}
			pos++
		}
		if !current.matches(pos, field.Text) {
			return false
		}
		pos += len(field.Text)
		old, seen := prior[field.Name]
		if field.Name == "" || (seen && old == nil) {
			return false
		}
		prior[field.Name] = nil
		if i < left || i >= right {
			doc.Fields = append(doc.Fields, *old)
			total += int(old.Length)
			continue
		}
		scratch = scratch[:0]
		for token := range strings.FieldsFuncSeq(normalizeBM25Text(field.Text, true), isBM25WordSeparator) {
			scratch = append(scratch, token)
		}
		n := len(scratch)
		if uint64(n) > math.MaxUint32 {
			return false
		}
		entry := bm25Field{Name: field.Name, Length: uint32(n), packed: true, fromDocumentAnalysis: true}
		var reuse bm25Terms
		if old != nil && old.packed && old.Length == entry.Length {
			reuse = old.Terms
		}
		entry.Terms = fieldTermFrequencies(scratch, true, reuse, true)
		if n > math.MaxUint16 {
			visitSortedTermCounts(scratch, func(term string, n int) bool {
				if n > math.MaxUint16 {
					if extra == nil {
						extra = map[string]int{}
					}
					extra[term] += n - math.MaxUint16
				}
				return true
			})
		}
		total += n
		doc.Fields = append(doc.Fields, entry)
	}
	if pos != current.size() || total == 0 {
		return false
	}
	f.frequency = extra

	f.provenance = &doc
	f.sortedFor = index
	f.fieldTermCount = total
	return true
}

// An exact match in the old ASCII document establishes the field's token
// span only if the field's own verified analysis consumed that many words.
func matchesVerifiedField(old bm25Field, field FulltextField) bool {
	if !old.fromDocumentAnalysis || !old.packed || old.Name != field.Name || old.Length > math.MaxUint16 {
		return false
	}
	n, ascii := countASCIIWords(field.Text)
	return ascii && n == int(old.Length)
}

type fieldFrequencyCursor struct {
	terms   *bm25Terms
	index   int
	current bm25FieldFrequency
}
type fieldFrequencyHeap []fieldFrequencyCursor

func (h fieldFrequencyHeap) Len() int           { return len(h) }
func (h fieldFrequencyHeap) Less(i, j int) bool { return h[i].current.Term < h[j].current.Term }
func (h fieldFrequencyHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *fieldFrequencyHeap) Push(x any)        { *h = append(*h, x.(fieldFrequencyCursor)) }
func (h *fieldFrequencyHeap) Pop() any {
	a := *h
	v := a[len(a)-1]
	a[len(a)-1] = fieldFrequencyCursor{}
	*h = a[:len(a)-1]
	return v
}

// mergeFieldCounts merges sorted field postings into one sorted document stream.
func (f *nodeFulltext) mergeFieldCounts(yield func(string, int) bool) {
	q := make(fieldFrequencyHeap, 0, len(f.provenance.Fields))
	for i := range f.provenance.Fields {
		terms := &f.provenance.Fields[i].Terms
		if terms.count() > 0 {
			q = append(q, fieldFrequencyCursor{terms: terms, current: terms.at(0)})
		}
	}
	heap.Init(&q)
	for len(q) > 0 {
		term := q[0].current.Term
		n := f.frequency[term]
		for len(q) > 0 && q[0].current.Term == term {
			n += int(q[0].current.Frequency)
			q[0].index++
			if q[0].index == q[0].terms.count() {
				heap.Pop(&q)
			} else {
				q[0].current = q[0].terms.at(q[0].index)
				heap.Fix(&q, 0)
			}
		}
		if !yield(term, n) {
			return
		}
	}
}

// canKeepFieldProvenance is called only for identical document text. The default
// ASCII tokenizer splits at the space between fields, so the field names and
// token counts uniquely partition the unchanged document token stream.
// A document without provenance already uses authorized storage projection.
func (f *FulltextIndexV2) canKeepFieldProvenance(id string, fields []FulltextField) bool {
	previous := f.previousFields(id)
	if len(previous.Fields) == 0 {
		return true
	}
	if !usesUnstemmedTokenizer(f.analyzer) || len(previous.Fields) != len(fields) {
		return false
	}
	for i, field := range fields {
		old := previous.Fields[i]
		if old.Name != field.Name {
			return false
		}
		count, ascii := countASCIIWords(field.Text)
		if !ascii || uint64(count) != uint64(old.Length) {
			return false
		}
	}
	return true
}
