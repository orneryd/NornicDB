package search

import (
	"fmt"
	"slices"
	"strings"
)

// sortedWords are the words of text in order, each as often as text has it.
func sortedWords(text string) string {
	words := DefaultTextAnalyzer().Analyze(text)
	slices.Sort(words)
	return strings.Join(words, " ")
}

// indexedWords is sortedWords of the text id was indexed with.
func indexedWords(index bm25Index, id string) (string, bool) {
	if _, found := index.document(id); !found {
		return "", false
	}
	var words []string
	for word, count := range index.documentWords(id) {
		for range int(count) {
			words = append(words, word)
		}
	}
	slices.Sort(words)
	return strings.Join(words, " "), true
}

// indexedRecord is all the index holds of id beside its postings, in a form that two
// indexes can be compared by.
func indexedRecord(index bm25Index, id string) (string, bool) {
	document, found := index.document(id)
	if !found {
		return "", false
	}
	var record strings.Builder
	for _, part := range document {
		fmt.Fprintf(&record, "%q %d %x; ", part.name.Value(), part.length, part.digest)
	}
	words, _ := indexedWords(index, id)
	return record.String() + words, true
}

// livePostings are the postings of live documents by word and document ID.
func livePostings(index *FulltextIndexV2) map[string]map[string]uint16 {
	postings := make(map[string]map[string]uint16)
	for word, term := range index.termIndex {
		for _, posting := range term.Postings {
			if id := index.docNumToID[posting.DocNum]; id != "" {
				if postings[word] == nil {
					postings[word] = make(map[string]uint16)
				}
				postings[word][id] = posting.TF
			}
		}
	}
	return postings
}

// joinIndexedParts leaves every record as one whose parts are not known.
func joinIndexedParts(index bm25Index) {
	f := index.(*FulltextIndexV2)
	for id, document := range f.documents {
		var numbers []uint32
		for _, part := range document {
			for number, count := range part.words.each {
				for range count {
					numbers = append(numbers, number)
				}
			}
		}
		slices.Sort(numbers)
		f.documents[id] = bm25Document{{name: bm25NoName, length: uint32(len(numbers)), words: packPartWords(numbers)}}
	}
}

// payloadWords is a text of n different words, which a word index has to keep.
func payloadWords(n int) string {
	var text strings.Builder
	text.WriteString("payload")
	for i := range n - 1 {
		fmt.Fprintf(&text, " w%d", i)
	}
	return text.String()
}
