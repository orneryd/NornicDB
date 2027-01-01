package voyage

import (
	"bytes"
	"encoding/json"

	"github.com/orneryd/nornicdb/pkg/convert"
)

// RerankScore is a reranker's score, or none: the zero value says that no reranker
// gave one. In JSON it is a number or null.
type RerankScore struct {
	Value float64
	Given bool
}

// Better returns the higher of two scores; one that was given beats none.
func (s RerankScore) Better(other RerankScore) RerankScore {
	if other.Given && (!s.Given || other.Value > s.Value) {
		return other
	}
	return s
}

// Any is the score as a Cypher value: a number, or nil.
func (s RerankScore) Any() any {
	if !s.Given {
		return nil
	}
	return s.Value
}

func (s RerankScore) MarshalJSON() ([]byte, error) {
	return convert.PropertyJSON.Marshal(s.Any())
}

func (s *RerankScore) UnmarshalJSON(data []byte) error {
	*s = RerankScore{}
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return nil
	}
	if err := json.Unmarshal(data, &s.Value); err != nil {
		return err
	}
	s.Given = true
	return nil
}

// RerankVerdict is what a reranker said about one candidate: a score, a place in an
// order, or nothing (the zero value).
type RerankVerdict struct {
	Score RerankScore
	// Place is the candidate's place in an order that the reranker gave, from 1, and 0
	// if it gave none. A reranker that only scores leaves it 0: the order that follows
	// from scores is search.Service's to make.
	Place int
}

// Scored is the verdict of a reranker that gave a score.
func Scored(score float64) RerankVerdict {
	return RerankVerdict{Score: RerankScore{Value: score, Given: true}}
}

// Placed is the verdict of a reranker that gave an order without scores; place starts at 1.
func Placed(place int) RerankVerdict {
	return RerankVerdict{Place: place}
}

// Judged reports whether the reranker said anything about the candidate.
func (v RerankVerdict) Judged() bool {
	return v.Score.Given || v.Place > 0
}

// RerankAnswer is a reranker's answer about one candidate, as the reranker gave it. The
// adapter doesn't sort, filter or complete: search.Service does all of that, once for
// every reranker.
type RerankAnswer struct {
	ID string
	// OriginalRank is the candidate's place in the list the reranker was given, from 1.
	// It may be 0 where the ID names exactly one candidate.
	OriginalRank int
	Verdict      RerankVerdict
}

// PassThrough is the answer of a reranker that judged nothing.
func PassThrough(candidates []Candidate) []RerankAnswer {
	answers := make([]RerankAnswer, len(candidates))
	for i, candidate := range candidates {
		answers[i] = RerankAnswer{ID: candidate.ID, OriginalRank: i + 1}
	}
	return answers
}
