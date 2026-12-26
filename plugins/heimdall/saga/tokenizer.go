package saga

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// This checkpoint uses SentencePiece-style space marking, ranked BPE and
// byte fallback. Special tokens are never interpreted in user-supplied text.
type tokenizer struct {
	vocab  map[string]int
	pieces []string
	ranks  map[[2]int]int
}

func newTokenizer(data []byte) (*tokenizer, error) {
	var file struct {
		Model struct {
			Vocab  map[string]int
			Merges []string
		}
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	t := &tokenizer{file.Model.Vocab, make([]string, vocabSize), make(map[[2]int]int)}
	if len(t.vocab) != vocabSize {
		return nil, errors.New("invalid SAGA vocabulary")
	}
	for piece, id := range t.vocab {
		if id < 0 || id >= len(t.pieces) || t.pieces[id] != "" {
			return nil, errors.New("invalid token id")
		}
		t.pieces[id] = piece
	}
	for i, m := range file.Model.Merges {
		a, b, ok := strings.Cut(m, " ")
		if !ok || t.vocab[a+b] == 0 {
			return nil, fmt.Errorf("invalid BPE merge %d", i)
		}
		t.ranks[[2]int{t.vocab[a], t.vocab[b]}] = i
	}
	return t, nil
}

func (t *tokenizer) encode(text string) ([]int, error) {
	if !utf8.ValidString(text) || len(text) > 65536 {
		return nil, errors.New("invalid SAGA input")
	}
	ids := []int{1}
	for _, r := range "▁" + strings.ReplaceAll(text, " ", "▁") {
		if id, ok := t.vocab[string(r)]; ok {
			ids = append(ids, id)
		} else {
			for _, b := range []byte(string(r)) {
				ids = append(ids, 3+int(b))
			}
		}
	}
	for {
		best, pos := len(t.ranks)+1, -1
		for i := 1; i+1 < len(ids); i++ {
			if rank, ok := t.ranks[[2]int{ids[i], ids[i+1]}]; ok && rank < best {
				best, pos = rank, i
			}
		}
		if pos < 0 {
			break
		}
		a, b := ids[pos], ids[pos+1]
		merged := t.vocab[t.pieces[a]+t.pieces[b]]
		out := ids[:pos]
		for i := pos; i < len(ids); i++ {
			if i+1 < len(ids) && ids[i] == a && ids[i+1] == b {
				out = append(out, merged)
				i++
			} else {
				out = append(out, ids[i])
			}
		}
		ids = out
	}
	if len(ids) > contextSize {
		return nil, errors.New("SAGA context limit exceeded")
	}
	return ids, nil
}

func (t *tokenizer) decode(ids []int) string {
	var s strings.Builder
	for _, id := range ids {
		if id >= 3 && id < 259 {
			s.WriteByte(byte(id - 3))
		} else if id >= 259 {
			s.WriteString(strings.ReplaceAll(t.pieces[id], "▁", " "))
		}
	}
	return strings.TrimPrefix(s.String(), " ")
}
