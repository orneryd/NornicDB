package jsontext

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A short text or key that is kept does not hold the document it came from. Dynamic values
// are the matter of pkg/convert.
func TestKeptTextsDoNotHoldTheDocument(t *testing.T) {
	type typed struct {
		Name  string            `json:"name"`
		Texts map[string]string `json:"texts"`
	}
	for name, read := range map[string]func(document string) (typed, error){
		"stream with exact numbers": func(document string) (value typed, err error) {
			return value, NewNumberDecoder(strings.NewReader(document)).Decode(&value)
		},
		"stream that refuses unknown fields": func(document string) (value typed, err error) {
			decoder := NewDecoder(strings.NewReader(document))
			decoder.DisallowUnknownFields()
			return value, decoder.Decode(&value)
		},
		"stream": func(document string) (value typed, err error) {
			return value, NewDecoder(strings.NewReader(document)).Decode(&value)
		},
		"document": func(document string) (value typed, err error) {
			return value, Unmarshal([]byte(document), &value)
		},
	} {
		t.Run(name, func(t *testing.T) {
			const documents = 30
			large := strings.Repeat("x", 1<<20)
			var kept []string
			before := liveHeap()
			for i := range documents {
				value, err := read(fmt.Sprintf(`{"name":"name %d","texts":{"key %d":"text %d","large":"%s"}}`, i, i, i, large))
				require.NoError(t, err)
				require.Len(t, value.Texts["large"], len(large))
				delete(value.Texts, "large")
				kept = append(kept, value.Name)
				for key, text := range value.Texts {
					kept = append(kept, key, text)
				}
			}
			held := liveHeap() - before
			runtime.KeepAlive(kept)
			t.Logf("KEEP %d documents of 1 MiB hold %.1f MiB", documents, float64(held)/(1<<20))
			require.Less(t, held, int64(10<<20))
		})
	}
}

// Three collections empty the pools, too.
func liveHeap() int64 {
	for range 3 {
		runtime.GC()
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}
