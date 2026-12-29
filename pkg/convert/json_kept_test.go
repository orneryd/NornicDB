package convert

import (
	"fmt"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A dynamic value that is kept of a document does not hold the document, nor a large text
// that stood beside it.
func TestJSONKeptValuesDoNotHoldTheDocument(t *testing.T) {
	type envelope struct {
		Parameters map[string]any `json:"parameters"`
	}
	for name, read := range map[string]func(document string, into *envelope) error{
		"input, document": func(document string, into *envelope) error {
			return CypherInputJSON.Unmarshal([]byte(document), into)
		},
		"input, stream": func(document string, into *envelope) error {
			return CypherInputJSON.NewDecoder(strings.NewReader(document)).Decode(into)
		},
		"property, document": func(document string, into *envelope) error {
			return PropertyJSON.Unmarshal([]byte(document), into)
		},
		"property, stream": func(document string, into *envelope) error {
			return PropertyJSON.NewDecoder(strings.NewReader(document)).Decode(into)
		},
	} {
		t.Run(name, func(t *testing.T) {
			live := func() int64 {
				for range 3 { // empties the pools, too
					runtime.GC()
				}
				var stats runtime.MemStats
				runtime.ReadMemStats(&stats)
				return int64(stats.HeapAlloc)
			}
			const documents = 30
			large := strings.Repeat("x", 1<<20)
			var kept []any
			before := live()
			for i := range documents {
				var value envelope
				require.NoError(t, read(fmt.Sprintf(`{"parameters":{"name":"name %d","large":"%s","list":["a %d",{"key %d":"b %d"},%d.5]}}`, i, large, i, i, i, i), &value))
				require.Len(t, value.Parameters["large"], len(large))
				kept = append(kept, value.Parameters["name"], value.Parameters["list"])
			}
			held := live() - before
			runtime.KeepAlive(kept)
			t.Logf("KEEP %d documents of 1 MiB hold %.1f MiB", documents, float64(held)/(1<<20))
			require.Less(t, held, int64(10<<20))
		})
	}
}
