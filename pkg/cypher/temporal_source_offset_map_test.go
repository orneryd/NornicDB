package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A time has no date, so it must keep the source datetime's UTC offset
// even if the region used another offset on the placeholder date.
func TestTemporalTimeMapUsesSourceOffset(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(newTestMemoryEngine(t))
		for _, tc := range []struct{ source, offset string }{
			{"1984-09-11T12:00[Europe/Stockholm]", "+02:00"},
			{"1984-01-11T12:00[Europe/Stockholm]", "+01:00"},
			{"2025-07-17T12:00[America/St_Johns]", "-02:30"},
			{"1984-09-11T12:00+02:00", "+02:00"},
		} {
			t.Run(tc.source, func(t *testing.T) {
				result, err := exec.Execute(t.Context(),
					"WITH datetime($source) AS d RETURN d.offset AS zone, toString(time({time:d,second:42})) AS clock, time(d)=time({time:d}) AS same",
					map[string]any{"source": tc.source})
				require.NoError(t, err)
				require.Equal(t, [][]any{{tc.offset, "12:00:42" + tc.offset, true}}, result.Rows)
			})
		}
	})
}
