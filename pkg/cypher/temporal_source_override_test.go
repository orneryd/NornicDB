package cypher

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Neo4j 5.26.30 applies clock fields on the source side of the conversion.
// Moving the hour can also change which day the target sees.
func TestTemporalMapOverridesBeforeZoneConversion(t *testing.T) {
	const tm = "WITH time({hour:12, minute:31, second:14, timezone:'+01:00'}) AS t RETURN "
	const dt = "WITH datetime({year:1984, month:10, day:11, hour:12, timezone:'+01:00'}) AS d RETURN "
	const day = "datetime({year:1984, month:10, day:28, time:t, "
	cases := []struct{ query, want string }{
		{tm + day + "hour:5, timezone:'+05:00'})", "1984-10-28T09:31:14+05:00"},
		{tm + "time({time:t, hour:5, timezone:'+05:00'})", "09:31:14+05:00"},
		{dt + "datetime({datetime:d, hour:5, timezone:'+05:00'})", "1984-10-11T09:00+05:00"},
		{tm + day + "minute:5, second:6, timezone:'+05:30'})", "1984-10-28T16:35:06+05:30"},
		{tm + day + "hour:5, timezone:'Pacific/Honolulu'})", "1984-10-27T18:31:14-10:00[Pacific/Honolulu]"},
		// An epoch has no source zone. Its clock is set in the requested zone.
		{"RETURN datetime({epochSeconds:1700000000, hour:5, timezone:'+02:00'})", "2023-11-15T05:13:20+02:00"},
		{"RETURN datetime({epochMillis:1700000000123, minute:5, timezone:'+02:30'})", "2023-11-15T00:05:20.123+02:30"},
		{"RETURN datetime({epochSeconds:1700000000, hour:5, timezone:'Europe/Paris'})", "2023-11-14T05:13:20+01:00[Europe/Paris]"},
		{tm + day + "timezone:'+05:00'})", "1984-10-28T16:31:14+05:00"},
		{tm + "time({time:t, timezone:'+05:00'})", "16:31:14+05:00"},
		{dt + "datetime({datetime:d, timezone:'+05:00'})", "1984-10-11T16:00+05:00"},
	}
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(newTestMemoryEngine(t))
		for _, tc := range cases {
			t.Run(tc.want, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), tc.query+" AS result", nil)
				require.NoError(t, err)
				require.Len(t, result.Rows, 1)
				require.Len(t, result.Rows[0], 1)
				require.Equal(t, tc.want, fmt.Sprint(result.Rows[0][0]), tc.query)
			})
		}
	})
}
