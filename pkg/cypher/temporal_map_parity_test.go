package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Expected values and failure classes were checked with Neo4j 5.26.30.
func TestTemporalMapParity(t *testing.T) {
	withParserTypes(t, func(t *testing.T) {
		exec := NewStorageExecutor(newTestMemoryEngine(t))
		for _, tc := range []struct {
			expr string
			want any
		}{
			{"datetime({year:2024,month:11,day:3,hour:1,minute:30,timezone:'America/New_York'}).epochSeconds", int64(1730611800)},
			{"datetime({year:2024,month:10,day:27,hour:2,minute:30,timezone:'Europe/Paris'}).offset", "+02:00"},
			{"toString(date({year:1817,week:null}))", "1816-12-30"},
			{"toString(date({year:null,month:10,day:11}))", "0000-10-11"},
			{"toString(date({date:date('2024-08-21'),month:null,day:null}))", "2024-01-01"},
			{"toString(date.truncate('month',date('1984-10-11'),{day:5}))", "1984-10-05"},
			{"toString(duration({weeks:1}))", "P7D"},
			{"date(null)", nil},
		} {
			t.Run(tc.expr, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), "RETURN "+tc.expr+" AS v", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{tc.want}}, result.Rows)
			})
		}
		const arg = "Neo.ClientError.Statement.ArgumentError"
		const failed = "Neo.DatabaseError.Statement.ExecutionFailed"
		for _, tc := range []struct{ expr, code, msg string }{
			{"date({date:date(null),week:2,dayOfWeek:3})", arg, "Cannot construct date from: NO_VALUE"},
			{"datetime({date:date(null),week:2})", arg, "Cannot construct date from: NO_VALUE"},
			{"localdatetime({date:date(null),week:2})", arg, "Cannot construct date from: NO_VALUE"},
			{"duration({weeks:null})", failed, "weeks must be a number value"},
			{"duration({seconds:null})", failed, "seconds must be a number value"},
			{"date.truncate('month',localdatetime('1984-10-11T00:00:00'),{day:-2})", arg, "Invalid value for DayOfMonth"},
			{"datetime.truncate('day',localdatetime('1984-10-11T00:00:00'),{nanosecond:-2})", arg, "Invalid value for Nanosecond"},
			{"date.truncate('month',date('2020-02-10'),{day:31})", arg, "Invalid date 'FEBRUARY 31'"},
		} {
			t.Run(tc.expr, func(t *testing.T) {
				_, err := exec.Execute(t.Context(), "RETURN "+tc.expr+" AS v", nil)
				require.Error(t, err)
				require.Contains(t, statusText(err), tc.code)
				require.Contains(t, err.Error(), tc.msg)
			})
		}
	})
}
