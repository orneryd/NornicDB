package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Neo4j 5.26.30: a dayOfWeek or dayOfQuarter given with a base date selects
// within the base date's own week or quarter instead of being dropped
// (N152-710). datetime({datetime: d, ...}) and localdatetime({date: d, ...})
// read the same date builder.
func TestN152710TemporalSelectorFieldsUseBaseDateWeekAndQuarter(t *testing.T) {
	withParserTypes(t, func(t *testing.T) {
		exec := NewStorageExecutor(newTestMemoryEngine(t))
		for _, tc := range []struct {
			expr string
			want any
		}{
			{"toString(date({date: date('2024-05-17'), dayOfWeek: 1}))", "2024-05-13"},
			{"toString(date({date: date('2024-05-17'), dayOfQuarter: 3}))", "2024-04-03"},
			{"toString(datetime({datetime: datetime('2024-05-17T13:45:56+02:00'), dayOfWeek: 1}))", "2024-05-13T13:45:56+02:00"},
			{"toString(localdatetime({date: date('2024-05-17'), dayOfWeek: 1}))", "2024-05-13T00:00:00"},
			{"toString(date({date: date('2024-05-17'), dayOfWeek: 7}))", "2024-05-19"},
			{"toString(date({date: date('2024-05-17'), dayOfQuarter: 1}))", "2024-04-01"},
			{"toString(date({date: date('2021-01-01'), dayOfWeek: 1}))", "2020-12-28"},
			{"toString(date({date: date('2024-05-17'), week: 20, dayOfWeek: 1}))", "2024-05-13"},
			{"toString(date({date: date('2024-05-17'), quarter: 2, dayOfQuarter: 3}))", "2024-04-03"},
		} {
			t.Run(tc.expr, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), "RETURN "+tc.expr+" AS v", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{tc.want}}, result.Rows)
			})
		}
	})
}

// Neo4j 5.26.30: a truncate's fields map replaces every component it names,
// date and clock alike, on the truncated value, and the truncated value is
// the base a dayOfWeek or dayOfQuarter selects from (N152-714).
func TestN152714TemporalTruncateApplyAllReplacementFields(t *testing.T) {
	withParserTypes(t, func(t *testing.T) {
		exec := NewStorageExecutor(newTestMemoryEngine(t))
		for _, tc := range []struct {
			expr string
			want any
		}{
			// The reported values.
			{"toString(datetime.truncate('day', datetime('2024-05-17T13:45:56.123456789+02:00'), {hour: 8}))", "2024-05-17T08:00:00+02:00"},
			{"toString(date.truncate('year', date('2024-05-17'), {month: 3}))", "2024-03-01"},
			{"toString(time.truncate('day', time('13:45:56.123456789+02:00'), {hour: 8}))", "08:00:00+02:00"},
			{"toString(datetime.truncate('day', datetime('2024-05-17T13:45:56Z'), {hour: 8, timezone: 'Europe/Berlin'}))", "2024-05-17T08:00:00+02:00[Europe/Berlin]"},
			// Clock fields in every clocked type.
			{"toString(localdatetime.truncate('day', localdatetime('2024-05-17T13:45:56'), {hour: 8}))", "2024-05-17T08:00:00"},
			{"toString(localtime.truncate('day', localtime('13:45:56.123456789'), {hour: 8}))", "08:00:00"},
			{"toString(localdatetime.truncate('hour', localdatetime('2024-05-17T13:45:56'), {minute: 30}))", "2024-05-17T13:30:00"},
			{"toString(time.truncate('hour', time('13:45:56+02:00'), {minute: 30}))", "13:30:00+02:00"},
			{"toString(localtime.truncate('minute', localtime('13:45:56'), {second: 30}))", "13:45:30"},
			{"localdatetime.truncate('second', localdatetime('2024-05-17T13:45:56.123456789'), {millisecond: 250}).millisecond", int64(250)},
			{"time.truncate('second', time('13:45:56.123456789+02:00'), {millisecond: 250}).millisecond", int64(250)},
			{"localdatetime.truncate('second', localdatetime('2024-05-17T13:45:56.123456789'), {microsecond: 750}).microsecond", int64(750)},
			// Date fields in every dated type.
			{"toString(date.truncate('day', date('2024-05-17'), {year: 2020}))", "2020-05-17"},
			{"toString(datetime.truncate('month', datetime('2024-05-17T13:45:56Z'), {year: 2020}))", "2020-05-01T00:00:00Z"},
			{"toString(datetime.truncate('year', datetime('2024-05-17T13:45:56+02:00'), {month: 3}))", "2024-03-01T00:00:00+02:00"},
			{"toString(localdatetime.truncate('year', localdatetime('2024-05-17T13:45:56'), {month: 3}))", "2024-03-01T00:00:00"},
			{"toString(date.truncate('year', date('2024-05-17'), {quarter: 2}))", "2024-04-01"},
			{"toString(datetime.truncate('year', datetime('2024-05-17T13:45:56Z'), {quarter: 3}))", "2024-07-01T00:00:00Z"},
			{"toString(date.truncate('year', date('2024-05-17'), {week: 20}))", "2024-05-13"},
			{"toString(localdatetime.truncate('year', localdatetime('2024-05-17T13:45:56'), {week: 20}))", "2024-05-13T00:00:00"},
			{"toString(date.truncate('year', date('2024-05-17'), {ordinalDay: 100}))", "2024-04-09"},
			{"toString(datetime.truncate('year', datetime('2024-05-17T13:45:56Z'), {ordinalDay: 100}))", "2024-04-09T00:00:00Z"},
			{"toString(date.truncate('year', date('2024-05-17'), {dayOfQuarter: 3}))", "2024-01-03"},
			{"toString(localdatetime.truncate('year', localdatetime('2024-05-17T13:45:56'), {dayOfQuarter: 3}))", "2024-01-03T00:00:00"},
			// A month override clamps the truncated value's day, as date() does.
			{"toString(date.truncate('day', date('2024-05-31'), {month: 2}))", "2024-02-29"},
			// Fields already applied, kept in the same table as the full set.
			{"toString(date.truncate('month', date('2024-05-17'), {day: 5}))", "2024-05-05"},
			{"toString(date.truncate('week', date('2024-05-17'), {dayOfWeek: 2}))", "2024-05-14"},
			{"localdatetime.truncate('millisecond', localdatetime('2024-05-17T13:45:56.123456789'), {nanosecond: 2}).nanosecond", int64(123000002)},
			{"toString(datetime.truncate('century', date('2017-10-11'), {timezone: 'Europe/Stockholm'}))", "2000-01-01T00:00:00+01:00[Europe/Stockholm]"},
		} {
			t.Run(tc.expr, func(t *testing.T) {
				result, err := exec.Execute(t.Context(), "RETURN "+tc.expr+" AS v", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{tc.want}}, result.Rows)
			})
		}

		// A day no month has is still an error with the month it names.
		_, err := exec.Execute(t.Context(), "RETURN date.truncate('day', date('2020-01-31'), {month: 2, day: 31}) AS v", nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "Invalid date 'FEBRUARY 31'")
	})
}
