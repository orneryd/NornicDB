package cypher

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// MERGE of a relationship finds the stored one by a date or a time, however often and in
// whichever way it is repeated. It did not for values without an offset: their time zone
// is another Go value in a statement than after a read, and each MERGE made one more.
func TestRelationshipMergeFindsTemporalValues(t *testing.T) {
	at := func(zone *time.Location) time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 6000, zone) }
	kolkata := time.FixedZone("", 19800)
	values := map[string]struct {
		text      string
		parameter any
	}{
		"date":               {"date('2026-01-02')", CypherDate{Time: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}},
		"localdatetime":      {"localdatetime('2026-01-02T03:04:05.000006')", CypherLocalDateTime{Time: at(time.UTC)}},
		"localtime":          {"localtime('03:04:05.000006')", CypherLocalTime{Time: at(time.UTC)}},
		"time":               {"time('03:04:05.000006+05:30')", CypherTime{Time: at(kolkata)}},
		"datetime":           {"datetime('2026-01-02T03:04:05.000006+05:30')", CypherDateTime{Time: at(kolkata)}},
		"datetime with zone": {"datetime('2026-01-02T03:04:05[Europe/Berlin]')", nil},
		"list of dates":      {"[date('2026-01-02'), date('2026-01-03')]", []any{CypherDate{Time: time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)}, CypherDate{Time: time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC)}}},
		"list of localtimes": {"[localtime('03:04:05.000006')]", []any{CypherLocalTime{Time: at(time.UTC)}}},
		"duration":           {"duration('P1DT2H')", &CypherDuration{Days: 1, Hours: 2}},
		"list of durations":  {"[duration('P1DT2H')]", []any{&CypherDuration{Days: 1, Hours: 2}}},
		"text":               {"'a'", "a"},
	}
	for name, value := range values {
		for _, rule := range []bool{false, true} {
			for _, buffered := range []bool{false, true} {
				for _, way := range []string{"statements", "parameter", "rows", "one transaction"} {
					if value.parameter == nil && (way == "parameter" || way == "rows") {
						continue
					}
					t.Run(fmt.Sprintf("%s/rule %t/write-behind %t/%s", name, rule, buffered, way), func(t *testing.T) {
						options := storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true, WriteBehind: buffered, WriteBehindInterval: time.Hour}
						var exec *StorageExecutor
						var engine *storage.BadgerEngine
						open := func() {
							var err error
							engine, err = fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
							require.NoError(t, err)
							exec = NewStorageExecutor(storage.NewNamespacedEngine(engine, "test"))
						}
						run := func(query string) *ExecuteResult {
							t.Helper()
							result, err := exec.Execute(t.Context(), query, map[string]any{"v": value.parameter, "rows": []any{map[string]any{"k": value.parameter}, map[string]any{"k": value.parameter}}})
							require.NoError(t, err, query)
							return result
						}
						open()
						run("CREATE (:A)-[:OTHER]->(:B)")
						if rule {
							run("CREATE CONSTRAINT r FOR ()-[r:X]-() REQUIRE r.k IS UNIQUE")
						}
						query := "MATCH (a:A), (b:B) MERGE (a)-[r:X {k: " + value.text + "}]->(b) ON MATCH SET r.found = true"
						switch way {
						case "parameter":
							query = "MATCH (a:A), (b:B) MERGE (a)-[r:X {k: $v}]->(b) ON MATCH SET r.found = true"
						case "rows":
							query = "UNWIND $rows AS w MATCH (a:A), (b:B) MERGE (a)-[r:X {k: w.k}]->(b) ON MATCH SET r.found = true"
						}
						repeat := func() {
							if way == "one transaction" {
								run("BEGIN")
							}
							run(query)
							run(query)
							if way == "one transaction" {
								run("COMMIT")
							}
						}
						count := func() any { return run("MATCH ()-[r:X {found: true}]->() RETURN count(r)").Rows[0][0] }
						repeat()
						require.EqualValues(t, 1, count())
						repeat()
						require.EqualValues(t, 1, run("MATCH ()-[r:X]->() RETURN count(r)").Rows[0][0])
						require.NoError(t, engine.Close())
						open()
						repeat()
						require.EqualValues(t, 1, count(), "after a start")
						require.EqualValues(t, 1, run("MATCH ()-[r:X]->() RETURN count(r)").Rows[0][0], "after a start")
						require.NoError(t, engine.Close())
					})
				}
			}
		}
	}
}

// Values that differ stay two relationships, also when they show the same instant.
func TestRelationshipMergeKeepsDifferentTemporalValues(t *testing.T) {
	for _, pair := range [][2]string{
		{"date('2026-01-02')", "date('2026-01-03')"},
		{"localtime('03:04:05')", "localtime('03:04:05.000000001')"},
		{"localdatetime('2026-01-02T00:00:00')", "date('2026-01-02')"},
		{"time('03:04:05+05:30')", "time('21:34:05Z')"},
		{"time('03:04:05Z')", "localtime('03:04:05')"},
		{"datetime('2026-01-02T03:04:05+05:30')", "datetime('2026-01-01T21:34:05Z')"},
		{"datetime('2026-01-02T03:04:05[Europe/Berlin]')", "datetime('2026-01-02T03:04:05[Europe/Paris]')"},
		{"date('2026-01-02')", "'2026-01-02'"},
		{"duration('P1D')", "duration('PT24H')"},
		{"datetime('2026-10-25T02:30:00+02:00')", "datetime('2026-10-25T02:30:00+01:00')"},
		{"time('03:04:05+05:30')", "time('03:04:05+01:00')"},
		{"[date('2026-01-02')]", "[date('2026-01-03')]"},
	} {
		t.Run(pair[0]+" and "+pair[1], func(t *testing.T) {
			exec := NewStorageExecutor(newTestBadgerNamespacedStore(t))
			for _, query := range []string{"CREATE (:A)-[:OTHER]->(:B)",
				"MATCH (a:A), (b:B) MERGE (a)-[:X {k: " + pair[0] + "}]->(b)", "MATCH (a:A), (b:B) MERGE (a)-[:X {k: " + pair[1] + "}]->(b)",
				"MATCH (a:A), (b:B) MERGE (a)-[:X {k: " + pair[0] + "}]->(b)", "MATCH (a:A), (b:B) MERGE (a)-[:X {k: " + pair[1] + "}]->(b)"} {
				_, err := exec.Execute(t.Context(), query, nil)
				require.NoError(t, err, query)
			}
			result, err := exec.Execute(t.Context(), "MATCH ()-[r:X]->() RETURN count(r)", nil)
			require.NoError(t, err)
			require.EqualValues(t, 2, result.Rows[0][0])
		})
	}
}

// The comparison of the relationship MERGE, the key its batches keep relationships
// under, and Cypher's own equality give one answer for temporal values, also for a
// value that has been stored and read.
func TestRelationshipMergeEqualityFollowsCypher(t *testing.T) {
	at := func(zone *time.Location) time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 6, zone) }
	stored := func(value time.Time) time.Time {
		read, err := unmarshalTemporalTime(marshalTemporalTime(value))
		require.NoError(t, err)
		return read
	}
	zone, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	// The two moments that a clock in Berlin shows as 02:30 on the same day.
	first := time.Date(2026, 10, 25, 0, 30, 0, 0, time.UTC).In(zone)
	utc, india, berlin := at(time.UTC), at(time.FixedZone("", 19800)), at(time.FixedZone("CET", 3600))
	var values []any
	for _, value := range []time.Time{utc, stored(utc), india, stored(india), berlin, stored(berlin), utc.AddDate(0, 0, 1), utc.Add(1)} {
		values = append(values, CypherDate{Time: value}, CypherLocalTime{Time: value}, CypherTime{Time: value}, CypherLocalDateTime{Time: value}, CypherDateTime{Time: value}, CypherDateTime{Time: value, ZoneID: "Europe/Berlin"})
	}
	values = append(values, CypherDateTime{Time: first, ZoneID: "Europe/Berlin"}, CypherDateTime{Time: first.Add(time.Hour), ZoneID: "Europe/Berlin"}, CypherDateTime{Time: first}, CypherDateTime{Time: first.Add(time.Hour)},
		&CypherDuration{Days: 1, Hours: 2}, &CypherDuration{Days: 1, Seconds: 7200}, &CypherDuration{Hours: 26})
	for _, left := range values {
		leftKey, _ := relationshipMergeIdentityValuesKey(map[string]any{"p": left}, []string{"p"})
		for _, right := range values {
			equal := cypherEquality(left, right) == true
			rightKey, _ := relationshipMergeIdentityValuesKey(map[string]any{"p": right}, []string{"p"})
			require.Equal(t, equal, relationshipMergeValuesEqual(left, right), "%T %v and %T %v", left, left, right, right)
			require.Equal(t, equal, leftKey == rightKey, "the keys of %T %v and %T %v", left, left, right, right)
			require.Equal(t, equal, relationshipMergeValuesEqual([]any{left}, []any{right}), "in a list: %T %v and %T %v", left, left, right, right)
		}
	}
	t.Logf("in a statement %#v, from the store %#v", CypherDate{Time: utc}, CypherDate{Time: stored(utc)})
}
