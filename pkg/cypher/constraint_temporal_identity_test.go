package cypher

import (
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The same temporal property can carry different location pointers before and
// after encoding. Constraint admission and write validation must agree with
// the canonical identity used to rebuild the durable UNIQUE cache.
func TestConstraintTemporalIdentity(t *testing.T) {
	rules := []struct{ name, seed, ddl string }{
		{"unique", "CREATE (:Doc {k:%s,j:1})", "CREATE CONSTRAINT uk FOR (n:Doc) REQUIRE n.k IS UNIQUE"},
		{"composite", "CREATE (:Doc {k:%s,j:1})", "CREATE CONSTRAINT uk FOR (n:Doc) REQUIRE (n.k,n.j) IS UNIQUE"},
		{"node_key", "CREATE (:Doc {k:%s,j:1})", "CREATE CONSTRAINT uk FOR (n:Doc) REQUIRE (n.k) IS NODE KEY"},
		{"relationship", "CREATE ()-[:R {k:%s}]->()", "CREATE CONSTRAINT uk FOR ()-[r:R]-() REQUIRE r.k IS UNIQUE"},
	}
	values := []struct{ name, expression, duplicate, different string }{
		{"datetime", "datetime('2026-01-02T03:04:05+05:30')", "", "datetime('2026-01-02T03:04:06+05:30')"},
		{"named_zone", "datetime('2026-01-02T03:04:05+01:00[Europe/Paris]')", "", "datetime('2026-01-02T03:04:06+01:00[Europe/Paris]')"},
		{"time", "time('03:04:05+05:30')", "", "time('03:04:06+05:30')"},
		{"parameter", "$v", "", "$different"},
		{"duration", "duration('PT1S')", "", "duration('PT2S')"},
		{"duration_normalized", "duration('PT60S')", "duration('PT1M')", "duration('PT2M')"},
		{"duration_calendar", "duration('P1D')", "", "duration('PT24H')"},
		{"duration_parameter", "$duration", "", "duration('PT2S')"},
	}
	for _, rule := range rules {
		for _, value := range values {
			for _, phase := range []string{"backfill", "same_transaction", "separate_transactions"} {
				t.Run(rule.name+"/"+value.name+"/"+phase, func(t *testing.T) {
					dir := t.TempDir()
					open := func() *storage.BadgerEngine {
						b, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: dir, LowMemory: true}))
						require.NoError(t, err)
						return b
					}
					b := open()
					e := NewStorageExecutor(storage.NewNamespacedEngine(b, "test"))
					execute := func(query string) error {
						// Parse anew on each call to avoid accidentally sharing a Location.
						v, err := time.Parse(time.RFC3339, "2026-01-02T03:04:05+05:30")
						require.NoError(t, err)
						_, err = e.Execute(t.Context(), query, map[string]interface{}{"v": v, "different": v.Add(time.Second), "duration": &CypherDuration{Seconds: 1}})
						return err
					}
					seed := fmt.Sprintf(rule.seed, value.expression)
					duplicate := value.duplicate
					if duplicate == "" {
						duplicate = value.expression
					}
					repeated := fmt.Sprintf(rule.seed, duplicate)
					switch phase {
					case "backfill":
						require.NoError(t, execute(seed))
						require.NoError(t, execute(repeated))
						require.Error(t, execute(rule.ddl), "duplicate existing temporal values must reject DDL")
					case "same_transaction":
						require.NoError(t, execute(rule.ddl))
						require.Error(t, execute(seed+" "+repeated), "duplicates within one transaction must reject the write")
					default:
						require.NoError(t, execute(rule.ddl))
						require.NoError(t, execute(seed))
						require.Error(t, execute(repeated), "a separately decoded temporal value must conflict")
					}
					if phase != "backfill" {
						require.NoError(t, execute(fmt.Sprintf(rule.seed, value.different)), "different temporal values must remain admissible")
					}
					require.NoError(t, b.Close())
					reopened := open()
					require.NoError(t, reopened.Close(), "rejected operations must leave a reopenable database")
				})
			}
		}
	}
}
