package nornicdb

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A change of the indexes prepares full-text indexes ahead of a question only where a start
// does: not where search is switched off, nor where it is built on first use. The first
// question to an index has it prepared there, and no other, also after the first use of the
// built-in search.
func TestFulltextIndexIsPreparedAheadOnlyWhereSearchIs(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		warming string
		ahead   bool
	}{{"as installed", true, "startup", true}, {"switched off", false, "startup", false}, {"on first use", true, "lazy", false}} {
		t.Run(tc.name, func(t *testing.T) {
			config := plaintextTestConfig()
			config.Memory.EmbeddingEnabled = false
			config.Memory.SearchBM25Enabled, config.Memory.SearchVectorEnabled = tc.enabled, tc.enabled
			config.Memory.SearchBM25Warming, config.Memory.SearchVectorWarming = tc.warming, tc.warming
			config.Database.AsyncWritesEnabled = false
			db, err := Open("", config)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, db.Close()) })
			run := func(statement string) [][]interface{} {
				t.Helper()
				result, err := db.ExecuteCypher(t.Context(), statement, nil)
				require.NoError(t, err, statement)
				return result.Rows
			}
			run("UNWIND range(1, 500) AS i CREATE (:Doc {text: 'camera ' + i, title: 'title'})")
			run("CREATE INDEX unrelated FOR (n:Doc) ON (n.title)")
			run("CREATE FULLTEXT INDEX docs FOR (n:Doc) ON EACH [n.text]")
			run("CREATE FULLTEXT INDEX titles FOR (n:Doc) ON EACH [n.title]")
			run("DROP INDEX unrelated")
			svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), db.storage)
			require.NoError(t, err)
			copies := func() (names []string) {
				for _, status := range svc.FulltextRetention() {
					names = append(names, status.Index)
				}
				return names
			}
			state := func() string {
				return fmt.Sprint(run("SHOW INDEXES YIELD name, state WHERE name IN ['docs', 'titles'] RETURN state ORDER BY name"))
			}
			if !tc.ahead {
				require.Equal(t, "[[ONLINE] [ONLINE]]", state(), "nobody is about to prepare them")
			}
			if tc.ahead {
				require.Eventually(t, func() bool { return len(copies()) == 2 }, 10*time.Second, time.Millisecond)
				return
			}
			require.Never(t, func() bool { return len(copies()) > 0 }, 500*time.Millisecond, 10*time.Millisecond, "nobody has asked")
			require.Equal(t, "[[1]]", fmt.Sprint(run("CALL db.index.fulltext.queryNodes('docs', '499') YIELD node RETURN count(node)")))
			require.Equal(t, []string{"docs"}, copies())
			require.NoError(t, svc.EnsureWarm(t.Context()))
			run("CREATE FULLTEXT INDEX both FOR (n:Doc) ON EACH [n.text, n.title]")
			require.Never(t, func() bool { return len(copies()) > 1 }, 500*time.Millisecond, 10*time.Millisecond, "nobody has asked them")
			require.Equal(t, "[[ONLINE] [ONLINE]]", state())
			require.Equal(t, "[[500]]", fmt.Sprint(run("CALL db.index.fulltext.queryNodes('titles', 'title') YIELD node RETURN count(node)")))
			require.Equal(t, []string{"docs", "titles"}, copies())
		})
	}
}
