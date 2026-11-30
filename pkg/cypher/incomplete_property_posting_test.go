package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestKnownIncompletePointPostingUsesGraph(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		fixture := newSeedFixture(t,
			"CREATE INDEX left_key FOR (n:Left) ON (n.key)",
			"CREATE INDEX right_key FOR (n:Right) ON (n.key)",
			"CREATE (n:Left:Right {key:'hit', id:'original'})-[:LINK]->(:End)",
		)
		seedDropIndexEntry(t, fixture, "Right", "key", "hit")
		for _, query := range []string{
			"MATCH (n:Left:Right {key:'hit'}) RETURN n.id",
			"OPTIONAL MATCH (n:Left:Right) WHERE n.key='hit' RETURN n.id",
			"MATCH (n:Left:Right)-[:LINK]->(:End) WHERE n.key='hit' RETURN n.id",
			"CALL { MATCH (n:Left:Right {key:'hit'}) RETURN n.id AS id } RETURN id",
			"UNWIND ['hit'] AS key MATCH (n:Left:Right {key:key}) RETURN n.id",
			"MERGE (n:Left:Right {key:'hit'}) RETURN n.id",
		} {
			got, _ := fixture.query(t, query, nil)
			require.Equal(t, []string{"original"}, got, query)
		}
		got, _ := fixture.query(t, "MATCH (n:Left:Right) RETURN count(n)", nil)
		require.Equal(t, []string{"1"}, got)
	})
}
