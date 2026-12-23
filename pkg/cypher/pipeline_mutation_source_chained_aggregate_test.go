package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Aggregate builders belong to one projection; emitted rows retain only
// immutable binding provenance for the next grouping operation.
func TestMutationSourcesAcrossGrowingAggregateProjections(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		want        [][]any
	}{
		{"grow", "WITH a, count(*) AS c WITH a, c, count(a) AS d RETURN c, d", [][]any{{int64(1), int64(1)}}},
		{"shrink then grow", "WITH a, count(a) AS c, count(a) AS d WITH a, collect(c) AS cs WITH a, cs, count(a) AS e RETURN cs, e", [][]any{{[]any{int64(1)}, int64(1)}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec, _ := newTestExecutor(t)
			ctx := context.Background()
			_, err := exec.Execute(ctx, "CREATE (:Probe {id:'a'})", nil)
			require.NoError(t, err)
			result, err := exec.Execute(ctx, "MATCH (a:Probe {id:'a'}) SET a.lock = 1 "+tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, tc.want, result.Rows)
		})
	}
}

func TestMutationSourceChainedAggregatesRetainStaleAlias(t *testing.T) {
	ctx := context.Background()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"})
	_, err := peer.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x=1", nil)
	require.NoError(t, err)
	_, err = peer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireStaleSourceWriteRejected(t, ctx, setup, writer,
		"MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) SET m.marker=1 WITH m, collect(n.x) AS xs WITH m, xs, count(m) AS c WITH m, xs, c, count(m) AS d SET m.copy=xs[0] RETURN m.copy",
		"MATCH (m:Doc {id:'m'}) RETURN m.copy")
	result, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) RETURN n.x, m.copy, m.marker", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1), int64(-1), nil}}, result.Rows, "the peer survives and every refused write is rolled back")
}
