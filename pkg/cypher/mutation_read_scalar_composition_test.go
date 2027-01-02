package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedScalarCompositionDirectGuards(t *testing.T) {
	for _, tc := range []struct{ name, projection, rhs string }{
		{"scalar_only", "WITH n,s,s+1 AS t", "t"},
		{"mixed", "WITH n,s,n.k+s AS t", "t"},
		{"noop_compound", "WITH n,s,n.k+s AS t", "t-t"},
		{"shared_dependency", "WITH n,s,s+1 AS a,s+2 AS b WITH s,a+b AS t", "t"},
		{"chain", "WITH n,s,s+1 AS a WITH n,s,a+1 AS b WITH s,n.k+b AS t", "t"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0,k:0})"})
			const held = "MERGE (key:Doc {id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
			for _, q := range []string{held, "MATCH(n:Counted) SET n.score=5", "COMMIT"} {
				_, err := peer.Execute(ctx, q, nil)
				require.NoError(t, err)
			}
			_, action := writer.Execute(ctx, "MATCH(n:Counted) WITH n,n.score AS s "+tc.projection+" "+held+" WITH s,t WHERE s>=0 AND t>=0 MATCH(m:Doc{id:'m'}) SET m.copy="+tc.rhs, nil)
			_, commit := writer.Execute(ctx, "COMMIT", nil)
			durable, err := setup.Execute(ctx, "MATCH(n:Counted),(m:Doc{id:'m'}),(key:Doc{id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
			require.NoError(t, err)
			t.Logf("action=%v commit=%v durable=%v", action, commit, durable.Rows)
			require.NoError(t, action)
			require.ErrorIs(t, commit, storage.ErrConflict)
			require.Equal(t, [][]any{{int64(5), int64(-1), int64(1)}}, durable.Rows)
		})
	}
}

func TestMutationDerivedScalarCompositionKeepsOwnPhases(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0,k:0})"})
	const held = "MERGE (key:Doc {id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
	for _, q := range []string{held, "COMMIT"} {
		_, err := peer.Execute(ctx, q, nil)
		require.NoError(t, err)
	}
	_, err := writer.Execute(ctx, "MATCH(n:Counted) WITH n,n.score AS s SET n.score=99 WITH n,s,s+1 AS a WITH s,a+n.k AS t "+held+" WITH s,t WHERE s=0 AND t=1 MATCH(m:Doc{id:'m'}) SET m.copy=t", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	result, err := setup.Execute(ctx, "MATCH(n:Counted),(m:Doc{id:'m'}),(key:Doc{id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(99), int64(1), int64(2)}}, result.Rows)
}

func TestMutationDerivedScalarSharedPredicateDAG(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0}),(:Counted {score:0,k:0})"})
	const held = "MERGE (key:Doc {id:'key-b'}) SET key.taken=coalesce(key.taken,0)+1"
	for _, query := range []string{held, "MATCH(n:Counted) SET n.score=5", "COMMIT"} {
		_, err := peer.Execute(ctx, query, nil)
		require.NoError(t, err)
	}
	var query strings.Builder
	query.WriteString("MATCH(n:Counted) WITH n.score AS s0 ")
	for i := 1; i <= 20; i++ {
		fmt.Fprintf(&query, "WITH s%d+1 AS a%d,s%d+2 AS b%d WITH a%d+b%d AS s%d ", i-1, i, i-1, i, i, i, i)
	}
	query.WriteString(held + " WITH s20 WHERE s20>=0 WITH count(*) AS total MATCH(m:Doc{id:'m'}) SET m.copy=total")
	_, err := writer.Execute(ctx, query.String(), nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	result, err := setup.Execute(ctx, "MATCH(n:Counted),(m:Doc{id:'m'}),(key:Doc{id:'key-b'}) RETURN n.score,m.copy,key.taken", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(5), int64(1), int64(2)}}, result.Rows)
}
