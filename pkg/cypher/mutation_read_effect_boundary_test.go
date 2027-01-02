package cypher

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A READ procedure may still have an external observable effect. The native
// comparison's read-only storage cannot authorize invoking its handler twice.
func TestMutationDerivedOpaqueProcedureRunsOnce(t *testing.T) {
	for _, query := range []struct{ name, text string }{
		{"set_count", "MATCH (m:Doc {id:'m'}) SET m.copy=COUNT { CALL derivedonce.probe() YIELD v RETURN v }"},
		{"with_count", "WITH COUNT { CALL derivedonce.probe() YIELD v RETURN v } AS total MATCH (m:Doc {id:'m'}) SET m.copy=total"},
	} {
		t.Run(query.name, func(t *testing.T) {
			fixture := &callSubqueryEffectFixture{name: "derivedonce.probe", mode: ProcedureModeRead}
			fixture.register(t)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			t.Cleanup(cancel)
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{"CREATE (:Doc {id:'n',x:0}),(:Doc {id:'m',copy:-1}),(:Doc {id:'key-b',taken:0})"})
			const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=coalesce(t.taken,0)+1"
			_, err := peer.Execute(ctx, held, nil)
			require.NoError(t, err)
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, held, nil)
			require.NoError(t, err)
			wrapper, ok := nativeTransactionView(writer.storage)
			require.True(t, ok)
			advanced, err := wrapper.MutationReadOwner().MutationReadCutAdvanced(ctx)
			require.NoError(t, err)
			require.True(t, advanced, "the actual count read runs after a newer native holder")
			_, err = writer.Execute(ctx, query.text, nil)
			require.NoError(t, err)
			require.Equal(t, int64(1), fixture.calls.Load(), "certification must not replay the external handler")
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			result, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
			require.Equal(t, int64(1), fixture.calls.Load())
		})
	}
}
