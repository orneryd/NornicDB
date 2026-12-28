package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestF4CurrentAdjacentSetClauses(t *testing.T) {
	for _, tc := range []struct {
		name, query string
	}{
		{"aggregate", "MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc) SET m.copy=c SET m.flag=1 RETURN m.copy,m.flag"},
		{"scalar first", "MATCH (m:Doc) SET m.copy=COUNT { MATCH (:Counted) } SET m.flag=1 RETURN m.copy,m.flag"},
		{"scalar second", "MATCH (m:Doc) SET m.flag=1 SET m.copy=COUNT { MATCH (:Counted) } RETURN m.copy,m.flag"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant"))
			_, err := exec.Execute(t.Context(), "CREATE (:Doc {id:'m'}), (:Counted)", nil)
			require.NoError(t, err)
			got, err := exec.Execute(t.Context(), tc.query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1), int64(1)}}, got.Rows)
		})
	}
}

func TestF4CurrentCallCertifiedAfterOuterWriteLock(t *testing.T) {
	const merge = "MERGE (k:Doc {id:'key-b'}) SET k.taken=coalesce(k.taken,0)+1"
	for _, tc := range []struct {
		name, inner string
		changed     bool
	}{
		{"unchanged aggregate", "MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc {id:'m'}) SET m.copy=c", false},
		{"changed aggregate", "MATCH (s:Counted) WITH count(s) AS c MATCH (m:Doc {id:'m'}) SET m.copy=c", true},
		{"unchanged scalar", "MATCH (m:Doc {id:'m'}) SET m.copy=COUNT { MATCH (:Counted) }", false},
		{"changed scalar", "MATCH (m:Doc {id:'m'}) SET m.copy=COUNT { MATCH (:Counted) }", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			setup, writer, peer, _ := newStaleSourceWriterFixture(t, ctx, []string{
				"CREATE (:Doc {id:'n',x:0}), (:Doc {id:'m',copy:-1}), (:Doc {id:'key-b',taken:0})",
			})
			_, err := peer.Execute(ctx, merge, nil)
			require.NoError(t, err)
			if tc.changed {
				_, err = peer.Execute(ctx, "CREATE (:Counted)", nil)
				require.NoError(t, err)
			}
			_, err = peer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "CALL () { "+tc.inner+" } "+merge, nil)
			want := []any{int64(0), int64(2)}
			if tc.changed {
				require.ErrorIs(t, err, storage.ErrConflict)
				_, err = writer.Execute(ctx, "COMMIT", nil)
				require.Error(t, err)
				want = []any{int64(-1), int64(1)}
			} else {
				require.NoError(t, err)
				_, err = writer.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err)
			}
			got, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}), (k:Doc {id:'key-b'}) RETURN m.copy,k.taken", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{want}, got.Rows)
		})
	}
}
