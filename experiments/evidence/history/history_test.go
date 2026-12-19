package history

import (
	"testing"

	nd "github.com/orneryd/nornicdb/pkg/nornicdb"
	"github.com/stretchr/testify/require"
)

func TestEffectiveAndRecordedTime(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	cfg := nd.DefaultConfig()
	cfg.Database.AsyncWritesEnabled = false
	cfg.Database.EncryptionMode = "plaintext"
	db, err := nd.Open(dir, cfg)
	require.NoError(t, err)
	defer func() {
		if db != nil {
			require.NoError(t, db.Close())
		}
	}()
	a := Version{"c", "a", "one", "support", 1, 30, 1}
	b := Version{"c", "b", "two", "support", 1, 30, 1}
	copyB := Version{"c", "b", "one", "support", 5, 25, 2}
	dispute := Version{"c", "b", "one", "dispute", 10, 20, 3}
	gone := Version{"c", "b", "", "withdraw", 10, 20, 4}
	for _, v := range []Version{b, a, copyB, copyB, dispute, gone, {"other", "a", "", "withdraw", 1, 30, 1}} {
		require.NoError(t, Append(ctx, db, v))
	}
	count, e := db.Cypher(ctx, "MATCH (n:EvidenceRevision) RETURN count(n) AS total", nil)
	require.NoError(t, e)
	require.Equal(t, int64(6), count[0]["total"])
	verify := func() {
		t.Helper()
		for _, tc := range []struct {
			day, cut int64
			want     []Version
		}{
			{0, 5, nil}, {1, 0, nil}, {1, 1, []Version{a, b}}, {10, 1, []Version{a, b}},
			{5, 2, []Version{a, copyB}}, {10, 3, []Version{a, dispute}}, {10, 4, []Version{a}},
			{20, 4, []Version{a, copyB}}, {25, 4, []Version{a, b}}, {30, 4, nil},
		} {
			got, e := At(ctx, db, "c", tc.day, tc.cut)
			require.NoError(t, e)
			require.Equal(t, tc.want, got, "day=%d cutoff=%d", tc.day, tc.cut)
		}
	}
	verify()
	require.NoError(t, db.Close())
	db, err = nd.Open(dir, cfg)
	require.NoError(t, err)
	verify()
	clash := copyB
	clash.Origin = "three"
	require.NoError(t, Append(ctx, db, clash))
	got, e := At(ctx, db, "c", 10, 2)
	require.ErrorContains(t, e, "ambiguous")
	require.Nil(t, got)
	got, e = At(ctx, db, "c", 10, 3)
	require.NoError(t, e)
	require.Equal(t, []Version{a, dispute}, got)
	_, e = At(ctx, db, "", 1, 1)
	require.Error(t, e)
	for _, bad := range []Version{{}, {"c", "a", "x", "no", 1, 2, 1}, {"c", "a", "x", "support", 3, 2, 1}} {
		require.Error(t, Append(ctx, db, bad))
	}
}
