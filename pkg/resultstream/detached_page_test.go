package resultstream

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReplayPagesAreIndependentlyMutable(t *testing.T) {
	for _, registered := range []bool{false, true} {
		name := "progressive"
		if registered {
			name = "registry"
		}
		t.Run(name, func(t *testing.T) {
			rows := [][]any{{"zero"}, {"one", map[string]any{"items": []any{"kept"}, "bytes": []byte{7}}}, {"two"}, {"three"}}
			stream, err := NewProgressive(rows, true, len(rows), nil)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, stream.Close()) })
			pull := func(n int) (*Page, error) { return stream.Pull(context.Background(), 1, n) }
			if registered {
				registry, err := NewRegistry(Config{})
				require.NoError(t, err)
				t.Cleanup(registry.Close)
				scope := Scope{Owner: "detached-page-owner", Database: "detached-page-db"}
				first, err := registry.Start(context.Background(), scope, stream, 1)
				require.NoError(t, err)
				require.Equal(t, [][]any{{"zero"}}, first.Rows)
				qid := first.QID
				pull = func(n int) (*Page, error) { return registry.Pull(context.Background(), scope, qid, n) }
			}
			page, err := pull(1)
			require.NoError(t, err)
			require.Equal(t, uint64(1), page.Position)
			require.Equal(t, uint64(2), page.Next)
			require.Equal(t, 1, cap(page.Rows), "page capacity must not expose later retained rows")

			page.Rows[0][0] = "changed cell"
			page.Rows[0][1].(map[string]any)["items"].([]any)[0] = "changed item"
			page.Rows[0][1].(map[string]any)["bytes"].([]byte)[0] = 9
			page.Rows[0] = []any{"changed header"}
			replay, err := pull(2)
			require.NoError(t, err)
			require.Equal(t, uint64(1), replay.Position)
			require.Equal(t, uint64(3), replay.Next)
			require.Equal(t, [][]any{{"one", map[string]any{"items": []any{"kept"}, "bytes": []byte{7}}}, {"two"}}, replay.Rows)
			require.Equal(t, "one", rows[1][0], "retained source must remain unchanged")
		})
	}
}

func TestScalarReplayPageCannotMutateRetainedRows(t *testing.T) {
	stream, err := NewProgressive([][]any{{0}, {1}, {2}}, true, 3, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	page, err := stream.Pull(context.Background(), 0, 2)
	require.NoError(t, err)
	require.Equal(t, 2, cap(page.Rows))
	require.Equal(t, 1, cap(page.Rows[0]), "row capacity must not expose another row's cells")
	page.Rows[0][0] = 99
	page.Rows[1] = []any{88}
	replay, err := stream.Pull(context.Background(), 0, 3)
	require.NoError(t, err)
	require.Equal(t, [][]any{{0}, {1}, {2}}, replay.Rows)
}
