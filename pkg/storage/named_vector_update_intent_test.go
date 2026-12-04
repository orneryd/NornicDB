package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeUpdateNamedVectorImageIntent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		preserve bool
	}{
		{name: "query mutation carries omitted vectors", preserve: true},
		{name: "complete image removes vectors", preserve: false},
	} {
		for _, mode := range []string{"transaction", "direct"} {
			t.Run(tc.name+"/"+mode, func(t *testing.T) {
				engine := newSidecarTestBadger(t)
				id := NodeID("test:named-vector-intent")
				_, err := engine.CreateNode(t.Context(), &Node{
					ID: id, Labels: []string{"Doc"},
					Properties:      map[string]any{"text": "before"},
					NamedEmbeddings: map[string][]float32{"title": {1, 2, 3}},
				})
				require.NoError(t, err)

				before, err := engine.GetNode(t.Context(), id)
				require.NoError(t, err)
				after := CopyNode(before)
				after.Properties["text"] = "after"
				after.NamedEmbeddings = nil
				request := NodeUpdateRequest{
					Before: before, After: after, PreserveStoredNamedEmbeddings: tc.preserve,
				}
				if mode == "direct" {
					require.NoError(t, engine.UpdateNode(t.Context(), request))
				} else {
					tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
					require.NoError(t, err)
					t.Cleanup(func() { _ = tx.Rollback() })
					require.NoError(t, tx.UpdateGraphNode(t.Context(), request))
					require.NoError(t, tx.Commit())
				}

				stored, err := engine.GetNode(t.Context(), id)
				require.NoError(t, err)
				require.Equal(t, "after", stored.Properties["text"])
				if tc.preserve {
					require.Equal(t, []float32{1, 2, 3}, stored.NamedEmbeddings["title"])
					require.Nil(t, after.NamedEmbeddings, "staging must not mutate the caller's image")
				} else {
					require.Nil(t, stored.NamedEmbeddings)
				}
			})
		}
	}
}
