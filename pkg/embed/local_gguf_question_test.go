//go:build localllm && !nolocalllm

package embed

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// textsModel stands in for the local model and notes the texts it works on.
type textsModel struct{ texts []string }

func (m *textsModel) Embed(_ context.Context, text string) ([]float32, error) {
	m.texts = append(m.texts, text)
	return []float32{1, 0}, nil
}
func (m *textsModel) ChunkText(text string, _, _ int) ([]string, error) { return []string{text}, nil }
func (m *textsModel) Dimensions() int                                   { return 2 }
func (m *textsModel) Close() error                                      { return nil }

// The local model gets each text of a call by itself, and each asks. What is done by then
// is not lost.
func TestLocalModelAsksForEachText(t *testing.T) {
	for name, wrap := range askingWrappers {
		t.Run(name, func(t *testing.T) {
			model := &textsModel{}
			provider := InBackground(wrap(&LocalGGUFEmbedder{model: model, modelName: "one"}))
			asked := 0
			vectors, err := provider.SendPieces(t.Context(), func() error {
				if asked++; asked == 3 {
					return ErrNotSent
				}
				return nil
			}, []string{"a", "b", "c", "d"})
			require.ErrorIs(t, err, ErrNotSent)
			require.Equal(t, 3, asked)
			require.Equal(t, []string{"a", "b"}, model.texts)
			require.Len(t, vectors, 4)
			require.NotNil(t, vectors[1])
			require.Nil(t, vectors[2])
		})
	}
}
