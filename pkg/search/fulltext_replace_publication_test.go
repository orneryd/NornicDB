package search

import (
	"context"
	"errors"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type inspectingBM25Source struct {
	storage.Engine
	inspect func() error
}

func (e *inspectingBM25Source) IndexSourceStamp(context.Context) (string, error) {
	return "", e.inspect()
}

// First use of a vector file asks the source for its stamp between vector
// removal and reinstallation. Inspect the independently readable BM25 index
// at that point of the same mutation, without scheduling a reader by timing.
func TestBM25ReplacementRemainsVisibleDuringVectorInstallation(t *testing.T) {
	for _, refuse := range []bool{false, true} {
		name := "accepted"
		if refuse {
			name = "refused"
		}
		t.Run(name, func(t *testing.T) {
			e := &inspectingBM25Source{Engine: newNamespacedMemoryEngine(t), inspect: func() error { return nil }}
			s := NewService(e, 2, nil)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			s.SetIndexFlags(true, true)
			s.SetFulltextProperties([]string{"body"})
			require.NoError(t, s.IndexNode(&storage.Node{ID: "entry", Properties: map[string]any{"body": "previous body"}}))
			s.vectorStorageMode = "disk"
			s.SetVectorIndexPath(filepath.Join(t.TempDir(), "vectors"))
			s.SetPersistenceEnabled(true)
			var checked atomic.Bool
			var observedCount int
			var observedText string
			var observed bool
			sentinel := errors.New("source unavailable")
			e.inspect = func() error {
				if checked.Swap(true) {
					return nil
				}
				observedCount = s.FulltextDocCount()
				observedText, observed = indexedWords(s.fulltext(), "entry")
				if refuse {
					return sentinel
				}
				return nil
			}
			current := true
			s.buildMu.RLock()
			err := func() error {
				defer s.buildMu.RUnlock()
				return s.indexNodeOwned(t.Context(), &storage.Node{ID: "entry", Properties: map[string]any{"body": "next body"}, ChunkEmbeddings: [][]float32{{1, 0}}}, &current, installStored)
			}()
			require.True(t, checked.Load())
			require.Equal(t, 1, observedCount)
			require.True(t, observed)
			require.Equal(t, "body previous", observedText)
			if refuse {
				require.ErrorIs(t, err, sentinel)
				require.Zero(t, s.FulltextDocCount())
				return
			}
			require.NoError(t, err)
			got, ok := indexedWords(s.fulltext(), "entry")
			require.True(t, ok)
			require.Equal(t, "body next", got)
			require.Equal(t, 1, s.FulltextDocCount())
		})
	}
}
