package nornicdb

import (
	"slices"
	"testing"

	"github.com/orneryd/nornicdb/pkg/embed"
	"github.com/stretchr/testify/require"
)

// A call for several texts can need several requests. Those answered before one failed keep their
// vectors, and only the others have failed or are called again.
func TestTextsAnsweredBeforeARefusedRequestAreKept(t *testing.T) {
	for name, c := range map[string]struct {
		refused error
		calls   [][]int
	}{
		"a limit: the others wait":   {&embed.ProviderError{StatusCode: 429}, [][]int{{0, 1, 2, 3, 4}}},
		"a bad text: it is isolated": {&embed.ProviderError{StatusCode: 400}, [][]int{{0, 1, 2, 3, 4}, {2}, {3, 4}, {3}, {4}}},
	} {
		t.Run(name, func(t *testing.T) {
			var calls [][]int
			got, failed := map[int]int{}, map[int]error{}
			(&EmbedWorker{}).callIsolated([]int{0, 1, 2, 3, 4}, func(indexes []int) ([]*embed.DocumentChunkResult, []int, error) {
				calls = append(calls, slices.Clone(indexes))
				documents := make([]*embed.DocumentChunkResult, len(indexes))
				for i, index := range indexes {
					if index >= 2 && (index == 3 || len(indexes) > 1) {
						return documents, nil, c.refused
					}
					documents[i] = &embed.DocumentChunkResult{}
				}
				return documents, nil, nil
			}, func(index int, document *embed.DocumentChunkResult, err error) {
				if err != nil {
					failed[index] = err
					return
				}
				require.NotNil(t, document)
				got[index]++
			})
			require.Equal(t, c.calls, calls)
			if len(c.calls) == 1 {
				require.Equal(t, map[int]int{0: 1, 1: 1}, got)
				require.Len(t, failed, 3)
				return
			}
			require.Equal(t, map[int]int{0: 1, 1: 1, 2: 1, 4: 1}, got)
			require.Len(t, failed, 1)
			require.Contains(t, failed, 3)
		})
	}
}
