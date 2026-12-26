package storage

import (
	"bytes"
	"fmt"
	"math/rand"
	"runtime/metrics"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Close writes the memory table to disk and merges it into the store. What the
// process allocates for that is less than the data for 24 MiB of text, and less
// than three times the data for 24 MiB of vectors, which do not compress.
func TestStoreCloseAllocatesLittleForItsTables(t *testing.T) {
	const nodes, width = 1536, 16 << 10 // 24 MiB, less than one memory table.
	section := bytes.Repeat([]byte("Goods checked, status recorded. "), 32)
	for _, tc := range []struct {
		name  string
		limit int // MiB
		value func(*rand.Rand) any
	}{
		{"text", 24, func(rng *rand.Rand) any {
			head := fmt.Sprintf("Report %016x. ", rng.Uint64())
			return head + string(bytes.Repeat(section, width/len(section)))
		}},
		{"vectors", 72, func(rng *rand.Rand) any {
			vector := make([]float64, width/8)
			for i := range vector {
				vector[i] = rng.Float64()
			}
			return vector
		}},
	} {
		for _, key := range [][]byte{nil, bytes.Repeat([]byte{7}, 32)} {
			t.Run(fmt.Sprintf("%s/encrypted=%t", tc.name, key != nil), func(t *testing.T) {
				options := BadgerOptions{DataDir: t.TempDir(), HighPerformance: true, EncryptionKey: key}
				if key != nil {
					options.EncryptionSuite = BadgerEncryptionXChaCha20Poly1305
				}
				engine, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
				require.NoError(t, err)
				rng := rand.New(rand.NewSource(1))
				var last any
				for first := 0; first < nodes; first += 64 {
					var batch []*Node
					for i := first; i < first+64; i++ {
						last = tc.value(rng)
						batch = append(batch, &Node{ID: NodeID(fmt.Sprintf("db:%06d", i)), Labels: []string{"Report"},
							Properties: map[string]any{"value": last}})
					}
					require.NoError(t, engine.BulkCreateNodes(t.Context(), batch))
				}

				allocated := func() uint64 {
					sample := []metrics.Sample{{Name: "/gc/heap/allocs:bytes"}}
					metrics.Read(sample)
					return sample[0].Value.Uint64()
				}
				before := allocated()
				require.NoError(t, engine.Close())
				if !policyTestRaceDetector { // There a sync.Pool drops buffers on purpose.
					require.Less(t, int(allocated()-before)>>20, tc.limit)
				}

				engine, err = fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options))
				require.NoError(t, err)
				node, err := engine.GetNode(t.Context(), NodeID(fmt.Sprintf("db:%06d", nodes-1)))
				require.NoError(t, err)
				require.Equal(t, last, node.Properties["value"])
				count, err := engine.NodeCount(t.Context())
				require.NoError(t, err)
				require.EqualValues(t, nodes, count)
			})
		}
	}
}
