package search

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// BenchmarkV155FrozenHNSWProbe isolates the changed query/build kernels on
// identical serialized topology. It does not include Service.Search enrichment
// or per-query admission. The owner mode uses the real service read context and
// coordinate getter; the no-context mode exercises the construction kernel.
// A supplied directory is immutable unless preparation is explicitly requested.
// Without a directory, an ordinary benchmark invocation owns temporary fixtures.
func BenchmarkV155FrozenHNSWProbe(b *testing.B) {
	root := os.Getenv("NORNIC_V155_FROZEN_GRAPH_DIR")
	prepare := os.Getenv("NORNIC_V155_PREPARE_FROZEN") == "1"
	if root == "" {
		root = b.TempDir()
		prepare = true
	}
	require.NoError(b, os.MkdirAll(root, 0700))
	fixture := newV155ChurnFixture(b, v155ChurnCorpus)
	deleted := make([]bool, len(fixture.ids))
	for _, state := range []struct {
		name    string
		share   int
		rebuild bool
	}{
		{"original", 0, false}, {"deleted25", v155ChurnCorpus / 4, false},
		{"deleted50", v155ChurnCorpus / 2, false}, {"rebuilt50", v155ChurnCorpus / 2, true},
	} {
		v155ChurnDeleteNodes(b, fixture, deleted, state.share)
		if state.rebuild {
			require.NoError(b, fixture.service.BuildIndexes(b.Context()))
		}
		path := filepath.Join(root, state.name+".hnsw")
		if prepare {
			require.NoError(b, v155ChurnServingGraph(fixture.service).Save(path))
		}
		frozen, err := LoadHNSWIndex(path, fixture.service.getVectorLookup())
		require.NoError(b, err)
		require.NotNil(b, frozen, "prepare the frozen topology before comparisons")
		require.Equal(b, len(fixture.ids)-state.share, frozen.Size())
		// Choose a stable live entry for the construction-kernel control.
		// Loaded live-order storage is not part of the persisted topology.
		frozen.mu.RLock()
		var entry uint32
		for id, removed := range frozen.deleted {
			if !removed {
				entry = uint32(id)
				break
			}
		}
		frozen.mu.RUnlock()
		encoded, err := json.Marshal(frozen.snapshot())
		require.NoError(b, err)
		topology := fmt.Sprintf("%x", sha256.Sum256(encoded))
		live := append([]bool(nil), deleted...)
		expected := fixture.onlineHNSWExperiment.expectedTopK(onlineHNSWFilter{eligible: func(i int) bool { return !live[i] }})
		for _, mode := range []string{"caller", "owner", "build-no-context"} {
			b.Run(state.name+"/"+mode, func(b *testing.B) {
				b.Logf("frozen-graph-sha256=%s", topology)
				ctx := b.Context()
				if mode == "owner" {
					ownerCtx, release, readErr := fixture.service.beginRead(ctx)
					require.NoError(b, readErr)
					ctx = ownerCtx
					defer release()
				}
				digest := sha256.New()
				recall := 0.0
				for q, query := range fixture.queries {
					if mode == "build-no-context" {
						frozen.mu.RLock()
						ids := frozen.searchLayer(query, entry, v155ChurnEf, 0)
						owned := append([]uint32(nil), ids...)
						frozen.releaseCandidateIDs(ids)
						frozen.mu.RUnlock()
						require.NotEmpty(b, owned)
						encoded, encodeErr := json.Marshal(owned)
						require.NoError(b, encodeErr)
						_, _ = digest.Write(encoded)
						continue
					}
					results, searchErr := frozen.SearchWithEf(ctx, query, onlineHNSWExperimentLimit, -1, v155ChurnEf)
					require.NoError(b, searchErr)
					require.Len(b, results, onlineHNSWExperimentLimit)
					parsed := make([]SearchResult, len(results))
					seen := make(map[string]bool, len(results))
					for i, result := range results {
						node, valid := vectorEntryOwner(result.ID)
						require.True(b, valid)
						require.False(b, seen[node])
						seen[node] = true
						corpus, exists := fixture.idIndex[node]
						require.True(b, exists)
						require.False(b, live[corpus])
						parsed[i] = SearchResult{ID: node, Score: float64(result.Score)}
					}
					recall += onlineHNSWRecall(parsed, expected[q]) / float64(len(fixture.queries))
					encoded, encodeErr := json.Marshal(results)
					require.NoError(b, encodeErr)
					_, _ = digest.Write(encoded)
				}
				b.Logf("frozen-result-sha256=%x", digest.Sum(nil))
				returned := 0
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					query := fixture.queries[i%len(fixture.queries)]
					if mode == "build-no-context" {
						frozen.mu.RLock()
						ids := frozen.searchLayer(query, entry, v155ChurnEf, 0)
						returned += len(ids)
						frozen.releaseCandidateIDs(ids)
						frozen.mu.RUnlock()
					} else {
						results, searchErr := frozen.SearchWithEf(ctx, query, onlineHNSWExperimentLimit, -1, v155ChurnEf)
						if searchErr != nil || len(results) != onlineHNSWExperimentLimit {
							b.Fatalf("query failed: %v rows=%d", searchErr, len(results))
						}
						returned += len(results)
					}
				}
				b.StopTimer()
				b.ReportMetric(float64(returned)/float64(b.N), "results/op")
				if mode != "build-no-context" {
					b.ReportMetric(recall, "recall@10")
				}
			})
		}
	}
}
