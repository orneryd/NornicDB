package search

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRuntimeStrategyTransitionDoesNotRepublishRetiredGraph(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1")
	for _, operation := range []string{"clear", "reset-for-build"} {
		for _, fileBacked := range []bool{false, true} {
			mode := "memory"
			if fileBacked {
				mode = "file"
			}
			t.Run(operation+"/"+mode, func(t *testing.T) {
				svc := NewService(newNamespacedEngine(t), 3, nil)
				t.Cleanup(func() { _ = svc.Close() })
				if fileBacked {
					vfs, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3)
					require.NoError(t, err)
					svc.vectorFileStore = vfs
					require.NoError(t, vfs.Add("item", []float32{1, 0, 0}))
				} else {
					require.NoError(t, svc.vectorIndex.Add("item", []float32{1, 0, 0}))
				}
				graph, err := svc.getOrCreateHNSWIndex(context.Background(), 3)
				require.NoError(t, err)
				require.NotNil(t, graph)
				svc.pipelineMu.Lock()
				if fileBacked {
					svc.vectorPipeline = NewVectorSearchPipeline(NewFileStoreBruteForceCandidateGen(svc.vectorFileStore), NewCPUExactScorer(svc.vectorFileStore))
				} else {
					svc.vectorPipeline = NewVectorSearchPipeline(NewBruteForceCandidateGen(svc.vectorIndex), NewCPUExactScorer(svc.vectorIndex))
				}
				svc.pipelineMu.Unlock()
				release, done := holdHNSWTransition(t, svc)
				defer release()
				generation := svc.hnswGeneration.Load()
				retired := make(chan struct{})
				go func() {
					if operation == "clear" {
						svc.ClearVectorIndex()
					} else {
						svc.resetANNForBuild()
					}
					close(retired)
				}()
				require.Eventually(t, func() bool { return svc.hnswGeneration.Load() != generation }, 5*time.Second, time.Millisecond)
				release()
				select {
				case <-retired:
				case <-time.After(5 * time.Second):
					t.Fatal("retirement did not finish")
				}
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatal("retired transition did not stop")
				}
				svc.hnswMu.RLock()
				installed := svc.hnswIndex
				svc.hnswMu.RUnlock()
				svc.pipelineMu.RLock()
				pipeline := svc.vectorPipeline
				svc.pipelineMu.RUnlock()
				if installed != nil {
					t.Error("transition republished a graph captured before retirement")
				}
				if pipeline != nil {
					t.Error("transition cached a pipeline captured before retirement")
				}
				if operation == "clear" {
					node := &storage.Node{ID: "replacement", ChunkEmbeddings: [][]float32{{0, 1, 0}}}
					_, err = svc.engine.CreateNode(t.Context(), node)
					require.NoError(t, err)
					require.NoError(t, svc.IndexNode(node))
					results, err := svc.VectorSearchCandidates(context.Background(), []float32{0, 1, 0}, nil)
					require.NoError(t, err)
					require.Len(t, results, 1, "replacement vector was hidden by a retired scorer")
					require.Equal(t, "replacement", results[0].ID)
				}
			})
		}
	}
}

// holdHNSWTransition pauses the completed shared build at the mutation gate.
func holdHNSWTransition(t *testing.T, svc *Service) (func(), <-chan struct{}) {
	t.Helper()
	svc.indexMu.Lock()
	release := sync.OnceFunc(svc.indexMu.Unlock)
	t.Cleanup(release)
	done := make(chan struct{})
	id := make(chan string, 1)
	go func() {
		defer close(done)
		id <- serviceTestGoroutineID()
		svc.runStrategyTransition(strategyModeHNSW)
	}()
	transitionID := <-id
	require.Eventually(t, func() bool {
		return serviceStackContains(transitionID, "(*Service).runStrategyTransition", "sync.(*RWMutex).Lock")
	}, 5*time.Second, time.Millisecond, "transition did not reach post-build mutation gate")
	return release, done
}
