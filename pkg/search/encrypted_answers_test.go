package search

import (
	"bytes"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const encryptedAnswerNodes = 300

func encryptedAnswerVector(seed int) []float32 {
	random := rand.New(rand.NewSource(int64(seed)))
	vec := make([]float32, vectorOwnerDims)
	for i := range vec {
		vec[i] = float32(random.NormFloat64())
	}
	return vec
}

func encryptedAnswerService(t *testing.T, source storage.Engine, dir string) *Service {
	t.Helper()
	svc := vectorCheckpointService(t, source, dir, "disk")
	svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.Equal(t, "disk", svc.VectorStorageStatus().Active)
	return svc
}

func fillAnswerSource(t *testing.T, source storage.Engine, from, to int) {
	t.Helper()
	for i := from; i < to; i++ {
		_, err := source.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("node-%03d", i)), Labels: []string{"Doc"},
			Properties: map[string]any{"text": fmt.Sprintf("topic%d shared words", i%7)}, ChunkEmbeddings: [][]float32{encryptedAnswerVector(i)}})
		require.NoError(t, err)
	}
}

// answersOf asks through every public vector read and returns hits, order and
// scores as text.
func answersOf(t *testing.T, svc *Service) string {
	t.Helper()
	var out strings.Builder
	for query := 0; query < 12; query++ {
		vec := encryptedAnswerVector(10_000 + query)
		candidates, err := svc.VectorSearchCandidates(t.Context(), vec, &SearchOptions{Limit: 10})
		require.NoError(t, err)
		require.NotEmpty(t, candidates)
		fmt.Fprintln(&out, "candidates", candidates)
		for _, spec := range []VectorQuerySpec{{Label: "Doc", Limit: 10}, {Label: "Doc", Limit: 10, Exact: true}, {Label: "Doc", Limit: 10, Similarity: "euclidean"}} {
			hits, err := svc.VectorQueryNodes(t.Context(), vec, spec)
			require.NoError(t, err)
			require.Len(t, hits, 10)
			fmt.Fprintln(&out, "query", hits)
		}
		for _, text := range []string{"", "topic3"} {
			response, err := svc.Search(t.Context(), text, vec, &SearchOptions{Limit: 10})
			require.NoError(t, err)
			for _, result := range response.Results {
				fmt.Fprintln(&out, "search", text, result.ID, result.Score, result.RRFScore, result.VectorRank, result.BM25Rank)
			}
		}
	}
	return out.String()
}

func TestEncryptedStoreAnswersAsAPlaintextStore(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10") // build and save the graph
	answers := func(t *testing.T, source storage.Engine) []string {
		dir := t.TempDir()
		fillAnswerSource(t, source, 0, encryptedAnswerNodes)
		svc := encryptedAnswerService(t, source, dir)
		out := []string{answersOf(t, svc)}
		require.NoError(t, svc.Close())
		require.FileExists(t, filepath.Join(dir, "hnsw"))
		again := encryptedAnswerService(t, source, dir)
		require.Zero(t, again.GetBuildProgress().ProcessedNodes, "a start with fitting files reads no nodes")
		out = append(out, answersOf(t, again))
		require.NoError(t, again.Close())
		return out
	}
	plain := answers(t, storage.NewNamespacedEngine(newPlainCheckpointSource(t), "checkpoint"))
	for _, suite := range encryptionSuites {
		t.Run(suite, func(t *testing.T) {
			require.Equal(t, plain, answers(t, encryptedCheckpointSource(t, suite, 1)))
		})
	}
}

// Every saved file, changed or removed, is noticed at the next start: the
// answers stay the same, and what the file held is built again.
func TestStartWithAChangedSearchFileAnswersTheSame(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10")
	for _, suite := range encryptionSuites {
		source := encryptedCheckpointSource(t, suite, 1)
		saved := t.TempDir()
		fillAnswerSource(t, source, 0, encryptedAnswerNodes)
		svc := encryptedAnswerService(t, source, saved)
		want := answersOf(t, svc)
		require.NoError(t, svc.Close())
		files := savedTree(t, saved)
		require.Subset(t, slices.Collect(maps.Keys(files)), []string{"bm25", "build_settings", "build_settings.population", "hnsw", savedFileListName, "vectors.meta", "vectors.vec"})
		for name, raw := range files {
			for _, change := range []string{"changed", "removed"} {
				t.Run(suite+"/"+name+"/"+change, func(t *testing.T) {
					dir := t.TempDir()
					writeTree(t, dir, files)
					path := filepath.Join(dir, name)
					if change == "removed" {
						require.NoError(t, os.Remove(path))
					} else {
						other := bytes.Clone(raw)
						other[len(other)/2] ^= 1
						require.NoError(t, os.WriteFile(path, other, 0o600))
					}
					again := encryptedAnswerService(t, source, dir)
					require.Equal(t, want, answersOf(t, again))
					if name != "hnsw" { // the graph is built from the saved vectors
						require.Positive(t, again.GetBuildProgress().ProcessedNodes)
					}
				})
			}
		}
	}
}

// Files of an earlier save open with the store's key. Put back over the current
// ones, alone or together, they must not bring back what the database no longer
// holds: the answers stay those of indexes built from nothing.
func TestEarlierSearchFilesPutBackAnswerAsAFreshBuild(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10")
	t.Setenv("NORNICDB_VECTOR_HNSW_EF_SEARCH", "1000") // the graph finds every vector
	for _, variant := range []struct {
		suite string
		live  bool // the changes are indexed by the running service, not by a build
	}{{encryptionSuites[0], false}, {encryptionSuites[1], false}, {encryptionSuites[0], true}, {encryptionSuites[1], true}} {
		suite := fmt.Sprintf("%s/live=%t", variant.suite, variant.live)
		source := encryptedCheckpointSource(t, variant.suite, 1)
		dir := t.TempDir()
		fillAnswerSource(t, source, 0, encryptedAnswerNodes)
		svc := encryptedAnswerService(t, source, dir)
		if !variant.live {
			require.NoError(t, svc.Close())
		}
		earlier := savedTree(t, dir)
		for i := 0; i < encryptedAnswerNodes; i += 10 {
			removed := storage.NodeID(fmt.Sprintf("node-%03d", i))
			added := &storage.Node{ID: storage.NodeID(fmt.Sprintf("node-%03d", i+1000)), Labels: []string{"Doc"},
				Properties: map[string]any{"text": "topic3 shared words"}, ChunkEmbeddings: [][]float32{encryptedAnswerVector(i + 1000)}}
			require.NoError(t, source.DeleteNode(t.Context(), removed))
			_, err := source.CreateNode(t.Context(), added)
			require.NoError(t, err)
			if variant.live {
				require.NoError(t, svc.RemoveNode(removed))
				require.NoError(t, svc.IndexNode(added))
			}
		}
		if !variant.live {
			svc = encryptedAnswerService(t, source, dir)
		}
		svc.PersistIndexesToDisk()
		record, _, err := readPopulationRecord(filepath.Join(dir, "build_settings.population"), svc.savedFiles)
		require.NoError(t, err)
		require.True(t, record.Complete)
		t.Logf("%s: the record names a database state: %t, a vector file: %t", suite, record.SourceStamp != "", record.VectorDigest != "")
		require.NoError(t, svc.Close())
		current := savedTree(t, dir)
		want := answersOf(t, encryptedAnswerService(t, source, t.TempDir()))

		groups := map[string][]string{"none": {}, "vectors": {"vectors.vec", "vectors.meta"}, "all": slices.Collect(maps.Keys(earlier)),
			"text and list": {"bm25", savedFileListName}, "graph and list": {"hnsw", savedFileListName}, "vectors and graph": {"vectors.vec", "vectors.meta", "hnsw"}}
		allButRecord := []string{}
		for name := range earlier {
			groups[name] = []string{name}
			if name != "build_settings.population" {
				allButRecord = append(allButRecord, name)
			}
		}
		groups["all but the record"] = allButRecord
		for group, names := range groups {
			t.Run(suite+"/"+group, func(t *testing.T) {
				target := t.TempDir()
				writeTree(t, target, current)
				for _, name := range names {
					writeTree(t, target, map[string][]byte{name: earlier[name]})
				}
				require.Equal(t, want, answersOf(t, encryptedAnswerService(t, source, target)))
			})
		}
	}
}

func newPlainCheckpointSource(t *testing.T) *storage.BadgerEngine {
	t.Helper()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), LowMemory: true}))
	require.NoError(t, err)
	return base
}

func TestQueryThatMeetsADamagedVectorEndsWithAnError(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "10")
	for name, ask := range map[string]func(*Service, []float32) (int, error){
		"VectorQueryNodes": func(s *Service, vec []float32) (int, error) {
			hits, err := s.VectorQueryNodes(t.Context(), vec, VectorQuerySpec{Label: "Doc", Limit: 10})
			return len(hits), err
		},
		// Reads the length of the vectors too, as every exact query from the file.
		"VectorQueryNodes euclidean": func(s *Service, vec []float32) (int, error) {
			hits, err := s.VectorQueryNodes(t.Context(), vec, VectorQuerySpec{Label: "Doc", Limit: 10, Similarity: "euclidean"})
			return len(hits), err
		},
		"VectorSearchCandidates": func(s *Service, vec []float32) (int, error) {
			hits, err := s.VectorSearchCandidates(t.Context(), vec, &SearchOptions{Limit: 10})
			return len(hits), err
		},
		"Search": func(s *Service, vec []float32) (int, error) {
			response, err := s.Search(t.Context(), "topic3", vec, &SearchOptions{Limit: 10})
			if response == nil {
				return 0, err
			}
			return len(response.Results), err
		},
	} {
		t.Run(name, func(t *testing.T) {
			source := encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1)
			dir := t.TempDir()
			fillAnswerSource(t, source, 0, encryptedAnswerNodes)
			svc := encryptedAnswerService(t, source, dir)
			vec := encryptedAnswerVector(42) // its own node is the first hit
			hits, err := ask(svc, vec)
			require.NoError(t, err)
			require.Equal(t, 10, hits)
			byWord := func(query string) (ids []storage.NodeID) {
				t.Helper()
				response, err := svc.Search(t.Context(), query, nil, &SearchOptions{Limit: 10})
				require.NoError(t, err)
				for _, result := range response.Results {
					ids = append(ids, result.NodeID)
				}
				return ids
			}
			wordsBefore := byWord("topic3")
			require.Len(t, wordsBefore, 10)

			// The node's vector is stored under several keys, and the queries
			// do not all read the same one.
			store, damaged := svc.vectorFileStore, []int64{}
			store.mu.RLock()
			for key, ordinal := range store.idToOrdinal {
				if strings.Contains(key, "node-042") {
					damaged = append(damaged, store.rows.offset(ordinal)+int64(store.rows.stride())-1)
				}
			}
			path := store.vecPath
			store.mu.RUnlock()
			require.NotEmpty(t, damaged)
			file, err := os.OpenFile(path, os.O_RDWR, 0)
			require.NoError(t, err)
			for _, at := range damaged {
				last := make([]byte, 1)
				_, err = file.ReadAt(last, at)
				require.NoError(t, err)
				last[0] ^= 1
				_, err = file.WriteAt(last, at)
				require.NoError(t, err)
			}
			require.NoError(t, file.Close())
			svc.resultCache.Invalidate()

			for range 2 { // the query that meets it, and the next one
				hits, err = ask(svc, vec)
				require.ErrorIs(t, err, errVectorRow)
				require.Zero(t, hits)
			}
			// Searches by words go on, also for what is written from now on.
			svc.resultCache.Invalidate()
			require.Equal(t, wordsBefore, byWord("topic3"))
			late := &storage.Node{ID: "node-late", Labels: []string{"Doc"}, Properties: map[string]any{"text": "latecomer"}, ChunkEmbeddings: [][]float32{encryptedAnswerVector(77_777)}}
			_, err = source.CreateNode(t.Context(), late)
			require.NoError(t, err)
			require.ErrorIs(t, svc.IndexNode(late), errVectorRow)
			require.Equal(t, []storage.NodeID{"node-late"}, byWord("latecomer"))
			_ = svc.Close()
			again := encryptedAnswerService(t, source, dir)
			require.Positive(t, again.GetBuildProgress().ProcessedNodes, "the damaged file is built again")
			hits, err = ask(again, vec)
			require.NoError(t, err)
			require.Equal(t, 10, hits)
		})
	}
}
