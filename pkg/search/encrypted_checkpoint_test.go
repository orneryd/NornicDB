package search

import (
	"bufio"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cespare/xxhash/v2"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func encryptedCheckpointSource(t testing.TB, suite string, key byte) storage.Engine {
	t.Helper()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
		DataDir: t.TempDir(), LowMemory: true, EncryptionKey: bytes.Repeat([]byte{key}, 32), EncryptionSuite: suite,
	}))
	require.NoError(t, err)
	return storage.NewNamespacedEngine(base, "checkpoint")
}

func TestEncryptedSearchCheckpoints(t *testing.T) {
	for _, suite := range []string{storage.BadgerEncryptionAES256, storage.BadgerEncryptionXChaCha20Poly1305} {
		t.Run(suite, func(t *testing.T) {
			dir := t.TempDir()
			source := encryptedCheckpointSource(t, suite, 1)
			const secret = "sensitiveproperty"
			const kind = "sensitivekind"
			text := strings.Repeat("common ", 11000) + secret
			_, err := source.CreateNode(t.Context(), &storage.Node{ID: "doc", Labels: []string{"Doc"}, Properties: map[string]any{"text": text, "type": kind}, ChunkEmbeddings: [][]float32{vectorOwnerAxis(1)}})
			require.NoError(t, err)
			s := vectorCheckpointService(t, source, dir, "disk")
			require.NoError(t, s.BuildIndexes(t.Context()))
			require.NoError(t, s.Close())
			for _, name := range []string{"bm25", "vectors.meta"} {
				path := filepath.Join(dir, name)
				ok, err := storage.IsEncryptedSnapshot(path)
				require.NoError(t, err)
				require.True(t, ok, name)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				require.False(t, bytes.Contains(data, []byte(secret)), name)
				require.False(t, bytes.Contains(data, []byte(kind)), name)
			}
			warm := vectorCheckpointService(t, source, dir, "disk")
			require.NoError(t, warm.BuildIndexes(t.Context()))
			require.Equal(t, "disk", warm.VectorStorageStatus().Active)
			require.Zero(t, warm.GetBuildProgress().ProcessedNodes, "an intact encrypted tuple should skip the graph scan")
			require.Equal(t, kind, warm.nodeTypes["doc"])
			ft := warm.fulltext().(*FulltextIndexV2)
			saved, ok := indexedWords(ft, "doc")
			require.True(t, ok)
			require.Contains(t, saved, secret)
			p := filepath.Join(dir, "borrowed")
			for _, save := range []func(string) error{ft.SaveNoCopy, ft.Save} {
				require.NoError(t, save(p))
				raw, err := os.ReadFile(p)
				require.NoError(t, err)
				require.False(t, bytes.Contains(raw, []byte(secret)))
				restored := NewFulltextIndexV2WithAnalyzer(DefaultTextAnalyzer())
				restored.savedFiles = ft.savedFiles
				require.NoError(t, restored.Load(p))
				require.Equal(t, 1, restored.Count())
				for _, c := range []*storage.SearchCheckpointCipher{
					storage.NewSearchCheckpointCipher(source, "other", "bm25"),
					storage.NewSearchCheckpointCipher(source, "checkpoint", "vector-metadata"),
					storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 2), "checkpoint", "bm25"),
				} {
					_, err := c.Open(bytes.NewReader(raw))
					require.ErrorIs(t, err, storage.ErrSnapshotEncryptionAuthentication)
				}
				damaged := bytes.Clone(raw)
				damaged[len(damaged)/2] ^= 1
				for _, bad := range [][]byte{damaged, raw[:len(raw)-1], append(raw, 1)} {
					require.NoError(t, os.WriteFile(p, bad, 0600))
					require.NoError(t, restored.Load(p))
					require.Zero(t, restored.Count(), "invalid or incomplete frames are never published")
				}
				plain := NewFulltextIndexV2WithAnalyzer(DefaultTextAnalyzer())
				plain.Index("other", "other", nil, nil, false)
				require.NoError(t, plain.Save(p))
				require.NoError(t, restored.Load(p))
				require.Zero(t, restored.Count(), "encrypted stores may not load legacy plaintext")
			}
			require.NoError(t, warm.Close())
			for _, name := range []string{"bm25", "vectors.meta"} {
				path := filepath.Join(dir, name)
				data, err := os.ReadFile(path)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(path, data[:len(data)-1], 0600))
				svc := vectorCheckpointService(t, source, dir, "disk")
				require.NoError(t, svc.BuildIndexes(t.Context()))
				require.Equal(t, "disk", svc.VectorStorageStatus().Active)
				require.Positive(t, svc.GetBuildProgress().ProcessedNodes)
				require.Equal(t, 1, svc.FulltextDocCount())
				require.NoError(t, svc.Close())
			}
		})
	}
}

// The digest covers what the reader above has taken, however large its reads were, and
// nothing of what it has only buffered.
func TestBM25PayloadDigestHashesWhatWasTaken(t *testing.T) {
	const part = bm25ReadBufferBytes
	for _, size := range []int{0, 1, part - 8, part, part + 1, 2*part + 7, 5*part + 3} {
		for _, rest := range []int{8, part, 3 * part} {
			for _, step := range []int{1000, part, 3*part + 1} {
				content := make([]byte, size+rest)
				for i := range content {
					content[i] = byte(i * 31 >> 3)
				}
				digest := bm25PayloadDigest{src: bytes.NewReader(content), digest: xxhash.New()}
				reader := bufio.NewReaderSize(&digest, part)
				for left := size; left > 0; {
					taken := make([]byte, min(left, step))
					_, err := io.ReadFull(reader, taken)
					require.NoError(t, err)
					left -= len(taken)
				}
				require.Equal(t, xxhash.Sum64(content[:size]), digest.sum(reader.Buffered()), "%d and %d in steps of %d", size, rest, step)
				after, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.Len(t, after, rest)
			}
		}
	}
}
