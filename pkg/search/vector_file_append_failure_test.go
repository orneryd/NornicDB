package search

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// failingAppends makes store append only the first bytes of a row, as a full disk
// does, and returns what its log says.
func failingAppends(store *VectorFileStore, logged *bytes.Buffer) (fail func(written int), work func()) {
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	return func(written int) {
			store.writeRecord = func(file *os.File, _ string, vec []float32) error {
				row, err := store.rows.encode(vec, store.nextOrdinal)
				if err == nil {
					_, err = file.Write(row[:min(written, len(row))])
				}
				return errors.Join(err, errDiskFull)
			}
		}, func() {
			store.writeRecord = nil
		}
}

var errDiskFull = errors.New("no space left on device")

func appendFailureCiphers(t *testing.T) map[string]*storage.SearchCheckpointCipher {
	ciphers := map[string]*storage.SearchCheckpointCipher{"plaintext": nil}
	for _, suite := range encryptionSuites {
		ciphers[suite] = storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
	}
	return ciphers
}

// An append that is cut off leaves nothing behind: the vectors written before and
// after it are read as they were written, and the file can be saved and loaded.
func TestFailedAppendLeavesNothingBehind(t *testing.T) {
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			store, err := newVectorFileStore(base, savedFilesDims, cipher)
			require.NoError(t, err)
			defer func() { _ = store.Close() }()
			var logged bytes.Buffer
			fail, work := failingAppends(store, &logged)
			stride := store.rows.stride()
			require.NoError(t, store.Add("first", sealedVector("first")))
			want := []string{"first"}
			for _, written := range []int{0, 1, 7, stride / 2, stride - 1, stride} {
				for _, failures := range []int{1, 3} {
					logged.Reset()
					fail(written)
					for i := range failures {
						// Some of these replace a vector that is there.
						id := []string{"refused", "first", fmt.Sprintf("refused-%d", i)}[i%3]
						require.ErrorIs(t, store.Add(id, sealedVector("other")), errDiskFull)
						info, err := os.Stat(base + ".vec")
						require.NoError(t, err)
						require.Equal(t, store.rows.offset(int64(len(want))), info.Size(), "%d bytes written", written)
					}
					require.Equal(t, 1, strings.Count(logged.String(), "failed"), logged.String())
					require.Contains(t, logged.String(), errDiskFull.Error())
					work()
					id := fmt.Sprintf("after-%d-%d", written, failures)
					require.NoError(t, store.Add(id, sealedVector(id)))
					want = append(want, id)
				}
			}
			check := func(store *VectorFileStore) {
				t.Helper()
				require.ElementsMatch(t, want, store.IDs())
				for _, id := range want {
					got, ok := store.GetVector(id)
					require.True(t, ok, id)
					require.Equal(t, sealedVector(id), got, id)
				}
			}
			check(store)
			require.NoError(t, store.Save())
			require.NoError(t, store.Close())
			again, err := newVectorFileStore(base, savedFilesDims, cipher)
			require.NoError(t, err)
			defer func() { _ = again.Close() }()
			require.NoError(t, again.Load())
			check(again)
		})
	}
}

// When the rest of a row cannot be cut off, the file takes no more vectors, and
// what it holds is still read. A compacted file is a new one and takes them again.
func TestFileWithPartOfARowTakesNoMoreVectors(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("an open file cannot be taken away, which is what makes the cut fail here")
	}
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			store, err := newVectorFileStore(base, savedFilesDims, cipher)
			require.NoError(t, err)
			defer func() { _ = store.Close() }()
			var logged bytes.Buffer
			fail, work := failingAppends(store, &logged)
			require.NoError(t, store.Add("first", sealedVector("first")))
			require.NoError(t, store.Add("second", sealedVector("second")))
			require.NoError(t, os.Remove(base+".vec"))
			fail(7)
			require.ErrorIs(t, store.Add("refused", sealedVector("refused")), errDiskFull)
			require.Contains(t, logged.String(), "takes no more vectors")
			work()
			for range 3 {
				require.ErrorIs(t, store.Add("later", sealedVector("later")), errDiskFull)
			}
			require.Equal(t, 2, strings.Count(logged.String(), "\n"), logged.String())
			require.ElementsMatch(t, []string{"first", "second"}, store.IDs())
			got, ok := store.GetVector("first")
			require.True(t, ok)
			require.Equal(t, sealedVector("first"), got)

			require.True(t, store.Remove("second"))
			compacted, err := store.CompactIfNeeded()
			require.NoError(t, err)
			require.True(t, compacted)
			require.NoError(t, store.Add("later", sealedVector("later")))
			for _, id := range []string{"first", "later"} {
				got, ok := store.GetVector(id)
				require.True(t, ok, id)
				require.Equal(t, sealedVector(id), got, id)
			}
		})
	}
}
