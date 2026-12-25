package search

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/convert"
	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/stretchr/testify/require"
)

// earlierVectorMeta is VectorFileStoreMeta as versions without row lengths have it.
type earlierVectorMeta struct {
	Version               int                          `msgpack:"v"`
	Dimensions            int                          `msgpack:"dim"`
	IDToOrdinal           map[string]int64             `msgpack:"id2ord"`
	DataSlots             int64                        `msgpack:"slots"`
	BuildIndexedCount     int64                        `msgpack:"build_count,omitempty"`
	NodeLabels            map[string][]string          `msgpack:"node_labels,omitempty"`
	NodeTypes             map[string]string            `msgpack:"node_types,omitempty"`
	NodeNamedVectors      map[string]map[string]string `msgpack:"node_named_vectors,omitempty"`
	NodePropertyVectors   map[string]map[string]string `msgpack:"node_property_vectors,omitempty"`
	NodeChunkVectors      map[string][]string          `msgpack:"node_chunk_vectors,omitempty"`
	NodeMetadataPersisted bool                         `msgpack:"node_metadata_persisted,omitempty"`
	NodeTypesPersisted    bool                         `msgpack:"node_types_persisted,omitempty"`
	MetadataDigest        string                       `msgpack:"metadata_digest,omitempty"`
	PayloadDigest         string                       `msgpack:"payload_digest,omitempty"`
	Generation            vectorCheckpointGeneration   `msgpack:"generation,omitempty"`
}

func rowLengthOf(store *VectorFileStore, id string) float32 {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.rowLengths.at(store.idToOrdinal[id])
}

func newLengthsStore(t *testing.T, base string) *VectorFileStore {
	t.Helper()
	store, err := NewVectorFileStore(base, 2)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestRowLengthsFollowTheirRows(t *testing.T) {
	base := filepath.Join(t.TempDir(), "vectors")
	store := newLengthsStore(t, base)
	vectors := map[string][]float32{"unit": {0.6, 0.8}, "almost": {0.600003, 0.800004}, "long": {3, 4}, "zero": {0, 0}, "huge": {3e30, 4e30}, "gone": {6, 8}}
	want := map[string]float32{"unit": 1, "almost": 1, "long": 5, "zero": lengthOutOfRange, "huge": lengthOutOfRange}
	for _, id := range []string{"gone", "unit", "almost", "long", "zero", "huge"} {
		require.NoError(t, store.Add(id, vectors[id]))
	}
	check := func(store *VectorFileStore, step string) {
		t.Helper()
		for id, length := range want {
			require.Equal(t, length, rowLengthOf(store, id), "%s: %s", step, id)
			require.True(t, store.holds(id, vectors[id]), "%s: %s", step, id)
		}
		require.False(t, store.holds("long", []float32{6, 8}), "%s: the same direction with another length", step)
	}
	check(store, "added")

	require.True(t, store.Remove("gone"))
	vectors["long"], want["long"] = []float32{30, 40}, 50
	require.NoError(t, store.Add("long", vectors["long"]))
	require.False(t, store.holds("long", []float32{3, 4}))
	check(store, "replaced")

	require.NoError(t, store.Save())
	require.NoError(t, store.Close())
	store = newLengthsStore(t, base)
	require.NoError(t, store.Load())
	check(store, "loaded")

	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	compacted, err := store.CompactIfNeeded()
	require.NoError(t, err)
	require.True(t, compacted)
	check(store, "compacted")
	require.NoError(t, store.Close())
	store = newLengthsStore(t, base)
	require.NoError(t, store.Load())
	check(store, "loaded after the compaction")
}

// An earlier version accepts a file with lengths, and a file it has written is
// accepted without them; the next comparison with the vector brings each back.
func TestRowLengthsAreOptionalInBothDirections(t *testing.T) {
	base := filepath.Join(t.TempDir(), "vectors")
	store := newLengthsStore(t, base)
	require.NoError(t, store.Add("long", []float32{3, 4}))
	require.NoError(t, store.Add("unit", []float32{1, 0}))
	require.NoError(t, store.Save())
	require.NoError(t, store.Close())

	// As an earlier version reads it: unknown fields are skipped, and its digest
	// covers the fields it knows.
	file, err := os.Open(base + ".meta")
	require.NoError(t, err)
	var earlier earlierVectorMeta
	require.NoError(t, util.DecodeMsgpackFile(file, &earlier))
	require.NoError(t, file.Close())
	saved := earlier.MetadataDigest
	require.NotEmpty(t, saved)
	earlier.MetadataDigest = ""
	state, err := convert.PropertyJSON.MarshalState(earlier)
	require.NoError(t, err)
	sum := sha256.Sum256(state)
	require.Equal(t, saved, hex.EncodeToString(sum[:]))

	// As an earlier version writes it.
	earlier.MetadataDigest = saved
	require.NoError(t, writeSearchCheckpoint(base+".meta", &earlier, nil))
	store = newLengthsStore(t, base)
	require.NoError(t, store.Load())
	require.Zero(t, rowLengthOf(store, "long"))
	require.True(t, store.lengthUnknown("unit"))
	require.True(t, store.holds("long", []float32{3, 4}))
	require.True(t, store.holds("unit", []float32{1, 0}))
	require.Equal(t, float32(5), rowLengthOf(store, "long"))
	require.NoError(t, store.Save())
	require.NoError(t, store.Close())
	store = newLengthsStore(t, base)
	require.NoError(t, store.Load())
	require.Equal(t, float32(5), rowLengthOf(store, "long"))
	require.Equal(t, float32(1), rowLengthOf(store, "unit"))
}

// Lengths that do not belong to the payload are not used; the rows still are.
func TestRowLengthsOfAnotherPayloadAreNotUsed(t *testing.T) {
	lengths := vectorRowLengths{1, 5, 0.25}
	sealed := lengths.seal("payload")
	require.Equal(t, lengths, openVectorRowLengths(sealed, "payload", 3))
	require.Equal(t, lengths, openVectorRowLengths(sealed, "payload", 4))
	require.Nil(t, openVectorRowLengths(sealed, "another payload", 3))
	require.Nil(t, openVectorRowLengths(sealed, "payload", 2))
	require.Nil(t, openVectorRowLengths(sealed[:len(sealed)-1], "payload", 3))
	require.Nil(t, openVectorRowLengths(nil, "payload", 3))
	damaged := append([]byte(nil), sealed...)
	damaged[len(damaged)-1] ^= 1
	require.Nil(t, openVectorRowLengths(damaged, "payload", 3))
	require.Nil(t, vectorRowLengths{0, 0}.seal("payload"))
}

// A server killed at any step of a save or a compaction starts with rows and
// lengths of the same vectors.
func TestRowLengthsAfterAKillBetweenTheFiles(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	root := t.TempDir()
	base := filepath.Join(root, "live", "vectors")
	store := newLengthsStore(t, base)
	generations := map[string][2][]float32{}
	for i := range 6 {
		id := fmt.Sprint(i)
		generations[id] = [2][]float32{{float32(3 + i), 4}, {30, float32(40 + i)}}
		require.NoError(t, store.Add(id, generations[id][0]))
	}
	require.NoError(t, store.Save())

	step, killed := "", map[string]string{}
	vectorCheckpointHook = func(_ string, phase string) {
		dir := filepath.Join(root, step+"-"+phase)
		require.NoError(t, os.MkdirAll(dir, 0o755))
		files, err := filepath.Glob(base + ".*")
		require.NoError(t, err)
		for _, file := range files {
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dir, filepath.Base(file)), data, 0o644))
		}
		killed[step+"-"+phase] = filepath.Join(dir, "vectors")
	}
	t.Cleanup(func() { vectorCheckpointHook = nil })
	for id, vectors := range generations {
		require.NoError(t, store.Add(id, vectors[1]))
	}
	step = "save"
	require.NoError(t, store.Save())
	step = "compaction"
	compacted, err := store.CompactIfNeeded()
	require.NoError(t, err)
	require.True(t, compacted)
	vectorCheckpointHook = nil
	require.Len(t, killed, 10)

	for at, base := range killed {
		restarted := newLengthsStore(t, base)
		require.NoError(t, restarted.Load(), at)
		require.Equal(t, len(generations), restarted.Count(), at)
		for id, vectors := range generations {
			row, ok := restarted.GetVector(id)
			require.True(t, ok, at)
			length := float64(rowLengthOf(restarted, id))
			vec := vectors[1]
			if math.Abs(length-vectorLength(vec)) > 1e-3 {
				vec = vectors[0]
			}
			for d := range row {
				require.InDelta(t, vec[d], float64(row[d])*length, 1e-4, "%s: %s", at, id)
			}
		}
		require.NoError(t, restarted.Close())
	}
}
