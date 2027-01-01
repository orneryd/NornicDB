package search

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

var encryptionSuites = []string{storage.BadgerEncryptionAES256, storage.BadgerEncryptionXChaCha20Poly1305}

const savedFilesDims = 4

// sealedKind writes and reads one kind of saved search file. The word says which
// version was written; read returns the word it finds, or "" when the files are
// not taken, which makes their owner build the index again.
type sealedKind struct {
	name  string
	write func(t *testing.T, dir, word string)
	read  func(t *testing.T, dir string) string
}

func sealedVector(word string) []float32 {
	vec := make([]float32, savedFilesDims)
	for i := range vec {
		vec[i] = float32(word[i%len(word)]) + float32(i)
	}
	return normalizeVectorCopy(vec)
}

func sealedTestGraph(t *testing.T, word string) *HNSWIndex {
	graph := NewHNSWIndex(savedFilesDims, DefaultHNSWConfig())
	require.NoError(t, graph.Add(word, sealedVector(word)))
	return graph
}

func sealedKinds(source storage.Engine, database string) []sealedKind {
	files := &savedFiles{cipher: storage.NewSearchCheckpointCipher(source, database, "saved-files")}
	vectors := storage.NewSearchCheckpointCipher(source, database, "vector-metadata")
	relationships := storage.NewSearchCheckpointCipher(source, database, "relationship-vectors")
	lookup := func(id string) ([]float32, bool) { return sealedVector(id), true }
	// Another process reads: nothing written before is remembered.
	fresh := func() *savedFiles { return &savedFiles{cipher: files.cipher} }
	return []sealedKind{
		{"bm25", func(t *testing.T, dir, word string) {
			index := NewFulltextIndexV2WithAnalyzer(DefaultTextAnalyzer())
			index.savedFiles = files
			index.Index("doc", word, nil, nil, false)
			require.NoError(t, index.Save(filepath.Join(dir, "bm25.v2")))
		}, func(t *testing.T, dir string) string {
			index := NewFulltextIndexV2WithAnalyzer(DefaultTextAnalyzer())
			index.savedFiles = fresh()
			require.NoError(t, index.Load(filepath.Join(dir, "bm25.v2")))
			text, _ := indexedWords(index, "doc")
			return text
		}},
		{"hnsw", func(t *testing.T, dir, word string) {
			require.NoError(t, files.saveGraph(filepath.Join(dir, "hnsw"), sealedTestGraph(t, word)))
		}, func(t *testing.T, dir string) string {
			graph, err := loadHNSWIndex(filepath.Join(dir, "hnsw"), lookup, fresh(), true)
			require.NoError(t, err)
			if graph == nil {
				return ""
			}
			return graph.internalToID[0]
		}},
		{"hnsw_ivf", func(t *testing.T, dir, word string) {
			require.NoError(t, saveIVFHNSWSnapshots(t.Context(), filepath.Join(dir, "hnsw"),
				&clusterGenerationSave{settings: ivfHNSWGenerationSettings(), graphs: map[int]*hnswIndexSnapshot{0: sealedTestGraph(t, word).snapshot(), 1: sealedTestGraph(t, word+"2").snapshot()}}, files))
		}, func(t *testing.T, dir string) string {
			manifest, err := readIVFHNSWManifest(filepath.Join(dir, "hnsw_ivf"), fresh())
			if err != nil || manifest == nil {
				return ""
			}
			_, members, err := deriveIVFCentroidsFromManifest(manifest, lookup)
			if err != nil {
				return ""
			}
			for id, cluster := range members {
				if cluster == 0 {
					return id
				}
			}
			return ""
		}},
		{"ivfpq", func(t *testing.T, dir, word string) {
			index := &IVFPQIndex{formatVersion: ivfpqBundleFormatVersion, centroids: [][]float32{sealedVector(word)},
				codebooks: []ivfpqCodebook{{SubDim: savedFilesDims, Codeword: [][]float32{sealedVector(word)}}},
				lists:     []ivfpqList{{IDs: []string{word}, CodeSize: 1, Codes: []byte{0}}}, overflow: []ivfpqOverflowVector{{ID: word, Vector: sealedVector(word)}}}
			require.NoError(t, saveIVFPQBundleSnapshot(filepath.Join(dir, "hnsw"), index, annMutationOverlaySnapshot{}, files))
		}, func(t *testing.T, dir string) string {
			index, _, err := loadIVFPQBundle(filepath.Join(dir, "hnsw"), fresh())
			if err != nil || index == nil {
				return ""
			}
			return index.lists[0].IDs[0]
		}},
		{"build_settings", func(t *testing.T, dir, word string) {
			require.NoError(t, saveSearchBuildSettings(filepath.Join(dir, "build_settings"),
				searchBuildSettingsSnapshot{FormatVersion: searchBuildSettingsFormatVersion, BM25: word}, files))
		}, func(t *testing.T, dir string) string {
			saved, err := loadSearchBuildSettings(filepath.Join(dir, "build_settings"), fresh())
			if saved == nil {
				require.ErrorIs(t, err, ErrSavedFileRejected, "the other files are built again")
				return ""
			}
			require.NoError(t, err)
			return saved.BM25
		}},
		{"build_settings.population", func(t *testing.T, dir, word string) {
			require.NoError(t, files.save(filepath.Join(dir, "build_settings.population"), &populationRecord{Complete: true, SourceStamp: word}))
		}, func(t *testing.T, dir string) string {
			record, _, err := readPopulationRecord(filepath.Join(dir, "build_settings.population"), fresh())
			if err != nil {
				require.True(t, isRejectedCheckpoint(err), "a rejected record restarts the build: %v", err)
				return ""
			}
			return record.SourceStamp
		}},
		{"vectors", func(t *testing.T, dir, word string) {
			require.NoError(t, removeVectorCheckpoint(filepath.Join(dir, "vectors")))
			store, err := newVectorFileStore(filepath.Join(dir, "vectors"), savedFilesDims, vectors)
			require.NoError(t, err)
			require.NoError(t, store.Add(word, sealedVector(word)))
			require.NoError(t, store.Save())
			require.NoError(t, store.Close())
		}, func(t *testing.T, dir string) string {
			store, err := newVectorFileStore(filepath.Join(dir, "vectors"), savedFilesDims, vectors)
			if err != nil {
				require.True(t, isRejectedCheckpoint(err), "%v", err)
				return ""
			}
			defer store.Close()
			if err := store.Load(); err != nil {
				require.True(t, isRejectedCheckpoint(err), "%v", err)
				return ""
			}
			for _, id := range store.IDs() {
				got, ok := store.GetVector(id)
				require.True(t, ok)
				require.Equal(t, sealedVector(id), got)
				return id
			}
			return ""
		}},
		{"relationships", func(t *testing.T, dir, word string) {
			require.NoError(t, writeRelationshipSnapshot(filepath.Join(dir, "bm25.v2.relationships"), &relationshipVectorsFile{Format: relationshipVectorsFormat,
				Entries: map[string]*relationshipEntry{word: {Source: 1, Vectors: [][]float32{sealedVector(word)}}}}, 0o600, storage.SyncDir, relationships))
		}, func(t *testing.T, dir string) string {
			file, err := os.Open(filepath.Join(dir, "bm25.v2.relationships"))
			require.NoError(t, err)
			defer file.Close()
			stored, err := openRelationshipSnapshot(file, relationships)
			if err != nil {
				return ""
			}
			for id := range stored.Entries {
				return id
			}
			return ""
		}},
	}
}

// savedTree reads every file below dir by its name there.
func savedTree(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	require.NoError(t, filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		name, err := filepath.Rel(dir, path)
		out[filepath.ToSlash(name)] = raw
		return err
	}))
	return out
}

func writeTree(t *testing.T, dir string, files map[string][]byte) {
	t.Helper()
	for name, raw := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o700))
		require.NoError(t, os.WriteFile(path, raw, 0o600))
	}
}

func littleEndianVector(vec []float32) []byte {
	raw := make([]byte, 4*len(vec))
	for i, value := range vec {
		binary.LittleEndian.PutUint32(raw[4*i:], math.Float32bits(value))
	}
	return raw
}

func TestSealedSearchFilesHoldNothingReadable(t *testing.T) {
	const word = "confidentialword"
	vector := littleEndianVector(sealedVector(word))
	packed := []byte{} // the same values as MessagePack writes a []float32
	for _, value := range sealedVector(word) {
		packed = binary.BigEndian.AppendUint32(append(packed, 0xca), math.Float32bits(value))
	}
	readable := func(files map[string][]byte) (found []string) {
		for name, raw := range files {
			if bytes.Contains(raw, []byte(word)) || bytes.Contains(raw, vector) || bytes.Contains(raw, packed) {
				found = append(found, name)
			}
		}
		return found
	}
	for _, suite := range encryptionSuites {
		source := encryptedCheckpointSource(t, suite, 1)
		for _, kind := range sealedKinds(source, "db") {
			t.Run(suite+"/"+kind.name, func(t *testing.T) {
				dir := t.TempDir()
				kind.write(t, dir, word)
				require.Equal(t, word, kind.read(t, dir))
				require.Empty(t, readable(savedTree(t, dir)))
			})
		}
	}
	// The same writers of a plaintext store show that the search above would
	// find the word and the vectors.
	plain := storage.NewNamespacedEngine(newPlainCheckpointSource(t), "db")
	for _, kind := range sealedKinds(plain, "db") {
		t.Run("plaintext/"+kind.name, func(t *testing.T) {
			if kind.name == "relationships" {
				t.Skip("openRelationshipSnapshot reads sealed files only")
			}
			dir := t.TempDir()
			kind.write(t, dir, word)
			require.Equal(t, word, kind.read(t, dir))
			require.NotEmpty(t, readable(savedTree(t, dir)))
			require.NoFileExists(t, filepath.Join(dir, savedFileListName))
		})
	}
}

func TestChangedSealedSearchFileIsNotTaken(t *testing.T) {
	for _, suite := range encryptionSuites {
		source := encryptedCheckpointSource(t, suite, 1)
		sameKey := encryptedCheckpointSource(t, suite, 1)
		otherKey := encryptedCheckpointSource(t, suite, 2)
		elsewhere := map[string][]sealedKind{
			"another database":                        sealedKinds(source, "other"),
			"another store opened with the same key":  sealedKinds(sameKey, "db"),
			"another store opened with a another key": sealedKinds(otherKey, "db"),
		}
		for number, kind := range sealedKinds(source, "db") {
			t.Run(suite+"/"+kind.name, func(t *testing.T) {
				dir := t.TempDir()
				kind.write(t, dir, "old")
				old := savedTree(t, dir)
				kind.write(t, dir, "new")
				current := savedTree(t, dir)
				require.Equal(t, "new", kind.read(t, dir))

				damaged := func(what, name string, raw []byte) {
					t.Helper()
					target := t.TempDir()
					writeTree(t, target, current)
					writeTree(t, target, map[string][]byte{name: raw})
					require.Empty(t, kind.read(t, target), "%s: %s", name, what)
				}
				for name, raw := range current {
					for _, size := range []int{0, 3, len(raw) / 2, len(raw) - 1} {
						damaged(fmt.Sprintf("cut to %d of %d bytes", size, len(raw)), name, raw[:size])
					}
					damaged("one byte longer", name, append(bytes.Clone(raw), 0))
					for _, at := range changedPositions(len(raw)) {
						changed := bytes.Clone(raw)
						changed[at] ^= 1
						damaged(fmt.Sprintf("byte %d of %d changed", at, len(raw)), name, changed)
					}
				}
				for from, kinds := range elsewhere {
					foreign := t.TempDir()
					kinds[number].write(t, foreign, "new")
					files := savedTree(t, foreign)
					for name := range current {
						damaged("from "+from, name, files[name])
					}
					target := t.TempDir()
					writeTree(t, target, files)
					require.Empty(t, kind.read(t, target), "all files from %s", from)
				}
				// Each older file alone. A cluster file of an older generation
				// has another name, and the manifest of the current one does not
				// name it.
				for name, raw := range old {
					if _, replaced := current[name]; !replaced || kind.name == "relationships" {
						continue // Relationship vectors are used only for the text they were made from.
					}
					damaged("from an earlier save", name, raw)
				}
			})
		}
	}
}

// changedPositions are the first 80 bytes, which hold every header, and samples
// of the rest with the last bytes.
func changedPositions(size int) []int {
	positions := []int{}
	for at := 0; at < min(size, 80); at++ {
		positions = append(positions, at)
	}
	for at := 80; at < size; at += max(1, size/16) {
		positions = append(positions, at)
	}
	return append(positions, size-1)
}

// An older file together with the older list would fit each other. The list
// names the population record too, and that names the database state.
func TestOlderListOfSealedSearchFilesDoesNotFitTheRecord(t *testing.T) {
	for _, suite := range encryptionSuites {
		t.Run(suite, func(t *testing.T) {
			kinds := map[string]sealedKind{}
			for _, kind := range sealedKinds(encryptedCheckpointSource(t, suite, 1), "db") {
				kinds[kind.name] = kind
			}
			dir := t.TempDir()
			kinds["bm25"].write(t, dir, "old")
			kinds["build_settings.population"].write(t, dir, "stamp-old")
			old := savedTree(t, dir)
			kinds["bm25"].write(t, dir, "new")
			kinds["build_settings.population"].write(t, dir, "stamp-new")
			writeTree(t, dir, map[string][]byte{"bm25.v2": old["bm25.v2"], savedFileListName: old[savedFileListName]})
			require.Empty(t, kinds["build_settings.population"].read(t, dir), "the current record is not on the older list")
			writeTree(t, dir, old)
			require.Equal(t, "stamp-old", kinds["build_settings.population"].read(t, dir), "with the older record the database's own state decides")
		})
	}
}

// A kill between the steps of a save leaves the old files, the new ones, or a
// file that is rejected; never content of one save under the name of another.
func TestKillWhileSealedVectorsAreSaved(t *testing.T) {
	for _, suite := range encryptionSuites {
		t.Run(suite, func(t *testing.T) {
			cipher := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
			dir := t.TempDir()
			base := filepath.Join(dir, "vectors")
			store, err := newVectorFileStore(base, savedFilesDims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.NoError(t, store.Add("first", sealedVector("first")))
			require.NoError(t, store.Save())

			images := map[string]map[string][]byte{}
			vectorCheckpointHook = func(hooked, phase string) {
				if hooked == base {
					images[phase] = savedTree(t, dir)
				}
			}
			t.Cleanup(func() { vectorCheckpointHook = nil })
			require.NoError(t, store.Add("second", sealedVector("second")))
			images["appended"] = savedTree(t, dir)
			partial := savedTree(t, dir)
			partial["vectors.vec"] = partial["vectors.vec"][:len(partial["vectors.vec"])-7]
			require.NoError(t, store.Save())
			vectorCheckpointHook = nil
			require.Len(t, images, 6)
			for phase, image := range images {
				target := t.TempDir()
				writeTree(t, target, image)
				reopened, err := newVectorFileStore(filepath.Join(target, "vectors"), savedFilesDims, cipher)
				require.NoError(t, err, phase)
				require.NoError(t, reopened.Load(), phase)
				want := []string{"first", "second"}
				if phase == "appended" || phase == "prepared" {
					want = want[:1]
				}
				require.ElementsMatch(t, want, reopened.IDs(), phase)
				// The next vector takes the slot of the lost one, with other content.
				require.NoError(t, reopened.Add("third", sealedVector("third")), phase)
				require.NoError(t, reopened.Save(), phase)
				for _, id := range append(want, "third") {
					got, ok := reopened.GetVector(id)
					require.True(t, ok, "%s: %s", phase, id)
					require.Equal(t, sealedVector(id), got, "%s: %s", phase, id)
				}
				require.NoError(t, reopened.Close())
			}
			// A row the kill cut off makes the length wrong: rejected.
			target := t.TempDir()
			writeTree(t, target, partial)
			_, err = newVectorFileStore(filepath.Join(target, "vectors"), savedFilesDims, cipher)
			require.True(t, isRejectedCheckpoint(err), "%v", err)
		})
	}
}

// Each stored row starts with its nonce. The same slot written twice with one
// key, as after a kill, must not repeat it.
func TestSealedVectorRowsNeverRepeatANonce(t *testing.T) {
	for _, suite := range encryptionSuites {
		t.Run(suite, func(t *testing.T) {
			cipher := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
			dir := t.TempDir()
			base := filepath.Join(dir, "vectors")
			open := func() *VectorFileStore {
				store, err := newVectorFileStore(base, savedFilesDims, cipher)
				require.NoError(t, err)
				require.NoError(t, store.Load())
				return store
			}
			store := open()
			require.NoError(t, store.Add("first", sealedVector("first")))
			require.NoError(t, store.Save())
			nonceSize := cipher.RecordOverhead() - 16
			seen := map[string]int{}
			for round := 0; round < 40; round++ {
				// Not saved: the next Load cuts it off, as after a kill.
				require.NoError(t, store.Add("lost", sealedVector("lost")))
				rows := store.rows
				require.NoError(t, store.Close())
				raw, err := os.ReadFile(base + ".vec")
				require.NoError(t, err)
				header := string(raw[:vecHeaderSize])
				row := raw[rows.offset(1):]
				require.Len(t, row, rows.stride())
				seen[header+string(row[:nonceSize])]++
				store = open()
			}
			require.NoError(t, store.Close())
			require.Len(t, seen, 40)
		})
	}
}

// A copied store, or an older copy put back, writes on under the same row key: no
// nonce may follow from the file. A compacted file has a key of its own.
func TestCopiedAndCompactedVectorFilesShareNoNonce(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	for _, suite := range encryptionSuites {
		t.Run(suite, func(t *testing.T) {
			cipher := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
			dir := t.TempDir()
			original, err := newVectorFileStore(filepath.Join(dir, "vectors"), savedFilesDims, cipher)
			require.NoError(t, err)
			require.NoError(t, original.Add("first", sealedVector("first")))
			require.NoError(t, original.Save())
			require.NoError(t, original.Close())
			image := savedTree(t, dir)
			seen, headers := map[string]bool{}, map[string]bool{}
			nonceSize := cipher.RecordOverhead() - 16
			for range 20 {
				copied := t.TempDir()
				writeTree(t, copied, image)
				base := filepath.Join(copied, "vectors")
				store, err := newVectorFileStore(base, savedFilesDims, cipher)
				require.NoError(t, err)
				require.NoError(t, store.Load())
				require.NoError(t, store.Add("second", sealedVector("second")))
				raw, err := os.ReadFile(base + ".vec")
				require.NoError(t, err)
				require.Equal(t, image["vectors.vec"][:vecHeaderSize], raw[:vecHeaderSize], "the copy keeps the key")
				at := store.rows.offset(1)
				seen[string(raw[at:at+int64(nonceSize)])] = true

				require.NoError(t, store.Add("first", sealedVector("other")))
				compacted, err := store.CompactIfNeeded()
				require.NoError(t, err)
				require.True(t, compacted)
				raw, err = os.ReadFile(base + ".vec")
				require.NoError(t, err)
				headers[string(raw[:vecHeaderSize])] = true
				got, ok := store.GetVector("second")
				require.True(t, ok)
				require.Equal(t, sealedVector("second"), got)
				require.NoError(t, store.Close())
			}
			require.Len(t, seen, 20)
			require.Len(t, headers, 20)
			require.NotContains(t, headers, string(image["vectors.vec"][:vecHeaderSize]))
		})
	}
}

// A row that is changed while the server runs ends the reads that meet it with
// an error, and the store refuses to certify the file, also in a save that had begun before.
func TestDamagedSealedRowFailsTheStore(t *testing.T) {
	for _, suite := range encryptionSuites {
		for _, mapped := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/mapped=%t", suite, mapped), func(t *testing.T) {
				cipher := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, suite, 1), "db", "vector-metadata")
				base := filepath.Join(t.TempDir(), "vectors")
				reads := map[string]func(*VectorFileStore) error{
					"GetVector": func(v *VectorFileStore) error { _, ok := v.GetVector("b"); require.False(t, ok); return nil },
					"scoreVectorDot": func(v *VectorFileStore) error {
						_, ok := v.scoreVectorDot(sealedVector("b"), "b")
						require.False(t, ok)
						return nil
					},
					"scoreCandidatesDot": func(v *VectorFileStore) error {
						hits, err := v.scoreCandidatesDot(t.Context(), sealedVector("a"), []Candidate{{ID: "a"}, {ID: "b"}, {ID: "c"}})
						require.Empty(t, hits)
						require.ErrorIs(t, err, errVectorRow)
						return nil
					},
					"IterateChunked": func(v *VectorFileStore) error {
						require.ErrorIs(t, v.IterateChunked(10, func([]string, [][]float32) error { return nil }), errVectorRow)
						return nil
					},
				}
				for name, read := range reads {
					require.NoError(t, removeVectorCheckpoint(base))
					store, err := newVectorFileStore(base, savedFilesDims, cipher)
					require.NoError(t, err)
					if !mapped {
						store.mapFile = func(*os.File, int) ([]byte, func() error, error) { return nil, nil, errors.New("no mapping") }
					}
					for _, id := range []string{"a", "b", "c"} {
						require.NoError(t, store.Add(id, sealedVector(id)))
					}
					require.NoError(t, store.Save())
					certified, err := os.ReadFile(base + ".meta")
					require.NoError(t, err)
					begun, err := store.captureCheckpoint(nil)
					require.NoError(t, err)
					other, err := os.OpenFile(base+".vec", os.O_RDWR, 0)
					require.NoError(t, err)
					at := store.rows.offset(1) + int64(store.rows.stride())/2
					value := make([]byte, 1)
					_, err = other.ReadAt(value, at)
					require.NoError(t, err)
					value[0] ^= 1
					_, err = other.WriteAt(value, at)
					require.NoError(t, err)
					require.NoError(t, other.Close())

					reported := 0
					store.rowErr.report = func(error) { reported++ }
					require.NoError(t, store.rowErr.err(), name)
					require.NoError(t, read(store))
					require.NoError(t, read(store))
					require.Equal(t, 1, reported, "%s: logged once", name)
					require.ErrorIs(t, store.rowErr.err(), errVectorRow, name)
					require.ErrorIs(t, store.checkpointHealth(), errVectorRow, name)
					require.ErrorIs(t, begun.publish(), errVectorRow, name)
					require.NoError(t, store.publicationErr, name)
					require.ErrorIs(t, store.Save(), errVectorRow, name)
					after, err := os.ReadFile(base + ".meta")
					require.NoError(t, err)
					require.Equal(t, certified, after, name)
					require.NoError(t, store.Close())
				}
			})
		}
	}
}

// Versions before the sealed form read the relationship file at every start and
// do not open a database whose file they cannot decode. decodeRelationshipSnapshot
// is their reader; it must take the frame for a snapshot of format 1, which
// loadRelationshipVectors ignores.
func TestSealedRelationshipFileIsAnOldSnapshotToEarlierVersions(t *testing.T) {
	cipher := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1), "db", "relationship-vectors")
	entries := map[string]*relationshipEntry{}
	for i := range 400 { // more than two chunks
		vec := make([]float32, 1536)
		vec[i%len(vec)] = 1
		entries[fmt.Sprintf("relationship-%d", i)] = &relationshipEntry{Source: uint64(i), Vectors: [][]float32{vec}}
	}
	path := filepath.Join(t.TempDir(), "bm25.v2.relationships")
	require.NoError(t, writeRelationshipSnapshot(path, &relationshipVectorsFile{Format: relationshipVectorsFormat, Entries: entries}, 0o600, storage.SyncDir, cipher))
	file, err := os.Open(path)
	require.NoError(t, err)
	defer file.Close()
	old, err := decodeRelationshipSnapshot(file)
	require.NoError(t, err)
	require.Equal(t, 1, old.Format)
	require.Len(t, old.Entries, 3)
	for _, entry := range old.Entries {
		require.Nil(t, entry)
	}
	require.NoError(t, UpgradeRelationshipSnapshot(path, false, nil))
	_, err = file.Seek(0, 0)
	require.NoError(t, err)
	stored, err := openRelationshipSnapshot(file, cipher)
	require.NoError(t, err)
	require.Equal(t, entries, stored.Entries)
}

func TestDiscardPlaintextSearchFiles(t *testing.T) {
	base := t.TempDir()
	clear := []string{
		"g-1234567890abcdef/vectors.vec", "g-1234567890abcdef/vectors.meta", "g-1234567890abcdef/hnsw", "g-1234567890abcdef/hnsw.tmp",
		"g-1234567890abcdef/hnsw_ivf/MANIFEST", "g-1234567890abcdef/hnsw_ivf/g1-0", "g-1234567890abcdef/ivfpq/lists",
		"g-1234567890abcdef/.tmp-17/lists", "g-1234567890abcdef/.bak-17/codebooks", "g-1234567890abcdef/bm25.v2.relationships",
		"g-1234567890abcdef/.relationship-vectors-5.tmp", "g-1234567890abcdef/build_settings", "g-1234567890abcdef/build_settings.population",
		"g-1234567890abcdef/.search-population-9/vectors.vec.next", "g-1234567890abcdef/.search-population-9/hnsw_ivf.previous/g1-1",
		"vectors.gob", "hnsw",
	}
	keep := []string{"CURRENT", "g-1234567890abcdef/notes", "other/hnsw"}
	for _, name := range append(append([]string{}, clear...), keep...) {
		writeTree(t, base, map[string][]byte{name: []byte("\x82readable content of an earlier version")})
	}
	// The sealed files of a store stay.
	sealed := t.TempDir()
	for _, kind := range sealedKinds(encryptedCheckpointSource(t, storage.BadgerEncryptionXChaCha20Poly1305, 1), "db") {
		kind.write(t, sealed, "word")
	}
	want := savedTree(t, sealed)
	moved := map[string][]byte{}
	for name, raw := range want {
		moved["g-fedcba0987654321/"+name] = raw
	}
	writeTree(t, base, moved)

	removed, err := removePlaintextSearchFiles(base)
	require.NoError(t, err)
	require.Equal(t, len(clear), removed)
	left := savedTree(t, base)
	for name, raw := range moved {
		require.Equal(t, raw, left[name], name)
		delete(left, name)
	}
	for _, name := range keep {
		require.Contains(t, left, name)
		delete(left, name)
	}
	require.Empty(t, left)
	removed, err = removePlaintextSearchFiles(base)
	require.NoError(t, err)
	require.Zero(t, removed)
	require.False(t, strings.HasPrefix(string(want["vectors.vec"]), vecFileMagic))
}
