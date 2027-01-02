package search

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// makeCodesNow makes the codes that are missing before it returns.
func makeCodesNow(store *VectorFileStore) {
	store.background = func(work func(context.Context)) bool { work(context.Background()); return true }
	store.wantRowCodes()
	store.background = nil
	store.maker.Retry()
}

// inMemory has the system answer for this test what of a store's files is in memory; the
// files of a test always are. here is asked for each page of its vectors: codes are always
// read.
func inMemory(t testing.TB, here func() bool) {
	t.Helper()
	before, gap := pagesInMemory, vectorBlockReadGap
	t.Cleanup(func() { pagesInMemory, vectorBlockReadGap = before, gap })
	vectorBlockReadGap = 0 // the vectors of a test are so small that no codes would be read
	pagesInMemory = func(pages []byte, _ uintptr) {
		for i := range pages {
			pages[i] = 0
			if here() {
				pages[i] = 1
			}
		}
	}
}

func yes() bool { return true }
func no() bool  { return false }

// byChance is asked by several readers at once.
func byChance() bool { return rand.Intn(20) > 0 }

// requireCodesFit checks that a block that passes for made has the codes of its rows, and
// that searches answer bit by bit as they do without codes.
func requireCodesFit(t *testing.T, store *VectorFileStore, questions [][]float32) {
	t.Helper()
	before, gap := pagesInMemory, vectorBlockReadGap
	defer func() { pagesInMemory, vectorBlockReadGap = before, gap }()
	ask := func() (all [][]Candidate) {
		for _, question := range questions {
			for _, k := range []int{1, 10, 5000} {
				for _, least := range []float64{-1, .2} {
					hits, _, err := store.bestRows(t.Context(), question, k, least)
					require.NoError(t, err)
					all = append(all, hits)
				}
			}
		}
		return all
	}
	inMemory(t, no)
	with := map[string][][]Candidate{"nothing in memory": ask()} // it meets the damage too
	inMemory(t, byChance)
	with["some in memory"] = ask()
	inMemory(t, yes)
	with["all in memory"] = ask()
	inMemory(t, no)
	vectorBlockReadGap = int64(100 * store.rows.stride()) // codes, or vectors after a block with many hits
	with["many hits"] = ask()
	if codes := store.codes; codes != nil {
		want := make(rowCode, rowCodeSize(store.dimensions))
		stored, opened := store.passScratch(store.passForm()).room()
		for block := range len(store.rowKeys) / exactBlock {
			made, _ := codes.Read(int64(block), stored, opened)
			if made == nil {
				continue
			}
			for i := range exactBlock {
				row, err := store.rows.read(store.file, int64(block*exactBlock+i))
				require.NoError(t, err)
				want.encode(row)
				if !bytes.Equal(want, made[i*len(want):][:len(want)]) {
					t.Fatalf("block %d, row %d has the code of another vector", block, i)
				}
			}
		}
		inMemory(t, no)
		store.codes = nil
		without := ask()
		store.codes = codes
		for name, answers := range with {
			require.Equal(t, without, answers, name)
		}
	}
}

// Where the parts of a stored file of codes are.
const (
	codesNameStart     = 9
	codesContentsStart = 64
	codesBlocksStart   = 4096
)

// readCodes and writeCodes go to the file as it lies on the disk, behind the store's back.
func readCodes(t *testing.T, store *VectorFileStore, block, at int64, count int) []byte {
	t.Helper()
	data, err := os.ReadFile(store.vecPath + rowcodes.Suffix)
	require.NoError(t, err)
	return data[codesBlocksStart+block*int64(store.rowCodesKind().StoredBytes())+at:][:count]
}

func writeCodes(t *testing.T, store *VectorFileStore, block, at int64, data []byte) {
	t.Helper()
	file, err := os.OpenFile(store.vecPath+rowcodes.Suffix, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = file.WriteAt(data, codesBlocksStart+block*int64(store.rowCodesKind().StoredBytes())+at)
	require.NoError(t, err)
	require.NoError(t, file.Close())
}

// logTo has the store log to the returned buffer.
func logTo(store *VectorFileStore) *bytes.Buffer {
	logged, slot := &bytes.Buffer{}, &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	return logged
}

func copyFiles(t *testing.T, from string) (to string) {
	t.Helper()
	to = t.TempDir()
	require.NoError(t, os.CopyFS(to, os.DirFS(from)))
	return to
}

// Codes outlive a start: the next one uses them and makes none.
func TestRowCodesOutliveAStart(t *testing.T) {
	needsCodes(t)
	const dims = 32
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			random := rand.New(rand.NewSource(1))
			open := func() *VectorFileStore {
				store, err := newVectorFileStore(base, dims, cipher)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				require.NoError(t, store.Load())
				return store
			}
			store := open()
			for i := range 3*exactBlock + 5 {
				require.NoError(t, store.Add(fmt.Sprint(i), randomVector(random, dims)))
			}
			questions := [][]float32{randomVector(random, dims), randomVector(random, dims)}
			require.NoError(t, store.Save())
			vectors, err := os.ReadFile(base + ".vec")
			require.NoError(t, err)
			logged := logTo(store)
			makeCodesNow(store)
			require.Equal(t, 1, strings.Count(logged.String(), "made codes for 3072 vectors"))
			requireCodesFit(t, store, questions)
			require.NoError(t, store.Save())
			require.NoError(t, store.Close())
			after, err := os.ReadFile(base + ".vec")
			require.NoError(t, err)
			require.True(t, bytes.Equal(vectors, after), "the vector file does not know of the codes")
			codes, err := os.ReadFile(base + ".vec.codes")
			require.NoError(t, err)

			store = open()
			coded, size, damaged := store.rowCodeStatus()
			require.EqualValues(t, 3*exactBlock, coded)
			require.EqualValues(t, len(codes), size)
			require.Zero(t, damaged)
			_, missing := store.codes.Missing(3)
			require.False(t, missing)
			inMemory(t, no)
			_, fromCodes, err := sweepRows(t.Context(), store, 0, store.liveRows(), func(found []int, _ int64, _ float32, _ []float32, _ rowCode) []int { return found })
			require.NoError(t, err)
			require.True(t, fromCodes)
			requireCodesFit(t, store, questions)
			require.NoError(t, store.Close())
			again, err := os.ReadFile(base + ".vec.codes")
			require.NoError(t, err)
			require.True(t, bytes.Equal(codes, again), "nothing was made anew")
		})
	}
}

// Whatever happens to a store, and wherever a kill or an earlier version leaves its files:
// codes are used only with the rows they are of.
func TestRowCodesNeverPassForThoseOfOtherRows(t *testing.T) {
	needsCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	const dims = 8
	for name, cipher := range appendFailureCiphers(t) {
		reused, killed := 0, 0
		for seed := range int64(3) {
			t.Run(fmt.Sprintf("%s/%d", name, seed), func(t *testing.T) {
				random := rand.New(rand.NewSource(seed))
				questions := [][]float32{randomVector(random, dims), randomVector(random, dims)}
				dir := t.TempDir()
				open := func(dir string) *VectorFileStore {
					store, err := newVectorFileStore(filepath.Join(dir, "vectors"), dims, cipher)
					require.NoError(t, err)
					t.Cleanup(func() { _ = store.Close() })
					require.NoError(t, store.Load())
					return store
				}
				store, next := open(dir), 1
				// Something is saved already: a kill in the first save leaves nothing to open.
				require.NoError(t, store.Add("0", randomVector(random, dims)))
				require.NoError(t, store.Save())
				t.Cleanup(func() { vectorCheckpointHook = nil })
				// A start on what a kill leaves here: it answers right, before it has made
				// the missing codes and after.
				kill := func() {
					killed++
					hook := vectorCheckpointHook // opening the files can go through the same steps
					vectorCheckpointHook = nil
					defer func() { vectorCheckpointHook = hook }()
					left := open(copyFiles(t, dir))
					if coded, _, _ := left.rowCodeStatus(); coded > 0 {
						reused++
					}
					requireCodesFit(t, left, questions)
					for i := range 700 { // the rows that were lost get their numbers again
						require.NoError(t, left.Add(fmt.Sprint("later", i), randomVector(random, dims)))
					}
					makeCodesNow(left)
					requireCodesFit(t, left, questions)
					require.NoError(t, left.Close())
				}
				for step := range 25 {
					switch action := random.Intn(9); action {
					case 0, 1, 2:
						for range random.Intn(900) {
							id := next
							if next++; random.Intn(4) == 0 {
								id = random.Intn(next)
							}
							require.NoError(t, store.Add(fmt.Sprint(id), randomVector(random, dims)))
						}
					case 3:
						for range random.Intn(200) {
							store.Remove(fmt.Sprint(random.Intn(next + 1)))
						}
					case 4, 5:
						makeCodesNow(store)
					case 6: // a save, killed at each of its steps
						vectorCheckpointHook = func(string, string) { kill() }
						err := store.Save()
						vectorCheckpointHook = nil
						require.NoError(t, err)
					case 7:
						if step%2 == 0 {
							vectorCheckpointHook = func(string, string) { kill() }
							_, err := store.CompactIfNeeded()
							vectorCheckpointHook = nil
							require.NoError(t, err)
							break
						}
						// An earlier version writes, and knows nothing of the codes.
						require.NoError(t, store.Save())
						require.NoError(t, store.Close())
						codes, err := os.ReadFile(filepath.Join(dir, "vectors.vec.codes"))
						store = open(dir)
						require.NoError(t, store.useCodesLocked(nil).Close())
						for i := range random.Intn(1200) {
							require.NoError(t, store.Add(fmt.Sprint("old", i), randomVector(random, dims)))
						}
						require.NoError(t, store.Save())
						require.NoError(t, store.Close())
						if err == nil {
							require.NoError(t, os.WriteFile(filepath.Join(dir, "vectors.vec.codes"), codes, 0o644))
						}
						store = open(dir)
					case 8:
						if random.Intn(2) == 0 {
							require.NoError(t, store.Save())
						}
						require.NoError(t, store.Close())
						store = open(dir)
					}
					requireCodesFit(t, store, questions)
				}
			})
		}
		require.NotZero(t, killed, name)
		require.NotZero(t, reused, name)
	}
}

// Damage to the codes changes no answer. It is logged once for each block, counted, and
// mended.
func TestDamagedRowCodes(t *testing.T) {
	needsCodes(t)
	const dims, blocks = 16, 6
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			random := rand.New(rand.NewSource(3))
			store, err := newVectorFileStore(base, dims, cipher)
			require.NoError(t, err)
			for i := range blocks * exactBlock {
				require.NoError(t, store.Add(fmt.Sprint(i), randomVector(random, dims)))
			}
			questions := [][]float32{randomVector(random, dims)}
			makeCodesNow(store)
			require.NoError(t, store.Save())
			require.NoError(t, store.Close())
			good, err := os.ReadFile(base + ".vec.codes")
			require.NoError(t, err)
			stride := (len(good) - codesBlocksStart) / blocks

			open := func(change func(codes []byte) []byte) (*VectorFileStore, *bytes.Buffer) {
				_ = store.Close() // the one before
				require.NoError(t, os.WriteFile(base+".vec.codes", change(bytes.Clone(good)), 0o644))
				store, err = newVectorFileStore(base, dims, cipher)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				logged := logTo(store)
				require.NoError(t, store.Load())
				return store, logged
			}
			block := func(codes []byte, i int) []byte { return codes[codesBlocksStart+i*stride:][:stride] }
			check := func(store *VectorFileStore, logged *bytes.Buffer, coded, damaged int) {
				t.Helper()
				requireCodesFit(t, store, questions)
				has, size, found := store.rowCodeStatus()
				if store.codes != nil { // blocks that are not used take their space too
					info, err := os.Stat(base + ".vec.codes")
					require.NoError(t, err)
					require.Equal(t, info.Size(), size)
				}
				require.EqualValues(t, coded*exactBlock, has)
				require.EqualValues(t, damaged, found)
				require.Equal(t, damaged, strings.Count(logged.String(), "cannot be used"))
			}

			t.Run("bits", func(t *testing.T) {
				store, logged := open(func(codes []byte) []byte {
					block(codes, 1)[stride/2] ^= 1
					copy(block(codes, 3), block(codes, 4)) // another block's
					return codes
				})
				check(store, logged, blocks-2, 2)
				require.Contains(t, logged.String(), "block 1 of the vector codes in")
				require.Contains(t, logged.String(), "block 3 of the vector codes in")
				makeCodesNow(store)
				check(store, logged, blocks, 2)
				// The same block again: counted, but not logged once more.
				writeCodes(t, store, 1, 200, []byte{1, 2, 3, 4})
				requireCodesFit(t, store, questions)
				_, _, found := store.rowCodeStatus()
				require.EqualValues(t, 3, found)
				require.Equal(t, 2, strings.Count(logged.String(), "cannot be used"))
			})
			t.Run("begins with zeros", func(t *testing.T) {
				store, logged := open(func(codes []byte) []byte { clear(block(codes, 2)[:16]); return codes })
				check(store, logged, blocks-1, 1)
			})
			t.Run("never made", func(t *testing.T) {
				store, logged := open(func(codes []byte) []byte { clear(block(codes, 2)); return codes })
				check(store, logged, blocks-1, 0)
			})
			t.Run("cut off", func(t *testing.T) {
				store, logged := open(func(codes []byte) []byte { return codes[:codesBlocksStart+4*stride-1] })
				check(store, logged, 3, 0)
			})
			for part, at := range map[string]int{"header": 1, "form": codesNameStart + 6, "link": codesContentsStart + 3} {
				t.Run(part, func(t *testing.T) {
					store, logged := open(func(codes []byte) []byte { codes[at] ^= 1; return codes })
					check(store, logged, 0, 0)
					makeCodesNow(store)
					check(store, logged, blocks, 0)
				})
			}
			t.Run("empty", func(t *testing.T) {
				store, logged := open(func([]byte) []byte { return nil })
				check(store, logged, 0, 0)
			})
		})
	}
}

// A block is checked at every use, also when the last one found it whole. One that fails is
// not used: the hits, their order and their scores are those of the vectors, and the block
// is counted and made anew.
func TestRowCodesAreCheckedAtEveryUse(t *testing.T) {
	needsCodes(t)
	const dims, blocks = 16, 3
	random := rand.New(rand.NewSource(8))
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	for i := range blocks * exactBlock {
		require.NoError(t, store.Add(fmt.Sprint(i), randomVector(random, dims)))
	}
	question := randomVector(random, dims)
	ask := func() []Candidate {
		hits, _, err := store.bestRows(t.Context(), question, 50, -1)
		require.NoError(t, err)
		return hits
	}
	want := ask()
	makeCodesNow(store)
	logged := logTo(store)
	// One bit: the sign of the scale of the best hit, so that its bound excludes it.
	best, err := strconv.ParseInt(want[0].ID, 10, 64)
	require.NoError(t, err)
	block := best / exactBlock
	has := func() bool { number, missing := store.codes.Missing(blocks); return !missing || number != block }
	damage := func() {
		at := best%exactBlock*int64(rowCodeSize(dims)) + 3
		sign := readCodes(t, store, block, at, 1)
		sign[0] ^= 0x80
		writeCodes(t, store, block, at, sign)
	}
	inMemory(t, no)
	for range 2 {
		require.Equal(t, want, ask()) // a use that finds it whole
		require.True(t, has())
		damage()
		require.Equal(t, want, ask())
		require.False(t, has())
		makeCodesNow(store)
		require.True(t, has())
	}
	_, _, found := store.rowCodeStatus()
	require.EqualValues(t, 2, found)
	require.Equal(t, 1, strings.Count(logged.String(), "cannot be used"))
}

// The codes are of the vectors that the store has open, whatever lies at the path of its
// file meanwhile: they are tied to the digest of the first.
func TestRowCodesAreMadeFromTheOpenFile(t *testing.T) {
	needsCodes(t)
	if runtime.GOOS == "windows" {
		t.Skip("an open file cannot be replaced")
	}
	const dims = 16
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			random := rand.New(rand.NewSource(11))
			fill := func(base string) *VectorFileStore {
				store, err := newVectorFileStore(base, dims, cipher)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				for i := range 2 * exactBlock {
					require.NoError(t, store.Add(fmt.Sprint(i), randomVector(random, dims)))
				}
				require.NoError(t, store.Save())
				return store
			}
			base, other := filepath.Join(t.TempDir(), "vectors"), filepath.Join(t.TempDir(), "vectors")
			store := fill(base)
			require.NoError(t, fill(other).Close())
			require.NoError(t, os.Rename(base+".vec", base+".own"))
			require.NoError(t, os.Rename(other+".vec", base+".vec"))
			makeCodesNow(store)
			require.EqualValues(t, 2*exactBlock, codedRows(store))
			questions := [][]float32{randomVector(random, dims), randomVector(random, dims)}
			requireCodesFit(t, store, questions)
			require.NoError(t, store.Close())

			require.NoError(t, os.Rename(base+".own", base+".vec"))
			store, err := newVectorFileStore(base, dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.NoError(t, store.Load())
			require.EqualValues(t, 2*exactBlock, codedRows(store))
			requireCodesFit(t, store, questions)
		})
	}
}

// What a reader of a pass holds is what is counted for it, whatever was asked of the store
// before, and all of them together stay within the limit.
func TestReadersHoldWhatIsCounted(t *testing.T) {
	needsCodes(t)
	const dims, wide = 1536, 65536
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(16))
	vec := randomVector(rand.New(rand.NewSource(15)), dims)
	// held goes over all that a scratch refers to, so that a new part cannot be left out.
	var held func(t *testing.T, part reflect.Value) int
	held = func(t *testing.T, part reflect.Value) (bytes int) {
		switch part.Kind() {
		case reflect.Slice:
			return part.Cap() * int(part.Type().Elem().Size())
		case reflect.Struct:
			for i := range part.NumField() {
				bytes += held(t, part.Field(i))
			}
		case reflect.Int:
		default:
			t.Fatalf("a scratch has a %s: how is it counted?", part.Type())
		}
		return bytes
	}
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			store, err := newVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			for i := range 3*exactBlock + 100 { // blocks with codes, and rows without
				require.NoError(t, store.Add(fmt.Sprint(i), vec))
			}
			makeCodesNow(store)
			form := store.passForm()
			require.Greater(t, passReaders(form.bytes()), 1)
			require.LessOrEqual(t, passReaders(form.bytes())*form.bytes(), mostPassBytes)

			candidates, places := make([]Candidate, wide), make([]uint32, wide)
			for i := range wide {
				candidates[i].ID, places[i] = fmt.Sprint(i%exactBlock), uint32(i%exactBlock)
			}
			for round, here := range []func() bool{no, yes, byChance, no} {
				inMemory(t, here)
				require.NoError(t, store.visitRows(t.Context(), dims, candidates, func(vfsCandidateOffset, []float32) {}))
				require.NoError(t, store.visitPlaces(t.Context(), store.liveRows(), places, func(float32) bool { return true }, func(int, []float32, float32) {}))
				_, _, err := sweepRows(t.Context(), store, 0, store.liveRows(), func(found []int, _ int64, _ float32, _ []float32, _ rowCode) []int { return found })
				require.NoError(t, err)
				var taken []*passScratch
				for range 2 * mostPassReaders { // those of the pool, and new ones
					scratch := store.passScratch(form)
					taken = append(taken, scratch)
					require.LessOrEqual(t, held(t, reflect.ValueOf(scratch).Elem()), form.bytes(), "round %d", round)
				}
				// With both large parts it is exactly what is counted.
				scratch := taken[0]
				stored, opened := scratch.room()
				codes, err := store.codes.Read(0, stored, opened)
				require.NoError(t, err)
				require.NotNil(t, codes)
				require.Equal(t, form.bytes(), held(t, reflect.ValueOf(scratch).Elem()), "round %d", round)
				for _, scratch := range taken {
					store.passScratches.Put(scratch)
				}
			}
		})
	}
}

// A store that is opened while another one still answers from the same files, as when the
// indexes of a running service are built again, changes nothing of the codes that the other
// reads, also of rows that were not saved.
func TestOpeningLeavesTheCodesThatOthersRead(t *testing.T) {
	needsCodes(t)
	const dims = 512
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			random := rand.New(rand.NewSource(16))
			base := filepath.Join(t.TempDir(), "vectors")
			open := func() *VectorFileStore {
				store, err := newVectorFileStore(base, dims, cipher)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				require.NoError(t, store.Load())
				return store
			}
			add := func(store *VectorFileStore, name string, count int) {
				for i := range count {
					require.NoError(t, store.Add(fmt.Sprint(name, i), randomVector(random, dims)))
				}
			}
			serving := open()
			add(serving, "saved", 2*exactBlock)
			require.NoError(t, serving.Save())
			add(serving, "later", 2*exactBlock)
			makeCodesNow(serving)
			question := randomVector(random, dims)
			ask := func(store *VectorFileStore) []Candidate {
				hits, _, err := store.bestRows(t.Context(), question, 20, -1)
				require.NoError(t, err)
				return hits
			}
			inMemory(t, no)
			want := ask(serving)

			next := open()
			require.EqualValues(t, 2*exactBlock, codedRows(next))
			inMemory(t, no)
			require.Equal(t, want, ask(serving), "to the last block")
			_, _, damaged := serving.rowCodeStatus()
			require.Zero(t, damaged)
			require.EqualValues(t, 4*exactBlock, codedRows(serving))

			// The serving one is closed, and its rows that were not saved are gone.
			require.NoError(t, serving.Close())
			questions := [][]float32{question}
			requireCodesFit(t, next, questions)
			require.NoError(t, next.Save())
			add(next, "other", 2*exactBlock)
			require.NoError(t, next.Save()) // others have their numbers, and no codes yet
			require.NoError(t, next.Close())
			last := open()
			require.EqualValues(t, 2*exactBlock, codedRows(last))
			requireCodesFit(t, last, questions)
			makeCodesNow(last)
			require.EqualValues(t, 4*exactBlock, codedRows(last))
			requireCodesFit(t, last, questions)
		})
	}
}

// A second store that is filled and makes codes beside a serving one leaves every code alone
// that the other reads: they lie in one file until then, and in two afterwards.
func TestAStoreBesideAServingOneHasItsOwnCodes(t *testing.T) {
	needsCodes(t)
	inMemory(t, no)
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			base := filepath.Join(t.TempDir(), "vectors")
			open := func() *VectorFileStore {
				store, err := newVectorFileStore(base, 3, cipher)
				require.NoError(t, err)
				t.Cleanup(func() { _ = store.Close() })
				require.NoError(t, store.Load())
				return store
			}
			add := func(store *VectorFileStore, first int, best bool) {
				for i := range exactBlock {
					row := []float32{0, 1, 0}
					if i == 0 && best {
						row = []float32{1, 0, 0}
					}
					require.NoError(t, store.Add(fmt.Sprint(first+i), row))
				}
			}
			ask := func(store *VectorFileStore) []Candidate {
				hits, _, err := store.bestRows(t.Context(), []float32{1, 0, 0}, 1, .9)
				require.NoError(t, err)
				return hits
			}
			serving := open()
			add(serving, 0, false)
			require.NoError(t, serving.Save())
			add(serving, exactBlock, true)
			makeCodesNow(serving)
			want := ask(serving)
			require.Len(t, want, 1)

			next := open()
			require.EqualValues(t, exactBlock, codedRows(next), "it reads the codes of the other")
			require.Empty(t, ask(next))
			add(next, exactBlock, false)
			makeCodesNow(next)
			require.EqualValues(t, 2*exactBlock, codedRows(next))
			require.Equal(t, want, ask(serving))
			require.Empty(t, ask(next))
			require.Zero(t, serving.rowErr.err())
			questions := [][]float32{{1, 0, 0}, {0, 1, 0}}
			requireCodesFit(t, serving, questions)
			requireCodesFit(t, next, questions)
			require.NoError(t, serving.Close())
			require.NoError(t, next.Save())
			require.NoError(t, next.Close())
			last := open()
			require.EqualValues(t, 2*exactBlock, codedRows(last), "the end of the serving one has taken nothing")
			requireCodesFit(t, last, questions)
		})
	}
}

// A vector file that ends too early is damage to the vectors: the codes are not given up.
func TestAVectorFileThatIsCutOffIsNoFaultOfItsCodes(t *testing.T) {
	needsCodes(t)
	for name, cipher := range appendFailureCiphers(t) {
		t.Run(name, func(t *testing.T) {
			store, err := newVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			for i := range exactBlock {
				require.NoError(t, store.Add(fmt.Sprint(i), []float32{1, 0, 0}))
			}
			require.NoError(t, store.Save())
			require.NoError(t, os.Truncate(store.vecPath, store.rows.offset(exactBlock)-1))
			logged := logTo(store)
			makeCodesNow(store)
			require.NotNil(t, store.codes)
			require.NotContains(t, logged.String(), "making codes")
			if cipher != nil {
				require.ErrorIs(t, store.checkpointHealth(), errVectorRow)
			}
		})
	}
}

// A damaged row that nobody needs any more goes with a compaction. Who reads it still, in the
// file before, does not stop the store: neither the maker of codes nor a reader with a file
// of its own. A damaged row of the file in use does, also one that a move has brought there.
func TestARowOfTheFileBeforeStopsNobody(t *testing.T) {
	needsCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	t.Cleanup(func() { vectorRowOpenHook = nil })
	for name, cipher := range appendFailureCiphers(t) {
		if cipher == nil {
			continue
		}
		for reader, read := range map[string]func(store *VectorFileStore){
			"maker": makeCodesNow,
			"lease": func(store *VectorFileStore) {
				lease, err := store.beginReadLease()
				require.NoError(t, err)
				defer lease.Close()
				_, _, err = lease.at(nil, 0)
				require.ErrorIs(t, err, errVectorRow)
			},
			"iteration": func(store *VectorFileStore) {
				require.Error(t, store.IterateChunked(1, func([]string, [][]float32) error { return nil }))
			},
		} {
			for _, happens := range []string{"nothing", "compaction", "move"} {
				t.Run(name+"/"+reader+"/"+happens, func(t *testing.T) {
					store, err := newVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3, cipher)
					require.NoError(t, err)
					t.Cleanup(func() { _ = store.Close() })
					for i := range exactBlock + 1 {
						require.NoError(t, store.Add(fmt.Sprint(i), []float32{1, 0, 0}))
					}
					file, err := os.OpenFile(store.vecPath, os.O_WRONLY, 0)
					require.NoError(t, err)
					_, err = file.WriteAt(make([]byte, store.rows.stride()), store.rows.offset(0))
					require.NoError(t, err)
					require.NoError(t, file.Close())
					vectorRowOpenHook = func() { // between the read of the row and its use
						vectorRowOpenHook = nil
						switch happens {
						case "move":
							require.NoError(t, store.relocateCheckpoint(filepath.Join(filepath.Dir(store.vecPath), "private", "vectors")))
						case "compaction":
							require.True(t, store.Remove("0"))
							compacted, err := store.CompactIfNeeded()
							require.NoError(t, err)
							require.True(t, compacted)
						}
					}
					read(store)
					vectorRowOpenHook = nil
					if happens != "nothing" {
						require.NoError(t, store.checkpointHealth())
						require.NoError(t, store.Add("more", []float32{0, 1, 0}))
					}
					if happens == "move" {
						_, _, err := store.bestRows(t.Context(), []float32{1, 0, 0}, 1, -1)
						require.ErrorIs(t, err, errVectorRow)
					}
					if happens != "compaction" {
						require.ErrorIs(t, store.checkpointHealth(), errVectorRow)
						require.ErrorIs(t, store.relocateCheckpoint(filepath.Join(t.TempDir(), "vectors")), errVectorRow)
					}
				})
			}
		}
	}
}

// Every file has its own record of damage. Readers of the one before and of the present one
// note theirs beside each other: the first does not stop a sound store, and does not push out
// what the second has found. A query that has met damage reports it, whatever became of the file.
func TestDamageBelongsToItsFile(t *testing.T) {
	for name, cipher := range appendFailureCiphers(t) {
		if cipher == nil {
			continue
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			store, err := newVectorFileStore(filepath.Join(dir, "vectors"), 3, cipher)
			require.NoError(t, err)
			t.Cleanup(func() { _ = store.Close() })
			require.NoError(t, store.Add("0", []float32{1, 0, 0}))
			require.NoError(t, store.Save())
			damage := func(file *os.File) {
				_, err := file.WriteAt(make([]byte, store.rows.stride()), store.rows.offset(0))
				require.NoError(t, err)
			}
			before, err := os.OpenFile(store.vecPath, os.O_WRONLY, 0)
			require.NoError(t, err)
			defer before.Close()
			logged, retired := logTo(store), store.vecPath
			lease, err := store.beginReadLease()
			require.NoError(t, err)
			defer lease.Close()
			svc := &Service{vectorFileStore: store}
			check := svc.watchVectorRows()
			require.NoError(t, store.relocateCheckpoint(filepath.Join(dir, "private", "vectors")))
			damage(before)
			require.NoError(t, check())
			_, _, err = lease.at(nil, 0)
			require.ErrorIs(t, err, errVectorRow)
			require.NoError(t, store.checkpointHealth(), "the moved file is sound")
			require.Contains(t, logged.String(), retired+"; searches that read this file fail")
			_, err = store.readVectorAtLocked(0)
			require.NoError(t, err)
			require.ErrorIs(t, check(), errVectorRow, "the query had begun on the file before")
			require.NoError(t, svc.watchVectorRows()())

			present, err := os.OpenFile(store.vecPath, os.O_WRONLY, 0)
			require.NoError(t, err)
			defer present.Close()
			damage(present)
			var readers sync.WaitGroup
			for range 4 {
				readers.Go(func() { _, _, _ = lease.at(nil, 0) })
				readers.Go(func() {
					store.mu.RLock()
					defer store.mu.RUnlock()
					_, _ = store.readVectorAtLocked(0)
				})
			}
			readers.Wait()
			require.ErrorIs(t, store.checkpointHealth(), errVectorRow)
		})
	}
}

// Equal vectors of one node come in the order of the file, whatever of it is in memory.
func TestEqualVectorsOfOneNodeHaveOneOrder(t *testing.T) {
	needsCodes(t)
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	first, last := nodeNamedVectorKey("doc", "v0"), nodeNamedVectorKey("doc", "v1")
	require.NoError(t, store.Add(first, []float32{1, 0, 0}))
	for i := range exactBlock - 1 {
		require.NoError(t, store.Add(fmt.Sprint(i), []float32{0, 1, 0}))
	}
	require.NoError(t, store.Add(last, []float32{1, 0, 0}))
	for _, coded := range []bool{false, true} {
		if coded {
			makeCodesNow(store)
		}
		for _, here := range []func() bool{yes, no} {
			inMemory(t, here)
			for k, want := range map[int][]string{1: {first}, 2: {first, last}, 3: {first, last}} {
				hits, _, err := store.bestRows(t.Context(), []float32{1, 0, 0}, k, .9)
				require.NoError(t, err)
				var got []string
				for _, hit := range hits {
					got = append(got, hit.ID)
				}
				require.Equal(t, want, got)
			}
		}
	}
}

// Forty nodes have the same vector twice. They come by their IDs, and the two of each in the
// order of the file, which has the nodes the other way round: with fewer places than hits and
// with more, from codes, from memory, and from both.
func TestManyEqualVectorsHaveOneOrder(t *testing.T) {
	needsCodes(t)
	const nodes, rows = 40, 2*exactBlock + 100 // the last rows have no codes
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	equal, want := map[int]string{}, make([]string, 2*nodes)
	for node := range nodes {
		for second, at := range []int{(nodes - node) * 20, rows - (node+1)*25} {
			key := nodeNamedVectorKey(fmt.Sprintf("doc%02d", node), fmt.Sprint("v", 1-second))
			equal[at], want[2*node+second] = key, key
		}
	}
	for i := range rows {
		key, row := equal[i], []float32{1, 0, 0}
		if key == "" {
			key, row = fmt.Sprint(i), []float32{0, 1, 0}
		}
		require.NoError(t, store.Add(key, row))
	}
	for _, coded := range []bool{false, true} {
		if coded {
			makeCodesNow(store)
		}
		for name, here := range map[string]func() bool{"memory": yes, "disk": no, "both": func() bool { return rand.Intn(2) == 0 }} {
			inMemory(t, here)
			for range 5 {
				for _, k := range []int{30, 100} {
					hits, _, err := store.bestRows(t.Context(), []float32{1, 0, 0}, k, .9)
					require.NoError(t, err)
					var got []string
					for _, hit := range hits {
						got = append(got, hit.ID)
					}
					require.Equal(t, want[:min(k, len(want))], got, "%s, codes: %v, %d", name, coded, k)
				}
			}
		}
	}
}

// A request that reads no row of the file asks for no codes, and a pass does.
func TestOnlyAPassAsksForCodes(t *testing.T) {
	needsCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, exactBlock, 32))
	store := svc.vectorFileStore
	asked := 0
	store.background = func(func(context.Context)) bool { asked++; return false }
	t.Cleanup(func() { store.background = nil })
	query := make([]float32, 32)
	_, err := svc.VectorQueryNodesWithOptions(t.Context(), query, VectorQuerySpec{Property: "vec", Limit: 1, Exact: true}, nil)
	require.NoError(t, err)
	require.NoError(t, store.Add("more", append([]float32{1}, query[1:]...)))
	require.Zero(t, asked)
	query[0] = 1
	_, _, err = store.bestRows(t.Context(), query, 1, -1) // as in place of a graph that is being built
	require.NoError(t, err)
	require.Equal(t, 1, asked)
}

type panickingLog struct{ slog.Handler }

func (panickingLog) Handle(context.Context, slog.Record) error { panic("the logger") }

// A logger that panics leaves no lock behind, whichever line it is called for.
func TestALoggerThatPanicsLeavesNoLock(t *testing.T) {
	needsCodes(t)
	inMemory(t, no)
	base := filepath.Join(t.TempDir(), "vectors")
	store, err := NewVectorFileStore(base, 3)
	require.NoError(t, err)
	for i := range exactBlock {
		require.NoError(t, store.Add(fmt.Sprint(i), []float32{1, 0, 0}))
	}
	panics := func(work func()) {
		t.Helper()
		logTo(store)
		store.logSlot.Store(slog.New(panickingLog{slog.Default().Handler()}))
		require.PanicsWithValue(t, "the logger", work)
		require.True(t, store.mu.TryLock())
		store.mu.Unlock()
		require.True(t, store.checkpointMu.TryLock())
		store.checkpointMu.Unlock()
	}
	panics(func() { store.makeRowCodes(t.Context()) })
	require.NotNil(t, store.codes, "the file that was begun has its store")
	makeCodesNow(store)
	require.NoError(t, store.Save())
	writeCodes(t, store, 0, 33, []byte{123})
	panics(func() { _, _, _ = store.bestRows(t.Context(), []float32{1, 0, 0}, 1, .9) })
	require.NoError(t, store.Close())
	store, err = NewVectorFileStore(base, 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	panics(func() { _ = store.Load() })
}

// Rows are read into a buffer of their size, however small the file is.
func TestASmallFileNeedsASmallBuffer(t *testing.T) {
	inMemory(t, no)
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 33)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	var offsets []vfsCandidateOffset
	for i := range 384 {
		require.NoError(t, store.Add(fmt.Sprint(i), randomVector(rand.New(rand.NewSource(int64(i))), 33)))
		offsets = append(offsets, vfsCandidateOffset{ordinal: int64(i)})
	}
	require.NoError(t, store.lockQueryRead())
	defer store.mu.RUnlock()
	work, scratch, visited := newSearchBatch(t.Context()), &vfsScoreScratch{}, 0
	look := func(vfsCandidateOffset, []float32) { visited++ }
	require.NoError(t, store.readRowsLocked(&work, scratch, 33, nil, false, look, nil))
	require.Zero(t, cap(scratch.batch))
	require.NoError(t, store.readRowsLocked(&work, scratch, 33, offsets, false, look, nil))
	require.Equal(t, 384, visited)
	require.LessOrEqual(t, cap(scratch.batch), 384*33*4)
}

// The stored form of a code is the same on every machine, and has a name. Who changes the
// bytes has to give the form another name, or old files are read as what they are not.
func TestStoredFormOfARowCode(t *testing.T) {
	needsCodes(t)
	code := make(rowCode, rowCodeSize(6))
	code.encode([]float32{.6, 0, -.8, 0, 0, 0})
	residual := bytes.Clone(code[4:8])
	require.InDelta(t, .6-95*.8/127, math.Float32frombits(binary.LittleEndian.Uint32(residual)), 1e-6)
	clear(code[4:8]) // its last digits are those of the machine
	require.Equal(t, "codes 3: scale a069ce3b, error 00000000, coordinates 5f00810000000000",
		fmt.Sprintf("%s: scale %x, error %x, coordinates %x", "codes 3", []byte(code[:4]), []byte(code[4:8]), []byte(code[8:])))

	const dims = 6
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	for i := range exactBlock {
		require.NoError(t, store.Add(fmt.Sprint(i), []float32{.6, 0, -.8, 0, 0, 0}))
	}
	makeCodesNow(store)
	stored, err := os.ReadFile(store.vecPath + ".codes")
	require.NoError(t, err)
	require.Equal(t, "codes 3", string(stored[9:16]))
	block := stored[4096:]
	require.Len(t, block, 1024*16+4)
	require.Equal(t, []byte{95, 0, 0x81, 0, 0, 0, 0, 0}, block[1023*16+8:][:8])
	sum := crc32.Checksum(append(append(bytes.Clone(stored[64:80]), make([]byte, 8)...), block[:1024*16]...), crc32.MakeTable(crc32.Castagnoli))
	require.Equal(t, sum, binary.LittleEndian.Uint32(block[1024*16:]))
}

// A store of another key does not open the codes, and a plaintext store no sealed ones.
func TestRowCodesOfAnotherStore(t *testing.T) {
	needsCodes(t)
	const dims = 16
	random := rand.New(rand.NewSource(4))
	header, err := newVectorFileHeader(rowCodeSize(dims)/4, nil)
	require.NoError(t, err)
	for name, cipher := range appendFailureCiphers(t) {
		requireNoCodes := func(path string, dims int, link rowcodes.Content, cipher *storage.SearchCheckpointCipher) {
			t.Helper()
			codes, err := rowcodes.Open(path, (&VectorFileStore{dimensions: dims, metadataCipher: cipher}).rowCodesKind(), link)
			require.Nil(t, codes, name)
			require.Error(t, err, name)
		}
		if cipher == nil {
			continue
		}
		base := filepath.Join(t.TempDir(), "vectors")
		store, err := newVectorFileStore(base, dims, cipher)
		require.NoError(t, err)
		for i := range exactBlock {
			require.NoError(t, store.Add(fmt.Sprint(i), randomVector(random, dims)))
		}
		makeCodesNow(store)
		require.NoError(t, store.Save())
		meta, err := decodeVectorCheckpoint(base+".meta", cipher)
		require.NoError(t, err)
		link := meta.content()
		require.Equal(t, store.committed, link)
		require.NoError(t, store.Close())
		other := storage.NewSearchCheckpointCipher(encryptedCheckpointSource(t, name, 2), "db", "vector-metadata")
		requireNoCodes(base+".vec", dims, link, other)
		requireNoCodes(base+".vec", dims, rowcodes.ContentOf(meta.PayloadDigest, meta.DataSlots+exactBlock), cipher)
		requireNoCodes(base+".vec", dims, link, nil)
		requireNoCodes(base+".vec", dims, rowcodes.ContentOf("", meta.DataSlots), cipher)
		require.NoError(t, os.WriteFile(base+".vec.codes", header, 0o644))
		requireNoCodes(base+".vec", dims, link, cipher)
	}
}

// Every length and direction of a vector has a code that is stored as it was made.
func TestRowCodeBlocksKeepEveryNumber(t *testing.T) {
	needsCodes(t)
	const dims = 5
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	for i := range exactBlock {
		vec := make([]float32, dims) // some are zero, and have no bound
		if i%7 != 0 {
			vec[i%dims], vec[(i+1)%dims] = float32(i)-500, 1e-30
		}
		require.NoError(t, store.Add(fmt.Sprint(i), vector.Normalize(vec)))
	}
	makeCodesNow(store)
	requireCodesFit(t, store, [][]float32{{1, 0, 0, 0, 0}, {0, 0, 0, 0, 0}})
	require.EqualValues(t, exactBlock, codedRows(store))
}
