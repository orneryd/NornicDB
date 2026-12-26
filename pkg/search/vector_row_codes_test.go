package search

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func needRowCodes(t testing.TB) {
	t.Helper()
	if !vectorFileMappingSupported || vectorPageInMemory == nil {
		t.Skip("codes are made only where the system tells what is in memory")
	}
}

// shortOfMemory makes the store believe that its vectors do not stay in memory, or
// that they do.
func shortOfMemory(store *VectorFileStore, short bool) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.pageInMemory = func([]byte, int) bool { return !short }
}

func codedRows(store *VectorFileStore) int64 {
	store.mu.RLock()
	defer store.mu.RUnlock()
	if store.codes == nil {
		return 0
	}
	return store.codes.made.Load()
}

// makeCodesBySearching asks questions until every whole block of rows has its codes.
func makeCodesBySearching(t testing.TB, svc *Service) {
	t.Helper()
	store := svc.vectorFileStore
	shortOfMemory(store, true)
	query := make([]float32, store.GetDimensions())
	query[0] = 1
	require.Eventually(t, func() bool {
		_, err := svc.VectorQueryNodesWithOptions(t.Context(), query, VectorQuerySpec{Property: "vec", Limit: 1, Exact: true}, nil)
		require.NoError(t, err)
		_, rows, _ := store.stateVersion()
		return codedRows(store) == rows/exactBlock*exactBlock && !store.makingCodes.Load()
	}, time.Minute, 5*time.Millisecond)
	require.NotZero(t, codedRows(store))
}

// codePopulation has vectors as embeddings are, around topics, or without any
// structure; some are repeated, a third is not of length 1, some are zero, and in
// some one coordinate is so large that the int8 code loses all others.
func codePopulation(structured bool, count, dims int) []*storage.Node {
	topics := make([][]float32, 40)
	random := rand.New(rand.NewSource(7))
	noise := func(vec []float32, by float64) {
		for d := range vec {
			vec[d] += float32(random.NormFloat64() * by)
		}
	}
	for i := range topics {
		topics[i] = make([]float32, dims)
		noise(topics[i], 1)
	}
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		vec := make([]float32, dims)
		switch {
		case i%50 == 7:
			for d := range vec {
				vec[d] = float32((.1 + .0008*float64(i%60)) / math.Sqrt(float64(dims)))
			}
			vec[i%dims] = .985
		case i%10 == 9:
			copy(vec, nodes[i-1].NamedEmbeddings["vec"])
		case i%997 == 5:
		default:
			if structured {
				a, b, x, y := topics[random.Intn(40)], topics[random.Intn(40)], random.Float32(), random.Float32()*.6
				for d := range vec {
					vec[d] = .5*topics[0][d] + x*a[d] + y*b[d]
				}
			}
			noise(vec, .45)
			vector.NormalizeInPlace(vec)
			if i%3 == 1 {
				vec = scaled(vec, []float32{.01, 3, 250}[i/3%3])
			}
		}
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"All"}, NamedEmbeddings: map[string][]float32{"vec": vec}}
		if i%4 == 0 {
			nodes[i].Labels = append(nodes[i].Labels, "Fourth")
		}
	}
	return nodes
}

type codeQuestion struct {
	query []float32
	spec  VectorQuerySpec
}

// codeQuestions asks for every similarity and scale, with and without a label, with
// thresholds that lie on a score and just above one, and for the best few.
func codeQuestions(t testing.TB, svc *Service, nodes []*storage.Node, asks int) (questions []codeQuestion) {
	random := rand.New(rand.NewSource(9))
	for ask := range asks {
		query := slices.Clone(nodes[random.Intn(len(nodes))].NamedEmbeddings["vec"])
		for d := range query {
			switch {
			case ask%7 == 3 || vectorLength(query) == 0:
				query[d] = 1 // it meets just what some codes have lost
			case ask%2 == 0:
				query[d] += float32(random.NormFloat64() * .3 / math.Sqrt(float64(len(query))))
			}
		}
		for _, similarity := range []string{"cosine", "dot", "euclidean"} {
			spec := VectorQuerySpec{Property: "vec", Similarity: similarity, ScoreScale: VectorScoreScale(ask / 2 % 2), Exact: true, Limit: len(nodes), Label: []string{"", "Fourth"}[ask/4%2]}
			every, err := svc.VectorQueryNodesWithOptions(t.Context(), query, spec, nil)
			require.NoError(t, err)
			require.NotEmpty(t, every)
			for _, share := range []int{1000, 100, 10, 2} {
				at := every[len(every)/share].Score
				above := math.Nextafter(at, math.Inf(1))
				one, two := spec, spec
				one.MinScore, two.MinScore = &at, &above
				questions = append(questions, codeQuestion{query, one}, codeQuestion{query, two})
			}
			ten := spec
			ten.Limit, ten.Offset = 10, ask%3
			questions = append(questions, codeQuestion{query, ten}, codeQuestion{query, spec})
		}
	}
	return questions
}

func answer(t testing.TB, svc *Service, asked codeQuestion) []VectorQueryHit {
	t.Helper()
	hits, err := svc.VectorQueryNodesWithOptions(t.Context(), asked.query, asked.spec, nil)
	require.NoError(t, err)
	return hits
}

func sameAnswer(want, got []VectorQueryHit) bool {
	return slices.EqualFunc(want, got, func(a, b VectorQueryHit) bool {
		return a.ID == b.ID && math.Float64bits(a.Score) == math.Float64bits(b.Score)
	})
}

func newCodeService(t *testing.T, dims int, nodes []*storage.Node) (*Service, *indexedVectorReadSpy) {
	t.Helper()
	return newCodeServiceOver(t, storage.NewNamespacedEngine(
		fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "exact"), dims, nodes)
}

func newCodeServiceOver(t *testing.T, engine storage.Engine, dims int, nodes []*storage.Node) (*Service, *indexedVectorReadSpy) {
	t.Helper()
	spy := &indexedVectorReadSpy{Engine: engine}
	dir := t.TempDir()
	svc := ownVectorService(t, spy, dims)
	svc.FixVectorDimensions()
	svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
	svc.SetPersistenceEnabled(true)
	for _, node := range nodes {
		_, err := spy.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NotNil(t, svc.vectorFileStore)
	return svc, spy
}

// An exact search over codes gives the answer of one over the vectors, to the last
// bit, and reads the same stored nodes. As a control, codes that hide their errors
// lose hits.
func TestExactSearchOverCodesAnswersTheSame(t *testing.T) {
	needRowCodes(t)
	for _, structured := range []bool{true, false} {
		t.Run(fmt.Sprintf("structured=%v", structured), func(t *testing.T) {
			t.Parallel()
			nodes := codePopulation(structured, 2*exactBlock+300, 512)
			svc, spy := newCodeService(t, 512, nodes)
			store := svc.vectorFileStore
			questions := codeQuestions(t, svc, nodes, 14)
			var want [][]VectorQueryHit
			var reads []int
			for _, asked := range questions {
				spy.reset()
				want = append(want, answer(t, svc, asked))
				point, _ := spy.reads()
				reads = append(reads, len(point))
			}
			require.Zero(t, codedRows(store), "codes although the vectors are in memory")

			makeCodesBySearching(t, svc)
			hits := 0
			for i, asked := range questions {
				spy.reset()
				require.True(t, sameAnswer(want[i], answer(t, svc, asked)), "question %d", i)
				point, _ := spy.reads()
				require.LessOrEqual(t, len(point), reads[i], "question %d reads more nodes", i)
				hits += len(want[i])
			}
			t.Logf("%d questions, %d hits", len(questions), hits)

			code := make([]byte, 4)
			for row := range codedRows(store) {
				_, err := store.codes.file.WriteAt(code, store.codes.view.rows.offset(row)+4)
				require.NoError(t, err)
			}
			lost := 0
			for i, asked := range questions {
				if !sameAnswer(want[i], answer(t, svc, asked)) {
					lost++
				}
			}
			require.NotZero(t, lost, "the errors of the codes make no difference: the test proves nothing")
		})
	}
}

// The candidates that a pass over the file gives an indexed search, while there is no
// graph, are the best vectors with their exact products, and their number is right.
func TestFileCandidatesOverCodesAreTheSame(t *testing.T) {
	needRowCodes(t)
	const dims = 256
	nodes := codePopulation(true, 2*exactBlock+300, dims)
	svc, _ := newCodeService(t, dims, nodes)
	store := svc.vectorFileStore
	generator := NewFileStoreBruteForceCandidateGen(store)
	random := rand.New(rand.NewSource(4))
	for _, short := range []bool{false, true} {
		if short {
			makeCodesBySearching(t, svc)
		}
		for ask := range 12 {
			query := randomVector(random, dims)
			if ask%2 == 0 {
				query = vector.Normalize(nodes[3*random.Intn(600)].NamedEmbeddings["vec"])
			}
			asked := vector.Normalize(query) // as the search does, also for a query of length 1
			var products []float64
			for id := range store.idToOrdinal {
				vec, ok := store.GetVector(id)
				require.True(t, ok)
				products = append(products, vector.DotProduct(asked, vec))
			}
			slices.SortFunc(products, func(a, b float64) int { return cmp.Compare(b, a) })
			for _, least := range []float64{-1, products[1000], products[20], products[0], math.Nextafter(products[0], 2)} {
				within := 0
				for within < len(products) && products[within] >= least {
					within++
				}
				for _, k := range []int{1, 10, 500, len(products) + 5} {
					page, err := generator.searchExactCandidates(t.Context(), query, k, least)
					require.NoError(t, err)
					require.Equal(t, within, page.population, "short of memory %v, question %d, from %v, best %d", short, ask, least, k)
					require.Len(t, page.candidates, min(k, within))
					for i, candidate := range page.candidates {
						require.Equal(t, products[i], candidate.Score)
						vec, _ := store.GetVector(candidate.ID)
						require.Equal(t, candidate.Score, vector.DotProduct(asked, vec))
					}
				}
			}
		}
	}
}

// Codes are made only when the vectors do not stay in memory. Nobody waits for them,
// vectors written since are found, and nothing of them is left on the disk.
func TestRowCodesFollowTheRows(t *testing.T) {
	needRowCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	nodes := codePopulation(true, 3*exactBlock, 64)
	svc, spy := newCodeService(t, 64, nodes[:2*exactBlock])
	store := svc.vectorFileStore
	files := func() (names []string) {
		require.NoError(t, filepath.WalkDir(filepath.Dir(store.vecPath), func(path string, _ os.DirEntry, err error) error {
			names = append(names, filepath.Base(path))
			return err
		}))
		return names
	}
	saved := files()
	check := func() {
		t.Helper()
		memory := ownVectorService(t, spy, 64)
		memory.FixVectorDimensions()
		require.NoError(t, memory.BuildIndexes(t.Context()))
		for i, asked := range codeQuestions(t, memory, nodes, 5) {
			require.True(t, sameAnswer(answer(t, memory, asked), answer(t, svc, asked)), "question %d", i)
		}
	}
	write := func(node *storage.Node, create bool) {
		t.Helper()
		var err error
		if create {
			_, err = spy.CreateNode(t.Context(), node)
		} else {
			err = spy.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node})
		}
		require.NoError(t, err)
		require.NoError(t, svc.IndexNode(node))
	}

	makeCodesBySearching(t, svc)
	require.Equal(t, int64(2*exactBlock), codedRows(store))
	require.Equal(t, saved, files())
	check()

	for i, node := range nodes[2*exactBlock:] { // a new vector, an old node with it, and one that goes
		write(node, true)
		if i%3 == 0 {
			changed := *nodes[i]
			changed.NamedEmbeddings = map[string][]float32{"vec": nodes[len(nodes)-1-i].NamedEmbeddings["vec"]}
			write(&changed, false)
		}
		if i%5 == 1 {
			require.NoError(t, spy.DeleteNode(t.Context(), nodes[i].ID))
			require.NoError(t, svc.RemoveNode(nodes[i].ID))
		}
	}
	shortOfMemory(store, false)
	check()
	shortOfMemory(store, true)
	check()
	makeCodesBySearching(t, svc)
	require.Equal(t, int64(3*exactBlock), codedRows(store))
	check()

	compacted, err := store.CompactIfNeeded()
	require.NoError(t, err)
	require.True(t, compacted)
	require.Zero(t, codedRows(store), "codes of rows that have other numbers now")
	check()
	makeCodesBySearching(t, svc)
	check()
	require.Equal(t, saved, files())
}

// Questions beside writes: a node that nobody touches is never missing, and once the
// writes are over the answer is that of the vectors in memory.
func TestExactSearchOverCodesBesideWrites(t *testing.T) {
	needRowCodes(t)
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, spy := newCodeService(t, 32, nodes)
	shortOfMemory(svc.vectorFileStore, true)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() {
		random, err := rand.New(rand.NewSource(3)), error(nil)
		for i := 0; ctx.Err() == nil && err == nil; i++ {
			at := 1 + 2*random.Intn(len(nodes)/2) // the odd ones
			changed := *nodes[at]
			changed.NamedEmbeddings = map[string][]float32{"vec": nodes[random.Intn(len(nodes))].NamedEmbeddings["vec"]}
			if err = spy.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: &changed}); err == nil {
				err = svc.IndexNode(&changed)
			}
			if i%200 == 199 && err == nil {
				_, err = svc.vectorFileStore.CompactIfNeeded()
			}
		}
		ended <- err
	}()
	questions := codeQuestions(t, svc, nodes, 4)
	still := func(hits []VectorQueryHit) (out []VectorQueryHit) {
		for _, hit := range hits {
			if (hit.ID[len(hit.ID)-1]-'0')%2 == 0 {
				out = append(out, hit)
			}
		}
		return out
	}
	var want [][]VectorQueryHit
	for i := range questions {
		questions[i].spec.Limit = len(nodes)
		questions[i].spec.Offset = 0
		want = append(want, still(answer(t, svc, questions[i])))
	}
	deadline := time.Now().Add(3 * time.Second)
	for round := 0; round == 0 || time.Now().Before(deadline); round++ {
		for i, asked := range questions {
			require.True(t, sameAnswer(want[i], still(answer(t, svc, asked))), "round %d, question %d", round, i)
		}
	}
	stop()
	require.NoError(t, <-ended)
	require.NotZero(t, codedRows(svc.vectorFileStore))
	memory := ownVectorService(t, spy, 32)
	memory.FixVectorDimensions()
	require.NoError(t, memory.BuildIndexes(t.Context()))
	for i, asked := range questions {
		require.True(t, sameAnswer(answer(t, memory, asked), answer(t, svc, asked)), "question %d", i)
	}
}

// In an encrypted store the codes are sealed, and a search opens the codes and the
// vectors that can be hits, not all vectors.
func TestRowCodesOfAnEncryptedStore(t *testing.T) {
	needRowCodes(t)
	const count, dims = 2 * exactBlock, 32
	random := rand.New(rand.NewSource(5))
	marked := randomVector(random, dims)
	nodes := make([]*storage.Node, count)
	for i := range nodes {
		vec := marked
		if i > 20 {
			vec = randomVector(random, dims)
		}
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"Doc"}, NamedEmbeddings: map[string][]float32{"vec": vec}}
	}
	svc, _ := newCodeServiceOver(t, encryptedCheckpointSource(t, storage.BadgerEncryptionAES256, 1), dims, nodes)
	require.True(t, svc.vectorFileStore.opensRows())
	least := .999
	asked := codeQuestion{marked, VectorQuerySpec{Property: "vec", Limit: count, Exact: true, MinScore: &least}}
	want := answer(t, svc, asked)
	require.Len(t, want, 21)
	makeCodesBySearching(t, svc)
	store := svc.vectorFileStore
	plain := make(rowCode, rowCodeSize(dims))
	plain.encode(vector.Normalize(marked))
	stored := make([]byte, store.codes.view.rows.stride())
	_, err := store.codes.file.ReadAt(stored, store.codes.view.rows.offset(0))
	require.NoError(t, err)
	require.NotContains(t, string(stored), string(plain.numbers(dims)))
	var opened atomic.Int64
	vectorRowOpenHook = func() { opened.Add(1) }
	defer func() { vectorRowOpenHook = nil }()
	require.True(t, sameAnswer(want, answer(t, svc, asked)))
	require.LessOrEqual(t, opened.Load(), int64(count+2*21))
}

func randomVector(random *rand.Rand, dims int) []float32 {
	vec := make([]float32, dims)
	for d := range vec {
		vec[d] = float32(random.NormFloat64())
	}
	return vector.Normalize(vec)
}

// Where most rows are needed the pass reads them and not their codes, and a search for
// the best few reads no more than those.
func TestSweepReadsRowsWhereManyAreNeeded(t *testing.T) {
	needRowCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, 4*exactBlock, 32))
	store := svc.vectorFileStore
	makeCodesBySearching(t, svc)
	for _, test := range []struct {
		name               string
		most, needed, rows int
	}{
		{"few needed", math.MaxInt, 10, 0},
		{"most needed", math.MaxInt, 2, 3 * exactBlock},
		{"most possible, the best few wanted", 10, 1, 0},
	} {
		seen, rows := 0, 0
		_, coded, err := store.sweepRows(t.Context(), test.most, func(_ vfsCandidateOffset, row []float32, code rowCode) bool {
			if seen++; row != nil {
				rows++
				require.Nil(t, code)
			}
			return seen%test.needed == 0
		})
		require.NoError(t, err)
		require.True(t, coded, test.name)
		require.Equal(t, 4*exactBlock, seen, test.name)
		require.Equal(t, test.rows, rows, test.name)
	}
}

// When the codes cannot be made, searches go on over the vectors, and that is logged
// once. A store that is closed meanwhile ends the work.
func TestRowCodesThatCannotBeMade(t *testing.T) {
	needRowCodes(t)
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, _ := newCodeService(t, 32, nodes)
	store := svc.vectorFileStore
	logged := &bytes.Buffer{}
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	questions := codeQuestions(t, svc, nodes, 1)
	want := answer(t, svc, questions[0])
	real := store.mapFile
	store.mapFile = func(file *os.File, size int) ([]byte, func() error, error) {
		if file != store.file.File {
			return nil, nil, errors.New("no space left on device")
		}
		return real(file, size)
	}
	shortOfMemory(store, true)
	for range 5 {
		require.True(t, sameAnswer(want, answer(t, svc, questions[0])))
		require.Eventually(t, func() bool { return !store.makingCodes.Load() }, 10*time.Second, time.Millisecond)
	}
	require.Zero(t, codedRows(store))
	require.Equal(t, 1, strings.Count(logged.String(), "no space left on device"))

	store.mapFile = real
	store.mu.Lock()
	require.NoError(t, store.dropRowCodesLocked())
	store.mu.Unlock()
	answer(t, svc, questions[0])
	require.NoError(t, svc.Close())
	require.False(t, store.makingCodes.Load(), "the service ended before the work on its codes")
	require.Nil(t, store.codes)
}

// Codes are made when memory is short: from the second block on that takes no more.
func TestMakingRowCodesReusesItsBuffers(t *testing.T) {
	const dims = 64
	rows, codeRows := vectorRows{dimensions: dims}, vectorRows{dimensions: rowCodeSize(dims)}
	file := make([]byte, vecHeaderSize)
	random := rand.New(rand.NewSource(2))
	var want []byte
	for range 2 * exactBlock {
		vec, code := randomVector(random, dims), make(rowCode, codeRows.dimensions)
		file = encodeVectorRow(file, vec)
		code.encode(vec)
		want = encodeVectorRow(want, code)
	}
	portions := codePortions{reader: bytes.NewReader(file), rows: rows, codeRows: codeRows}
	for block := range int64(2) {
		got, err := portions.of(block * exactBlock)
		require.NoError(t, err)
		require.Equal(t, want[len(want)/2*int(block):][:len(want)/2], got)
	}
	require.Zero(t, testing.AllocsPerRun(5, func() { _, _ = portions.of(exactBlock) }))
	_, err := portions.of(2 * exactBlock)
	require.ErrorIs(t, err, io.EOF)
}

// One store at a time makes its codes.
func TestRowCodesAreMadeByOneStoreAtATime(t *testing.T) {
	needRowCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, exactBlock, 32))
	store := svc.vectorFileStore
	rowCodeTurn <- struct{}{}
	shortOfMemory(store, true)
	query := make([]float32, 32)
	query[0] = 1
	for range 3 {
		answer(t, svc, codeQuestion{query, VectorQuerySpec{Property: "vec", Limit: 1, Exact: true}})
	}
	require.True(t, store.makingCodes.Load())
	require.Zero(t, codedRows(store))
	<-rowCodeTurn
	require.Eventually(t, func() bool { return codedRows(store) == exactBlock }, 10*time.Second, time.Millisecond)
}

// The question whether the vectors are in memory takes a bounded number of calls, and
// one missing page answers it.
func TestRowsInMemoryAsksFewPages(t *testing.T) {
	store := &VectorFileStore{dimensions: 2048, rows: vectorRows{dimensions: 2048}}
	require.True(t, store.rowsInMemoryLocked(), "no mapping")
	store.queryReadMap = &vectorFileReadLease{data: make([]byte, 3*exactBlock*store.rows.stride())}
	asked, missing := 0, -1
	store.pageInMemory = func([]byte, int) bool { asked++; return asked != missing }
	require.True(t, store.rowsInMemoryLocked())
	require.Equal(t, 3, asked)
	asked, missing = 0, 2
	require.False(t, store.rowsInMemoryLocked())
	store = &VectorFileStore{dimensions: 1, rows: vectorRows{dimensions: 1}, pageInMemory: store.pageInMemory}
	store.queryReadMap = &vectorFileReadLease{data: make([]byte, 40<<20)}
	asked, missing = 0, -1
	require.True(t, store.rowsInMemoryLocked())
	require.LessOrEqual(t, asked, rowPagesAsked+1)
}

// The system is asked, not guessed at.
func TestVectorPageInMemory(t *testing.T) {
	needRowCodes(t)
	file, err := security.CreateRootedFile(filepath.Join(t.TempDir(), "pages"), 0o600)
	require.NoError(t, err)
	defer file.Close()
	require.NoError(t, file.Truncate(1<<20))
	data, unmap, err := mapVectorFileReadOnly(file.File, 1<<20)
	require.NoError(t, err)
	defer unmap()
	require.False(t, vectorPageInMemory(data, 700_000), "nobody has read this page")
	require.Zero(t, data[700_000])
	require.True(t, vectorPageInMemory(data, 700_000))
}

// The bound of a code is never below the dot product, nor far above it.
func TestCodedQueryCoversTheDotProduct(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	for _, dims := range []int{2, 3, 768, 2048} {
		for range 200 {
			query, vec := randomVector(random, dims), randomVector(random, dims)
			if random.Intn(2) == 0 {
				vec[random.Intn(dims)] += 5
				vec = vector.Normalize(vec)
			}
			coded, code := newCodedQuery(query), make(rowCode, rowCodeSize(dims))
			code.encode(vec)
			exact := float64(vector.DotProductSIMD(query, vec))
			first, off, sum := coded.look(0, 0, code)
			require.InDelta(t, exact, first, off)
			second, closer, _ := coded.look(1, sum, code)
			require.InDelta(t, exact, second, closer)
			require.LessOrEqual(t, closer, off)
			require.Less(t, closer, 1.1*float64(code[1])+2*exactScoreSlack(dims))
		}
	}
	code := make(rowCode, rowCodeSize(3))
	code.encode([]float32{0, 0, 0})
	_, off, _ := newCodedQuery([]float32{1, 0, 0}).look(0, 0, code)
	require.True(t, math.IsInf(off, 1), "a vector without length 1 has a bound")
}
