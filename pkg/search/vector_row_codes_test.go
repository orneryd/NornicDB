package search

import (
	"bytes"
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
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
	store.readBack = readBack{}
	if short {
		store.readBack.pause = math.MaxInt // nothing is read back
	}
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
					require.Equal(t, min(within, k+1), page.population, "short of memory %v, question %d, from %v, best %d", short, ask, least, k)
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

// propertyPopulation has the vectors of codePopulation at the property vec, and at
// another one in every sixth node.
func propertyPopulation(count, dims int) []*storage.Node {
	nodes := codePopulation(true, count, dims)
	for i, node := range nodes {
		name := "vec"
		if i%6 == 5 {
			name = "other"
		}
		node.Properties, node.NamedEmbeddings = map[string]any{name: node.NamedEmbeddings["vec"]}, nil
	}
	return nodes
}

// The next float32 is that of the library.
func TestAtLeast32(t *testing.T) {
	random := rand.New(rand.NewSource(17))
	for range 200_000 {
		x := math.Float64frombits(random.Uint64())
		if random.Intn(2) == 0 {
			x = random.NormFloat64()
		}
		want := float32(x)
		if float64(want) < x {
			want = math.Nextafter32(want, float32(math.Inf(1)))
		}
		if got := atLeast32(x); math.Float32bits(got) != math.Float32bits(want) && !math.IsNaN(x) {
			t.Fatalf("%v: %v, wanted %v", x, got, want)
		}
	}
	for _, x := range []float64{0, 1e-60, -1e-60, 1e60, -1e60, math.Inf(1), math.Inf(-1), 1} {
		require.GreaterOrEqual(t, float64(atLeast32(x)), x)
	}
}

// numbersOfAnyLength returns a vector whose length is anywhere float32 can hold it, or
// one that has no direction, or no number in some place.
func numbersOfAnyLength(random *rand.Rand, dims int) []float32 {
	vec := randomVector(random, dims)
	switch random.Intn(12) {
	case 0:
		clear(vec)
	case 1:
		vec[random.Intn(dims)] = float32(math.NaN())
	case 2:
		vec[random.Intn(dims)] = float32(math.Inf(1 - 2*random.Intn(2)))
	case 3: // one coordinate alone
		clear(vec)
		vec[random.Intn(dims)] = float32(math.Pow(10, random.Float64()*44-24))
	default:
		vec = scaled(vec, float32(math.Pow(10, random.Float64()*44-24)))
	}
	return vec
}

// No bound that decides whether a vector is looked at lies below its true score: not
// that of its copy, nor that of its code, whatever the lengths of query and vector.
func TestNoScoreLiesAboveItsBound(t *testing.T) {
	random := rand.New(rand.NewSource(8))
	compared := 0
	for range 60_000 {
		dims := []int{2, 3, 24, 300}[random.Intn(4)]
		query, vec := numbersOfAnyLength(random, dims), numbersOfAnyLength(random, dims)
		if random.Intn(4) == 0 { // almost the same direction
			vec = scaled(query, float32(math.Pow(10, random.Float64()*10-5)))
		}
		prepared := newCypherVectorQuery([]string{"cosine", "dot", "euclidean"}[random.Intn(3)], query)
		prepared.scale = VectorScoreScale(random.Intn(2))
		score := prepared.score(scoredVector(vec))
		if math.IsNaN(score) || math.IsInf(score, 0) {
			continue // no hit
		}
		compared++
		search := exactSearch[int]{prepared: prepared, normalized: vector.Normalize(query), lengths: prepared.rowBounds()}
		copied, length := vector.Normalize(vec), rowLength(vec)
		require.GreaterOrEqual(t, search.copyBound(copied, length), score, "copy: %s, query %v, vector %v", prepared.similarity, query, vec)
		code := make(rowCode, rowCodeSize(dims))
		code.encode(copied)
		lowest, highest := newCodedQuery(search.normalized).product(code, func(float64) bool { return true })
		require.GreaterOrEqual(t, prepared.rowBound(highest, length), score, "code: %s, query %v, vector %v", prepared.similarity, query, vec)
		if product := vector.DotProduct(search.normalized, copied); !math.IsNaN(product) {
			require.False(t, product < lowest || product > highest, "product %v outside %v to %v, query %v, vector %v", product, lowest, highest, query, vec)
		}
	}
	require.Greater(t, compared, 30_000)

	// The squares of this query leave float32: its normalized copy has length 2.15.
	query, vec := make([]float32, 16), make([]float32, 16)
	vec[0] = 1
	for d := 1; d < len(query); d++ {
		query[d], vec[d] = 2e-23, 0.0038
	}
	query[1] = 3e-23
	copied, code := vector.Normalize(vec), make(rowCode, rowCodeSize(16))
	code.encode(copied)
	require.Greater(t, vectorLength(vector.Normalize(query)), 2.0)
	_, highest := newCodedQuery(vector.Normalize(query)).product(code, func(float64) bool { return true })
	require.GreaterOrEqual(t, highest, vector.DotProduct(vector.Normalize(query), copied))
}

// The same questions as over the vectors in memory, with queries and vectors of any
// length.
func TestExactSearchOverCodesWithAnyLength(t *testing.T) {
	needRowCodes(t)
	const dims = 24
	random := rand.New(rand.NewSource(12))
	nodes := make([]*storage.Node, exactBlock+200)
	for i := range nodes {
		vec := numbersOfAnyLength(random, dims)
		for d, x := range vec { // the store keeps finite numbers only
			if x != x || math.IsInf(float64(x), 0) {
				vec[d] = 0
			}
		}
		nodes[i] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", i)), Labels: []string{"All"}, NamedEmbeddings: map[string][]float32{"vec": vec}}
	}
	svc, spy := newCodeService(t, dims, nodes)
	memory := ownVectorService(t, spy, dims)
	memory.FixVectorDimensions()
	require.NoError(t, memory.BuildIndexes(t.Context()))
	makeCodesBySearching(t, svc)
	hits := 0
	for ask := range 400 {
		query := numbersOfAnyLength(random, dims)
		spec := VectorQuerySpec{Property: "vec", Similarity: []string{"cosine", "dot", "euclidean"}[ask%3], ScoreScale: VectorScoreScale(random.Intn(2)), Exact: true, Limit: len(nodes)}
		every := answer(t, memory, codeQuestion{query, spec})
		if len(every) > 0 && ask%4 > 0 {
			at := every[random.Intn(len(every))].Score
			spec.MinScore = &at
		}
		if ask%5 == 0 {
			spec.Limit = 7
		}
		want := answer(t, memory, codeQuestion{query, spec})
		require.True(t, sameAnswer(want, answer(t, svc, codeQuestion{query, spec})), "question %d, %s, query %v", ask, spec.Similarity, query)
		hits += len(want)
	}
	require.Greater(t, hits, 10_000)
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
		coded, err := store.sweepRows(t.Context(), test.most, store.liveRows(), func(_ vfsCandidateOffset, row []float32, code rowCode) bool {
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

// Codes for vectors that come later are made without a word: a steady writer would fill the
// log.
func TestMakingRowCodesIsLoggedOnce(t *testing.T) {
	needRowCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, 2*exactBlock, 32))
	store := svc.vectorFileStore
	logged := &bytes.Buffer{}
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	makeCodesBySearching(t, svc)
	random := rand.New(rand.NewSource(3))
	for round := range 3 {
		before := codedRows(store)
		for i := range exactBlock + 10 {
			require.NoError(t, store.Add(nodeNamedVectorKey(fmt.Sprintf("later%d-%d", round, i), "vec"), randomVector(random, 32)))
		}
		makeCodesBySearching(t, svc)
		require.Greater(t, codedRows(store), before)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	require.Equal(t, 1, strings.Count(logged.String(), "made codes for"))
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

// When the codes cannot be completed, those that were made go too: they give the disk
// back, and searches read the vectors.
func TestRowCodesGoAfterAFailure(t *testing.T) {
	needRowCodes(t)
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, spy := newCodeService(t, 32, nodes[:exactBlock])
	store := svc.vectorFileStore
	makeCodesBySearching(t, svc)
	logged := &bytes.Buffer{}
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	// The same file, but it takes no more.
	full, err := os.Open(fmt.Sprintf("/proc/self/fd/%d", store.codes.file.Fd()))
	require.NoError(t, err)
	require.NoError(t, store.codes.file.File.Close())
	store.codes.file.File = full
	for _, node := range nodes[exactBlock:] {
		_, err := spy.CreateNode(t.Context(), node)
		require.NoError(t, err)
		require.NoError(t, svc.IndexNode(node))
	}
	memory := ownVectorService(t, spy, 32)
	memory.FixVectorDimensions()
	require.NoError(t, memory.BuildIndexes(t.Context()))
	for i, asked := range codeQuestions(t, memory, nodes, 2) {
		require.True(t, sameAnswer(answer(t, memory, asked), answer(t, svc, asked)), "question %d", i)
		require.Eventually(t, func() bool { return !store.makingCodes.Load() }, 10*time.Second, time.Millisecond)
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	require.Nil(t, store.codes)
	require.True(t, store.codesFailed)
	require.Equal(t, 1, strings.Count(logged.String(), "making codes"))
}

// A search over codes ends as soon after its cancellation as one over the vectors.
func TestSweepOverCodesEndsOnCancellation(t *testing.T) {
	needRowCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, 2*exactBlock, 32))
	makeCodesBySearching(t, svc)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	visited, overCodes := 0, 0
	_, err := svc.vectorFileStore.sweepRows(ctx, math.MaxInt, svc.vectorFileStore.liveRows(), func(_ vfsCandidateOffset, _ []float32, code rowCode) bool {
		if code != nil {
			overCodes++
		}
		if visited++; visited == 100 {
			cancel()
		}
		return false
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, visited, overCodes)
	require.Less(t, visited, 100+2*searchBatchSize)
}

// A query of another width has the product 0 with every row, and a row that the disk
// has cut off ends the search: both as before there were codes.
func TestFileCandidatesOfAnotherWidthOrACutFile(t *testing.T) {
	open := func() (*VectorFileStore, *FileStoreBruteForceCandidateGen) {
		store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 2)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close() })
		for i, vec := range [][]float32{{1, 0}, {0, 1}, {3, 4}} {
			require.NoError(t, store.Add(fmt.Sprint(i), vec))
		}
		return store, NewFileStoreBruteForceCandidateGen(store)
	}
	_, generator := open()
	page, err := generator.searchExactCandidates(t.Context(), []float32{1}, 10, -1)
	require.NoError(t, err)
	require.Equal(t, 3, page.population)
	for _, candidate := range page.candidates {
		require.Zero(t, candidate.Score)
	}
	page, err = generator.searchExactCandidates(t.Context(), []float32{1}, 10, .5)
	require.NoError(t, err)
	require.Zero(t, page.population)

	store, generator := open()
	require.NoError(t, os.Truncate(store.vecPath, store.rows.offset(3)-1))
	_, err = generator.searchExactCandidates(t.Context(), []float32{1, 0}, 10, -1)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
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
	require.False(t, store.anyAwayLocked(), "no mapping")
	store.rowKeys, store.rowDead = make([]vectorEntryID, 3*exactBlock), make([]bool, 3*exactBlock)
	store.queryReadMap = &vectorFileReadLease{data: make([]byte, store.rows.offset(3*exactBlock))}
	asked, missing := 0, -1
	store.pageInMemory = func([]byte, int) bool { asked++; return asked != missing }
	require.False(t, store.anyAwayLocked())
	require.Equal(t, 3*pagesAsked, asked)
	asked, missing = 0, pagesAsked+1
	every := func(int64) bool { return true }
	which := func(parts []filePart) (away []int64) {
		for _, part := range parts {
			if part.away {
				away = append(away, part.row)
			}
		}
		return away
	}
	file := store.partsLocked(every)
	require.Len(t, file.parts, 3)
	require.Equal(t, []int64{exactBlock}, which(file.parts))
	require.EqualValues(t, exactBlock, file.rows)
	require.Equal(t, 1, file.missing)
	// Pages that no pass reads are not asked for: the first part has no row in use, the
	// second one a single one.
	asked, missing = 0, 1
	file = store.partsLocked(func(ordinal int64) bool { return ordinal == 2*exactBlock-1 || ordinal >= 2*exactBlock })
	require.Equal(t, []int64{2*exactBlock - 1}, which(file.parts))
	require.EqualValues(t, -1, file.parts[0].row)
	require.Equal(t, 1, file.missing)
	require.Equal(t, 1+pagesAsked, asked)
	store = &VectorFileStore{dimensions: 1, rows: vectorRows{dimensions: 1}, pageInMemory: store.pageInMemory}
	store.rowKeys, store.rowDead = make([]vectorEntryID, 2_000_000), make([]bool, 2_000_000)
	store.queryReadMap = &vectorFileReadLease{data: make([]byte, store.rows.offset(2_000_000))}
	asked, missing = 0, -1
	require.False(t, store.anyAwayLocked())
	require.LessOrEqual(t, asked, mostParts*pagesAsked)
	file = store.partsLocked(every)
	require.LessOrEqual(t, len(file.parts), mostParts)
	require.GreaterOrEqual(t, file.rows*int64(len(file.parts)), int64(2_000_000))
}

// Lost parts of the file come back in a few passes when there is room, and each is read
// once. While memory is short one part is read now and then, ever more rarely, and when
// there is room again all come back. A part that never comes back does not keep the others.
// madeUpStore is a store of so many parts without a file, whose rows are in memory as this
// tells.
func madeUpStore(parts int, inMemory func(row int64) bool) *VectorFileStore {
	store := &VectorFileStore{dimensions: 4, rows: vectorRows{dimensions: 4}, rowKeys: make([]vectorEntryID, parts*exactBlock), rowDead: make([]bool, parts*exactBlock)}
	store.queryReadMap = &vectorFileReadLease{data: make([]byte, store.rows.offset(int64(parts)*exactBlock))}
	store.pageInMemory = func(_ []byte, at int) bool { return inMemory(int64((at - vecHeaderSize) / store.rows.stride())) }
	return store
}

func TestReadBackBringsBackWhatStays(t *testing.T) {
	lost := make([]bool, 60)
	lose := func(parts int) {
		clear(lost)
		for part := range parts {
			lost[part] = true
		}
	}
	count := func() (missing int) {
		for _, is := range lost {
			if is {
				missing++
			}
		}
		return missing
	}
	const rows = exactBlock
	store := madeUpStore(len(lost), func(row int64) bool { return !lost[row/rows] })
	r := &store.readBack
	every := func(int64) bool { return true }
	pass := func(stays func(part int) bool) (read int) {
		file, reading := store.beginPassLocked(every)
		if !reading {
			for part, is := range file.parts {
				require.Equal(t, lost[part], is.away)
				require.Equal(t, file.missing > 0 && (lost[part] || r.wait > 0), is.codes)
			}
			return 0
		}
		_, second := store.beginPassLocked(every)
		require.False(t, second, "one pass at a time")
		r.end(true)
		for part := range lost {
			if lost[part] && !file.parts[part].away {
				read++
				lost[part] = !stays(part)
			}
		}
		return read
	}
	all, none := func(int) bool { return true }, func(int) bool { return false }
	passes, read := 0, 0
	for lose(49); count() > 0; passes++ {
		read += pass(all)
	}
	require.Equal(t, 6, passes) // 1, 2, 4, 8, 16, 18
	require.Equal(t, 49, read)
	pass(all)
	require.Zero(t, r.wait)

	lose(30)
	read = 0
	for range 10_000 { // short of memory
		read += pass(none)
	}
	require.Less(t, read, 10_000/mostPassesBetween+40)
	require.Greater(t, read, 10_000/mostPassesBetween-10, "it has given up")
	for passes = 0; count() > 0; passes++ { // room again
		pass(all)
	}
	require.LessOrEqual(t, passes, mostPassesBetween+6)

	r.forget()
	lose(30)
	for passes = 0; count() > 1; passes++ { // the first one cannot be read back
		require.Less(t, passes, 20)
		pass(func(part int) bool { return part != 0 })
	}
	require.True(t, lost[0])

	// Memory is short: what is read back stays, but pushes out as much elsewhere.
	r.forget()
	lose(30)
	read = 0
	for range 1_000 {
		if n := pass(all); n > 0 {
			read += n
			for part := range lost {
				if n > 0 && !lost[part] && int64(part)*rows != r.from-rows {
					lost[part] = true
					n--
				}
			}
		}
	}
	require.Less(t, read, 1_000/mostPassesBetween+40)

	r.forget() // a pass that was broken off tells nothing
	lose(5)
	_, reading := store.beginPassLocked(every)
	require.True(t, reading)
	r.end(false)
	require.Zero(t, r.read)
	_, reading = store.beginPassLocked(every)
	require.True(t, reading)
}

// A search beside lost pages gives the same hits from codes and rows of the same file.
// memoryOfRows is a model of a memory with room for so many pieces of 128 rows: of the
// vectors one needs four times as much of it as its codes. What was used longest ago has to
// go first.
type memoryOfRows struct {
	room, used, read int
	last             map[int]*list.Element // the pieces, their codes as -1-piece
	order            list.List             // the one used last in front
}

const pieceOfRows = exactBlock / 8

func (m *memoryOfRows) size(piece int) int {
	if piece < 0 {
		return 1
	}
	return 4
}

func (m *memoryOfRows) use(piece int) {
	if at := m.last[piece]; at != nil {
		m.order.MoveToFront(at)
		return
	}
	m.last[piece] = m.order.PushFront(piece)
	m.read += m.size(piece)
	m.used += m.size(piece)
	for m.used > m.room {
		gone := m.order.Remove(m.order.Back()).(int)
		m.used -= m.size(gone)
		delete(m.last, gone)
	}
}

// turns are searches that come again and again: in each turn one of every kind, and of each
// kind another one every time. They tell the pieces that they read.
type turns [][]func(piece int) bool

func mixesOfSearches(parts int) map[string]turns {
	kind := func(many int, reads func(turn, piece int) bool) (all []func(piece int) bool) {
		for turn := range many {
			all = append(all, func(piece int) bool { return reads(turn, piece) })
		}
		return all
	}
	whole := kind(1, func(_, _ int) bool { return true })
	onePart := kind(parts, func(turn, piece int) bool { return piece/8 == turn })
	stripes := kind(8, func(turn, piece int) bool { return piece%8 == turn }) // a little of every part
	someStripes := kind(16, func(turn, piece int) bool { return piece%8 == turn%8 && piece/8%4 == turn%4 })
	halves := kind(2, func(turn, piece int) bool { return piece/8%2 == turn })
	halfStripes := kind(2, func(turn, piece int) bool { return piece%2 == turn })
	return map[string]turns{
		"the whole file":                     {whole},
		"the whole file and one part":        {whole, onePart},
		"the whole file and stripes":         {whole, stripes},
		"the whole file and the same stripe": {whole, stripes[:1]},
		"the whole file and some stripes":    {whole, someStripes},
		"the whole file and halves":          {whole, halves},
		"the whole file and all of these":    {whole, onePart, stripes, someStripes, halves},
		"one part after another":             {onePart},
		"stripes":                            {stripes},
		"the same stripe":                    {stripes[:1]},
		"halves of the parts":                {halves},
		"halves of each part":                {halfStripes},
		"all but the last part, always":      {kind(1, func(_, piece int) bool { return piece/8 < parts-1 })},
	}
}

// While memory stays short, searches do not read the file again and again, however much of
// it has room and whichever rows they go over: on average less than a fiftieth of it. When
// there is room again, all that they read is back after some searches over codes.
func TestLastingShortageReadsLittle(t *testing.T) {
	const settling, measured, soon = 3 * mostPassesBetween, 256, 4 * mostPassesBetween
	run := func(t *testing.T, parts, room int, kinds turns, dead int, pass func(memory *memoryOfRows, reads func(piece int) bool) (coded bool), memory *memoryOfRows) {
		whole := parts * 8 * 4
		memory.room = room
		for piece := range parts * 8 {
			memory.use(piece)
		}
		at := 0
		turn := func() (coded bool) {
			for _, kind := range kinds {
				coded = pass(memory, func(piece int) bool { return piece < parts*8-dead && kind[at%len(kind)](piece) }) || coded
			}
			at++
			return coded
		}
		for range settling { // the time between two attempts grows
			turn()
		}
		before := memory.read
		for range measured {
			turn()
		}
		share := float64(memory.read-before) / float64(measured*len(kinds)*whole)
		memory.room = 2 * whole
		back := func() bool {
			for _, kind := range kinds {
				for _, reads := range kind {
					for piece := range parts*8 - dead {
						if reads(piece) && memory.last[piece] == nil {
							return false
						}
					}
				}
			}
			return true
		}
		coded, all := 0, 0 // turns, only those count that went over codes
		for ; ; all++ {
			require.Less(t, coded, soon, "not back")
			require.Less(t, all, soon*parts, "not back")
			if turn() {
				coded++
			} else if back() {
				break
			}
		}
		t.Logf("%.4f of the file read for a search, back after %d turns over codes, %d in all", share, coded, all)
		require.Less(t, share, .02)
	}
	for _, parts := range []int{17, 129} {
		pieces := parts * 8
		for name, kinds := range mixesOfSearches(parts) {
			for _, room := range []int{pieces + 8, pieces * 2, pieces*4 - 64, pieces*4 - 8, pieces*4 - 1} {
				if parts > 100 && room != pieces+8 && room != pieces*4-8 {
					continue // the others are slow, and the same as with fewer parts
				}
				if parts > 100 && room != pieces+8 && name == "one part after another" {
					continue // almost all of these find their part in memory: it takes very many
				}
				for _, dead := range []int{0, 8} { // pieces at the end whose vectors were replaced
					if dead > 0 && name != "the whole file" {
						continue
					}
					t.Run(fmt.Sprintf("%d parts, %s, room for %d of %d, %d pieces dead", parts, name, room, pieces*4, dead), func(t *testing.T) {
						memory := &memoryOfRows{last: map[int]*list.Element{}}
						store := madeUpStore(parts, func(row int64) bool { return memory.last[int(row/pieceOfRows)] != nil })
						for row := (pieces - dead) * pieceOfRows; row < len(store.rowDead); row++ {
							store.rowDead[row] = true
							store.obsoleteCount++
						}
						run(t, parts, room, kinds, dead, func(memory *memoryOfRows, reads func(piece int) bool) (coded bool) {
							file, reading := store.beginPassLocked(func(row int64) bool { return reads(int(row / pieceOfRows)) })
							for piece := range pieces {
								if !reads(piece) {
									continue
								}
								if file.missing > 0 && file.parts[int64(piece)*pieceOfRows/file.rows].codes {
									memory.use(-1 - piece)
									coded = true
								} else {
									memory.use(piece)
								}
							}
							if reading {
								store.readBack.end(true)
							}
							return coded
						}, memory)
					})
				}
			}
		}
	}
	t.Run("the passes of a store", func(t *testing.T) { // the same through sweepRows
		needRowCodes(t)
		const parts = 16
		svc, _ := newCodeService(t, 4, codePopulation(true, parts*exactBlock, 4))
		store := svc.vectorFileStore
		makeCodesBySearching(t, svc)
		memory := &memoryOfRows{last: map[int]*list.Element{}}
		store.mu.Lock()
		store.pageInMemory = func(_ []byte, at int) bool {
			return memory.last[(at-vecHeaderSize)/(store.rows.stride()*pieceOfRows)] != nil
		}
		store.mu.Unlock()
		store.readBack.forget()
		run(t, parts, parts*8*2, mixesOfSearches(parts)["the whole file and stripes"], 0, func(memory *memoryOfRows, reads func(piece int) bool) (coded bool) {
			rows, last := store.liveRows(), -1
			for row := range rows.rows {
				rows.rows[row] = rows.rows[row] && reads(row/pieceOfRows)
			}
			_, err := store.sweepRows(t.Context(), 1, rows, func(entry vfsCandidateOffset, row []float32, _ rowCode) bool {
				if piece := int(entry.ordinal / pieceOfRows); piece != last {
					last = piece
					if row == nil {
						piece, coded = -1-piece, true
					}
					memory.use(piece)
				}
				return false
			})
			require.NoError(t, err)
			return coded
		}, memory)
	})
}

// A search whose rows are all in memory, some of every part, does not end the shortage: the
// rest of every part is missing.
func TestRowsOfEveryPartAreNotTheFile(t *testing.T) {
	needRowCodes(t)
	const parts = 4
	svc, _ := newCodeService(t, 4, codePopulation(true, parts*exactBlock, 4))
	store := svc.vectorFileStore
	makeCodesBySearching(t, svc)
	store.mu.Lock()
	store.pageInMemory = func(_ []byte, at int) bool {
		return (at-vecHeaderSize)/store.rows.stride()%exactBlock < pieceOfRows
	}
	store.mu.Unlock()
	store.readBack.forget()
	every, some := store.liveRows(), store.liveRows()
	for row := range some.rows {
		some.rows[row] = some.rows[row] && row%exactBlock < pieceOfRows
	}
	pass := func(rows *rowSelection) {
		_, err := store.sweepRows(t.Context(), 1, rows, func(vfsCandidateOffset, []float32, rowCode) bool { return false })
		require.NoError(t, err)
	}
	for range 3 * mostPassesBetween {
		pass(every)
	}
	require.Equal(t, mostPassesBetween, store.readBack.wait)
	for range 3 * mostPassesBetween {
		pass(some)
	}
	require.Equal(t, mostPassesBetween, store.readBack.wait)
}

// What decides whether memory is short cannot be given the rows of a search: neither a
// selection of rows, nor what a pass has found among its rows, nor a function over rows.
func TestShortageKnowsNoSelection(t *testing.T) {
	allowed := []reflect.Type{reflect.TypeFor[bool](), reflect.TypeFor[int64](), reflect.TypeFor[wholeFile](), reflect.TypeFor[fileSample]()}
	only := func(function any) {
		is := reflect.TypeOf(function)
		for i := 1; i < is.NumIn(); i++ { // the first one is the receiver
			require.Contains(t, allowed, is.In(i), is)
		}
	}
	only((*readBack).next)
	only((*readBack).began)
	only((*readBack).end)
	only((*readBack).forget)
	only(wholeFile.sample)
	only(wholeFile.again)
	only(fileSample.against)
	for _, holds := range []struct {
		is     reflect.Type
		fields []string
	}{
		{reflect.TypeFor[readBack](), []string{"mu", "reading", "before", "read", "most", "from", "wait", "pause"}},
		{reflect.TypeFor[wholeFile](), []string{"store"}},
		{reflect.TypeFor[fileSample](), []string{"rows", "in", "of"}},
	} {
		var fields []string
		for i := range holds.is.NumField() {
			fields = append(fields, holds.is.Field(i).Name)
		}
		require.Equal(t, holds.fields, fields)
	}
}

func TestSearchOverPartsOfBothKindsAnswersTheSame(t *testing.T) {
	needRowCodes(t)
	nodes := codePopulation(true, 6*exactBlock, 32)
	svc, _ := newCodeService(t, 32, nodes)
	store := svc.vectorFileStore
	questions := codeQuestions(t, svc, nodes, 1)
	want := answer(t, svc, questions[0])
	makeCodesBySearching(t, svc)
	random := rand.New(rand.NewSource(9))
	for range 40 {
		lost, size := map[int]bool{}, 0
		for part := range 6 {
			lost[part] = random.Intn(2) == 0
		}
		store.mu.Lock()
		size = int(store.rows.offset(6 * exactBlock))
		store.pageInMemory = func(_ []byte, at int) bool { return !lost[min(5, at*6/size)] }
		store.mu.Unlock()
		require.True(t, sameAnswer(want, answer(t, svc, questions[0])), "lost %v", lost)
	}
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

// The candidates from the file are those of the instant at which the pass over the rows
// begins, whatever is written during the search and
// however often: vectors that get better, worse, or are removed. After a compaction they
// begin again.
func TestSearchOverTheFileIsOfOneInstant(t *testing.T) {
	needRowCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	const dims = 64
	svc, _ := newCodeService(t, dims, propertyPopulation(2*exactBlock, dims))
	store := svc.vectorFileStore
	makeCodesBySearching(t, svc)
	random := rand.New(rand.NewSource(13))
	t.Cleanup(func() { exactSearchHook = nil })
	state := func(query []float32) (all []VectorQueryHit) {
		for key := range store.idToOrdinal {
			entry, ok := decodeVectorEntryKey(key)
			require.True(t, ok)
			score, ok := svc.scoreVectorIDDot(query, key)
			require.True(t, ok)
			all = append(all, VectorQueryHit{ID: entry.NodeID, Score: score})
		}
		slices.SortFunc(all, func(a, b VectorQueryHit) int {
			return cmp.Or(cmp.Compare(b.Score, a.Score), cmp.Compare(a.ID, b.ID))
		})
		return all
	}
	for round := range 80 {
		query, k, compact := vector.Normalize(randomVector(random, dims)), []int{1, 5, 40, 3000}[round%4], round >= 64
		asked := vector.Normalize(query) // as the search does, also for a query of length 1
		before := state(asked)
		writes, writing, compactions := 0, false, 0
		exactSearchHook = func(string) {
			if writing || writes >= 6 {
				return
			}
			writing = true
			now := state(asked)
			for _, place := range []int{len(now) - 1 - writes, 0, 1, min(k, len(now)-1)} {
				name := "vec"
				key := nodePropertyVectorKey(now[place].ID, name)
				if !store.Has(key) {
					key = nodePropertyVectorKey(now[place].ID, "other")
				}
				if place > 1 { // the last and the first one not to be given out become the best
					require.NoError(t, store.Add(key, query))
				} else if round%3 == 0 {
					store.Remove(key)
				} else {
					require.NoError(t, store.Add(key, randomVector(random, dims)))
				}
			}
			if writes++; compact && writes == 2 {
				compacted, err := store.CompactIfNeeded()
				require.NoError(t, err)
				require.True(t, compacted)
				compactions++
			}
			writing = false
		}
		var got []VectorQueryHit
		page, err := NewFileStoreBruteForceCandidateGen(store).searchExactCandidates(t.Context(), query, k, -1)
		require.NoError(t, err)
		if !compact {
			require.Equal(t, min(len(before), k+1), page.population, "round %d", round)
		}
		for _, candidate := range page.candidates {
			id, _ := vectorEntryOwner(candidate.ID)
			got = append(got, VectorQueryHit{ID: id, Score: clampCosine(candidate.Score)})
		}
		exactSearchHook = nil
		require.NotZero(t, writes)
		if !compact {
			require.True(t, sameAnswer(before[:min(k, len(before))], got), "round %d, best %d", round, k)
		} else {
			// The search began again after the compaction, over the vectors that there were then:
			// each write before that has removed two at most.
			require.Equal(t, 1, compactions, "round %d", round)
			if k <= 40 {
				require.Len(t, got, k, "round %d", round)
			} else {
				require.LessOrEqual(t, len(got), len(before), "round %d", round)
				require.GreaterOrEqual(t, len(got), len(before)-2*writes, "round %d", round)
			}
			seen := map[string]bool{}
			for i, hit := range got {
				require.True(t, i == 0 || hit.Score <= got[i-1].Score, "round %d, place %d", round, i)
				seen[hit.ID] = true
			}
			require.Len(t, seen, len(got), "round %d: each node has one vector", round)
		}
		// Those that were removed come back for the next round.
		for id, vectors := range svc.nodePropVector {
			for _, key := range vectors {
				if !store.Has(key) {
					require.NotEmpty(t, id)
					require.NoError(t, store.Add(key, randomVector(random, dims)))
				}
			}
		}
	}
}
