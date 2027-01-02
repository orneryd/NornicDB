package search

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/rowcodes"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// withCodes lets the store make its codes, or keeps it from that. A fixture begins without,
// so that a test can ask the vectors themselves first.
func withCodes(svc *Service, make bool) {
	store := svc.vectorFileStore
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.background = nil; make {
		store.background = func(work func(context.Context)) bool {
			return svc.RunBackgroundTask(func() { work(svc.lifecycleCtx) })
		}
	}
}

// needsCodes skips a test of the codes where the server makes none.
func needsCodes(t *testing.T) {
	t.Helper()
	if !passesReadCodes {
		t.Skip("no codes on this system: TestNoCodesWhereNobodyReadsThem")
	}
}

// Where a pass cannot ask what is in memory, searches answer and nobody makes codes.
func TestNoCodesWhereNobodyReadsThem(t *testing.T) {
	if passesReadCodes {
		t.Skip("this system has codes")
	}
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	for i := range exactBlock {
		require.NoError(t, store.Add(fmt.Sprint(i), []float32{1, 0, 0}))
	}
	store.background = func(func(context.Context)) bool { t.Error("codes are made"); return false }
	store.wantRowCodes()
	hits, _, err := store.bestRows(t.Context(), []float32{1, 0, 0}, 1, .9)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.NoFileExists(t, store.vecPath+rowcodes.Suffix)
}

// makerBusy reads the state that only the maker itself may set.
func makerBusy(store *VectorFileStore) bool {
	return atomic.LoadInt32((*int32)(reflect.ValueOf(&store.maker).Elem().Field(0).FieldByName("v").Addr().UnsafePointer())) == 1
}

func codedRows(store *VectorFileStore) int64 {
	coded, _, _ := store.rowCodeStatus()
	return coded
}

// makeCodesBySearching asks questions until every whole block of rows has its codes.
func makeCodesBySearching(t testing.TB, svc *Service) {
	t.Helper()
	store := svc.vectorFileStore
	inMemory(t, no) // otherwise no search needs them
	withCodes(svc, true)
	query := make([]float32, store.GetDimensions())
	query[0] = 1
	require.Eventually(t, func() bool {
		_, err := svc.VectorQueryNodesWithOptions(t.Context(), query, VectorQuerySpec{Property: "vec", Limit: 1, Exact: true}, nil)
		require.NoError(t, err)
		_, rows, _ := store.stateVersion()
		return codedRows(store) == rows/exactBlock*exactBlock && !makerBusy(store)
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
	store := svc.vectorFileStore
	require.NotNil(t, store)
	withCodes(svc, false)
	require.Eventually(t, func() bool { return !makerBusy(store) }, time.Minute, time.Millisecond)
	store.mu.Lock()
	defer store.mu.Unlock()
	require.NoError(t, store.useCodesLocked(nil).Remove())
	return svc, spy
}

// An exact search over codes gives the answer of one over the vectors, to the last
// bit, and reads the same stored nodes. As a control, codes that hide their errors
// lose hits.
func TestExactSearchOverCodesAnswersTheSame(t *testing.T) {
	needsCodes(t)
	for _, structured := range []bool{true, false} {
		// One after the other: inMemory is for the whole process.
		t.Run(fmt.Sprintf("structured=%v", structured), func(t *testing.T) {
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
			require.Zero(t, codedRows(store))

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

			// Codes that say they have no error, written as the maker writes them.
			size := rowCodeSize(512)
			stored, opened := store.passScratch(store.passForm()).room()
			for block := range codedRows(store) / exactBlock {
				codes, err := store.codes.Read(block, stored, opened)
				require.NoError(t, err)
				for row := range exactBlock {
					clear(codes[row*size+4:][:4])
				}
				require.NoError(t, store.codes.Put(block, codes))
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
	needsCodes(t)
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
	needsCodes(t)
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

// Vectors written since are found and get their codes, and codes of rows that have other
// numbers now are not used.
func TestRowCodesFollowTheRows(t *testing.T) {
	needsCodes(t)
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_OBSOLETE", "1")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_MIN_SIZE_MB", "0")
	t.Setenv("NORNICDB_VECTOR_VFS_COMPACT_DEAD_RATIO", "0")
	nodes := codePopulation(true, 3*exactBlock, 64)
	svc, spy := newCodeService(t, 64, nodes[:2*exactBlock])
	store := svc.vectorFileStore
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
	makeCodesBySearching(t, svc)
	require.Equal(t, int64(3*exactBlock), codedRows(store))
	check()

	compacted, err := store.CompactIfNeeded()
	require.NoError(t, err)
	require.True(t, compacted)
	require.Zero(t, codedRows(store), "codes of rows that have other numbers now")
	require.NoFileExists(t, store.vecPath+rowcodes.Suffix)
	check()
	makeCodesBySearching(t, svc)
	check()
	require.FileExists(t, store.vecPath+rowcodes.Suffix)
}

// Questions beside writes: a node that nobody touches is never missing, and once the
// writes are over the answer is that of the vectors in memory.
func TestExactSearchOverCodesBesideWrites(t *testing.T) {
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, spy := newCodeService(t, 32, nodes)
	withCodes(svc, true)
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
	require.Equal(t, passesReadCodes, codedRows(svc.vectorFileStore) > 0)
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
	needsCodes(t)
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
	stored, err := os.ReadFile(store.vecPath + rowcodes.Suffix)
	require.NoError(t, err)
	require.NotContains(t, string(stored), string(plain.numbers(dims)))
	var opened atomic.Int64
	vectorRowOpenHook = func() { opened.Add(1) }
	defer func() { vectorRowOpenHook = nil }()
	require.True(t, sameAnswer(want, answer(t, svc, asked)))
	require.LessOrEqual(t, opened.Load(), int64(count/exactBlock+2*21), "a block of codes is opened at once")
}

func randomVector(random *rand.Rand, dims int) []float32 {
	vec := make([]float32, dims)
	for d := range vec {
		vec[d] = float32(random.NormFloat64())
	}
	return vector.Normalize(vec)
}

// Codes for vectors that come later are made without a word: a steady writer would fill the
// log.
func TestMakingRowCodesIsLoggedOnce(t *testing.T) {
	needsCodes(t)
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
	nodes := codePopulation(true, 2*exactBlock, 32)
	svc, _ := newCodeService(t, 32, nodes)
	store := svc.vectorFileStore
	logged := &bytes.Buffer{}
	slot := &atomic.Pointer[slog.Logger]{}
	slot.Store(slog.New(slog.NewTextHandler(logged, nil)))
	store.logSlot = slot
	questions := codeQuestions(t, svc, nodes, 1)
	want := answer(t, svc, questions[0])
	inTheWay := store.vecPath + rowcodes.Suffix
	require.NoError(t, os.MkdirAll(filepath.Join(inTheWay, "something"), 0o755))
	withCodes(svc, true)
	for range 5 {
		require.True(t, sameAnswer(want, answer(t, svc, questions[0])))
		require.Eventually(t, func() bool { return !makerBusy(store) }, 10*time.Second, time.Millisecond)
	}
	require.Zero(t, codedRows(store))
	if passesReadCodes {
		require.Equal(t, 1, strings.Count(logged.String(), "making codes"))
	}
	require.NoError(t, store.Save(), "the vectors are saved all the same")

	require.NoError(t, os.RemoveAll(inTheWay))
	store.mu.Lock()
	store.maker.Retry()
	store.mu.Unlock()
	answer(t, svc, questions[0])
	require.NoError(t, svc.Close())
	require.False(t, makerBusy(store), "the service ended before the work on its codes")
	require.Nil(t, store.codes)
}

// From the second block on the maker takes no more memory.
func TestMakingRowCodesReusesItsBuffers(t *testing.T) {
	const dims = 64
	store, err := NewVectorFileStore(filepath.Join(t.TempDir(), "vectors"), dims)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	random := rand.New(rand.NewSource(2))
	var want []rowCode
	for i := range 2 * exactBlock {
		vec, code := randomVector(random, dims), make(rowCode, rowCodeSize(dims))
		require.NoError(t, store.Add(fmt.Sprint(i), vec))
		code.encode(vector.Normalize(vec))
		want = append(want, code)
	}
	codes, err := rowcodes.Create(store.vecPath, store.rowCodesKind(), rowcodes.Content{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = codes.Remove() })
	maker := codeMaker{store: store, layout: store.layout, codes: codes}
	for block := range int64(2) {
		require.NoError(t, maker.make(block))
		stored, opened := store.passScratch(store.passForm()).room()
		made, err := codes.Read(block, stored, opened)
		require.NoError(t, err)
		for row := range exactBlock {
			require.Equal(t, want[int(block)*exactBlock+row], rowCode(made[row*rowCodeSize(dims):][:rowCodeSize(dims)]))
		}
	}
	require.LessOrEqual(t, testing.AllocsPerRun(5, func() { _ = maker.make(1) }), 2.0)
	require.ErrorIs(t, maker.make(2), errVectorRow)
}

// A search over codes ends as soon after its cancellation as one over the vectors.
func TestSweepOverCodesEndsOnCancellation(t *testing.T) {
	needsCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, 2*exactBlock, 32))
	makeCodesBySearching(t, svc)
	store := svc.vectorFileStore
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var visited, overCodes atomic.Int64
	_, _, err := sweepRows(ctx, store, 0, store.liveRows(), func(found []int64, _ int64, _ float32, _ []float32, code rowCode) []int64 {
		if code != nil {
			overCodes.Add(1)
		}
		if visited.Add(1) == 100 {
			cancel()
		}
		return found
	})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, visited.Load(), overCodes.Load())
	require.Less(t, visited.Load(), int64(100+(mostPassReaders+1)*searchBatchSize))
	require.Zero(t, passHelpers.count)
}

// A search that panics, in the goroutine of the caller or in one of its helpers, gives
// everything back before the panic reaches the caller, who may recover it.
func TestPassGivesEverythingBackAfterAPanic(t *testing.T) {
	needsCodes(t)
	stretch := passStretch
	passStretch = 4
	t.Cleanup(func() { passStretch = stretch })
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(16))
	const dims, blocks = 32, 12
	svc, _ := newCodeService(t, dims, codePopulation(true, blocks*exactBlock, dims))
	store := svc.vectorFileStore
	makeCodesNow(store) // nothing goes on in the background, where it could have the lock
	query := make([]float32, dims)
	query[0] = 1
	for _, here := range []func() bool{yes, no} { // over the vectors, and over the codes
		inMemory(t, here)
		for at := range int64(blocks * 2) {
			var looked atomic.Int64
			require.PanicsWithValue(t, "in the callback", func() {
				_, _, _ = sweepRows(t.Context(), store, 0, store.liveRows(), func(found []int, _ int64, _ float32, _ []float32, _ rowCode) []int {
					if looked.Add(1) == 1+at*exactBlock/2 {
						panic("in the callback")
					}
					return found
				})
			}, "after %d half blocks", at)
			require.Zero(t, passHelpers.count)
			require.Zero(t, passHelpers.bytes)
			require.True(t, store.mu.TryLock(), "a reader still has the lock")
			store.mu.Unlock()
		}
		_, _, err := store.bestRows(t.Context(), query, 5, -1)
		require.NoError(t, err)
	}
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
	needsCodes(t)
	svc, _ := newCodeService(t, 32, codePopulation(true, exactBlock, 32))
	store := svc.vectorFileStore
	rowCodeTurn <- struct{}{}
	giveBack := sync.OnceFunc(func() { <-rowCodeTurn })
	defer giveBack()
	withCodes(svc, true)
	query := make([]float32, 32)
	query[0] = 1
	for range 3 {
		answer(t, svc, codeQuestion{query, VectorQuerySpec{Property: "vec", Limit: 1, Exact: true}})
	}
	require.True(t, makerBusy(store))
	require.Zero(t, codedRows(store))
	giveBack()
	require.Eventually(t, func() bool { return codedRows(store) == exactBlock }, 10*time.Second, time.Millisecond)
}

// Some blocks have their codes and others do not: the answer is the same, with one reader
// and with as many as there may be.
func TestSearchOverSomeCodesAnswersTheSame(t *testing.T) {
	needsCodes(t)
	stretch := passStretch
	passStretch = 2
	t.Cleanup(func() { passStretch = stretch })
	nodes := codePopulation(true, 9*exactBlock+77, 32)
	svc, _ := newCodeService(t, 32, nodes)
	store := svc.vectorFileStore
	questions := codeQuestions(t, svc, nodes, 2)
	var want [][]VectorQueryHit
	for _, asked := range questions {
		want = append(want, answer(t, svc, asked))
	}
	makeCodesBySearching(t, svc)
	withCodes(svc, false)
	var kept [][]byte
	for block := range codedRows(store) / exactBlock {
		stored, opened := store.passScratch(store.passForm()).room()
		codes, err := store.codes.Read(block, stored, opened)
		require.NoError(t, err)
		kept = append(kept, append(make([]byte, 0, store.rowCodesKind().OpenedBytes()), codes...))
	}
	random := rand.New(rand.NewSource(9))
	for _, processors := range []int{1, 2, 16} {
		func() {
			defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(processors))
			for round := range 12 {
				for block, codes := range kept {
					require.NoError(t, store.codes.Put(int64(block), codes))
					if random.Intn(3) == 0 {
						writeCodes(t, store, int64(block), 0, make([]byte, store.rowCodesKind().StoredBytes())) // as if it was never written
					}
				}
				for i, asked := range questions {
					require.True(t, sameAnswer(want[i], answer(t, svc, asked)), "%d processors, round %d, question %d", processors, round, i)
				}
			}
		}()
	}
	require.Zero(t, passHelpers.count)
}

// However many passes run at once, and however large the vectors of each, their helpers are
// no more than so many and hold no more than so much.
func TestPassesShareTheirHelpers(t *testing.T) {
	const small, large = 1 << 20, 5 << 20
	var back []func()
	take := func(want, readers, each int) {
		t.Helper()
		taken, giveBack := takePassHelpers(passStretch, readers, each)
		require.Equal(t, want, taken)
		back = append(back, giveBack)
	}
	take(5, 6, small)
	take(2, 8, small) // the readers
	take(0, 8, small)
	back[0]()
	take(1, 8, large) // 2 and 5 MiB are held, and 5 more by the first reader
	take(0, 8, large)
	for _, giveBack := range back[1:] {
		giveBack()
	}
	require.Zero(t, passHelpers.count)
	require.Zero(t, passHelpers.bytes)
	require.Equal(t, 1, passReaders(mostPassBytes+1), "one that is larger than what all may hold")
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
			require.Less(t, closer, 1.1*float64(code.residual())+2*exactScoreSlack(dims))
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
	needsCodes(t)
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
