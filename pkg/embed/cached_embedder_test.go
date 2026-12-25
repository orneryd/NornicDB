package embed

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// mockEmbedder tracks calls for testing
type mockEmbedder struct {
	calls     int64
	batchSize int
}

func TestCachedEmbedderBatchesChunksAcrossDocuments(t *testing.T) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 100)

	results, err := cached.EmbedDocumentBatchChunks(context.Background(), []string{"first", "second", "third"}, 512, 0)
	require.NoError(t, err)
	require.Len(t, results, 3)
	require.Equal(t, 3, mock.batchSize)
	for i, result := range results {
		require.Equal(t, []string{[]string{"first", "second", "third"}[i]}, result.Chunks)
		require.Len(t, result.Embeddings, 1)
	}
}

func (m *mockEmbedder) Embed(ctx context.Context, text string) ([]float32, error) {
	atomic.AddInt64(&m.calls, 1)
	// Return deterministic embedding based on text hash
	return []float32{float32(len(text)), 0.5, 0.5}, nil
}

func (m *mockEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	atomic.AddInt64(&m.calls, int64(len(texts)))
	m.batchSize = len(texts)
	results := make([][]float32, len(texts))
	for i, text := range texts {
		results[i] = []float32{float32(len(text)), 0.5, 0.5}
	}
	return results, nil
}

func (m *mockEmbedder) Model() string    { return "mock" }
func (m *mockEmbedder) Dimensions() int  { return 3 }
func (m *mockEmbedder) Backend() string  { return "cpu" } // Plan 04-05 D-06: closed enum
func (m *mockEmbedder) CallCount() int64 { return atomic.LoadInt64(&m.calls) }

func (m *mockEmbedder) ChunkText(text string, maxTokens, overlap int) ([]string, error) {
	return []string{text}, nil
}

type typedMockEmbedder struct {
	mockEmbedder
	typedCalls int64
}

func (m *typedMockEmbedder) EmbedWithInputType(ctx context.Context, text, inputType string) ([]float32, error) {
	vecs, err := m.EmbedBatchWithInputType(ctx, []string{text}, inputType)
	if err != nil || len(vecs) == 0 {
		return nil, err
	}
	return vecs[0], nil
}

func (m *typedMockEmbedder) EmbedBatchWithInputType(ctx context.Context, texts []string, inputType string) ([][]float32, error) {
	atomic.AddInt64(&m.typedCalls, int64(len(texts)))
	base := float32(1)
	if inputType == InputTypeDocument {
		base = 2
	}
	results := make([][]float32, len(texts))
	for i, text := range texts {
		results[i] = []float32{base, float32(len(text)), 0} // Dimensions() is 3
	}
	return results, nil
}

func TestCachedEmbedder_CacheHit(t *testing.T) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 100)
	ctx := context.Background()

	// First call - cache miss
	_, err := cached.Embed(ctx, "hello world")
	if err != nil {
		t.Fatal(err)
	}
	if mock.CallCount() != 1 {
		t.Errorf("Expected 1 call, got %d", mock.CallCount())
	}

	// Second call with same text - cache hit
	_, err = cached.Embed(ctx, "hello world")
	if err != nil {
		t.Fatal(err)
	}
	if mock.CallCount() != 1 {
		t.Errorf("Expected still 1 call (cache hit), got %d", mock.CallCount())
	}

	// Third call with different text - cache miss
	_, err = cached.Embed(ctx, "different text")
	if err != nil {
		t.Fatal(err)
	}
	if mock.CallCount() != 2 {
		t.Errorf("Expected 2 calls, got %d", mock.CallCount())
	}

	// Verify stats
	stats := cached.Stats()
	if stats.Hits != 1 {
		t.Errorf("Expected 1 hit, got %d", stats.Hits)
	}
	if stats.Misses != 2 {
		t.Errorf("Expected 2 misses, got %d", stats.Misses)
	}
	if stats.Size != 2 {
		t.Errorf("Expected cache size 2, got %d", stats.Size)
	}
}

func TestCachedEmbedder_TypedCacheSeparatesQueryAndDocument(t *testing.T) {
	base := &typedMockEmbedder{}
	cached := NewCachedEmbedder(base, 100)
	ctx := context.Background()

	queryVec, err := cached.EmbedWithInputType(ctx, "same text", InputTypeQuery)
	if err != nil {
		t.Fatal(err)
	}
	docVec, err := cached.EmbedWithInputType(ctx, "same text", InputTypeDocument)
	if err != nil {
		t.Fatal(err)
	}
	queryVecAgain, err := cached.EmbedWithInputType(ctx, "same text", InputTypeQuery)
	if err != nil {
		t.Fatal(err)
	}

	if queryVec[0] != 1 || queryVecAgain[0] != 1 {
		t.Fatalf("query cache returned wrong vector: first=%v second=%v", queryVec, queryVecAgain)
	}
	if docVec[0] != 2 {
		t.Fatalf("document cache returned wrong vector: %v", docVec)
	}
	if got := atomic.LoadInt64(&base.typedCalls); got != 2 {
		t.Fatalf("expected two typed cache misses, got %d", got)
	}
	stats := cached.Stats()
	if stats.Hits != 1 || stats.Misses != 2 {
		t.Fatalf("unexpected typed cache stats: %+v", stats)
	}
}

// Embed asks for a question and EmbedBatch for documents. A provider that
// tells them apart must not get the vector of one for the other.
func TestCachedEmbedder_EmbedAndEmbedBatchShareOnlyUntypedVectors(t *testing.T) {
	ctx := context.Background()
	for _, questionFirst := range []bool{true, false} {
		typed := &typedMockEmbedder{}
		cached := NewCachedEmbedder(typed, 100)
		for i := range 4 {
			if (i%2 == 0) == questionFirst {
				vector, err := cached.Embed(ctx, "same")
				require.NoError(t, err)
				require.Equal(t, []float32{1, 4, 0}, vector)
			} else {
				vectors, err := cached.EmbedBatch(ctx, []string{"same"})
				require.NoError(t, err)
				require.Equal(t, [][]float32{{2, 4, 0}}, vectors)
			}
		}
		require.Equal(t, int64(2), atomic.LoadInt64(&typed.typedCalls), "one request for each input type")
	}
	untyped := &mockEmbedder{}
	cached := NewCachedEmbedder(untyped, 100)
	_, err := cached.EmbedBatch(ctx, []string{"same"})
	require.NoError(t, err)
	_, err = cached.Embed(ctx, "same")
	require.NoError(t, err)
	require.Equal(t, int64(1), untyped.CallCount())
}

func TestCachedEmbedder_BatchCaching(t *testing.T) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 100)
	ctx := context.Background()

	// Pre-cache one text
	_, _ = cached.Embed(ctx, "cached")

	// Batch with mix of cached and new
	texts := []string{"cached", "new1", "new2"}
	_, err := cached.EmbedBatch(ctx, texts)
	if err != nil {
		t.Fatal(err)
	}

	// Should only call base for new texts (2), plus the pre-cache (1)
	// Total: 1 (pre-cache) + 2 (batch misses) = 3
	if mock.CallCount() != 3 {
		t.Errorf("Expected 3 total calls, got %d", mock.CallCount())
	}

	// Verify batch size was only the misses
	if mock.batchSize != 2 {
		t.Errorf("Expected batch of 2 (misses only), got %d", mock.batchSize)
	}

	stats := cached.Stats()
	if stats.Hits != 1 {
		t.Errorf("Expected 1 hit (from batch), got %d", stats.Hits)
	}
}

func TestCachedEmbedder_LRUEviction(t *testing.T) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 3) // Small cache
	ctx := context.Background()

	// Fill cache
	_, _ = cached.Embed(ctx, "a")
	_, _ = cached.Embed(ctx, "b")
	_, _ = cached.Embed(ctx, "c")

	if cached.Stats().Size != 3 {
		t.Errorf("Expected size 3, got %d", cached.Stats().Size)
	}

	// Add one more - should evict "a" (oldest)
	_, _ = cached.Embed(ctx, "d")

	if cached.Stats().Size != 3 {
		t.Errorf("Expected size still 3 after eviction, got %d", cached.Stats().Size)
	}

	// "a" should be evicted, so this should be a cache miss
	callsBefore := mock.CallCount()
	_, _ = cached.Embed(ctx, "a")
	if mock.CallCount() == callsBefore {
		t.Error("Expected cache miss for evicted 'a', but got hit")
	}
}

func TestCachedEmbedder_Concurrent(t *testing.T) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 1000)
	ctx := context.Background()

	// Warm the two keys first so this test verifies concurrent cache hits
	// deterministically instead of relying on goroutine scheduling.
	_, err := cached.Embed(ctx, "text")
	if err != nil {
		t.Fatal(err)
	}
	_, err = cached.Embed(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			text := "text"
			if i%2 == 0 {
				text = "other"
			}
			_, err := cached.Embed(ctx, text)
			if err != nil {
				t.Error(err)
			}
		}(i)
	}
	wg.Wait()

	// Should only have 2 unique texts cached
	stats := cached.Stats()
	if stats.Size != 2 {
		t.Errorf("Expected 2 unique cached, got %d", stats.Size)
	}

	// After warm-up all concurrent requests should be hits.
	if stats.Hits < 100 {
		t.Errorf("Expected at least 100 cache hits, got %d", stats.Hits)
	}
	if stats.Misses != 2 {
		t.Errorf("Expected exactly 2 warm-up misses, got %d", stats.Misses)
	}
	if mock.CallCount() != 2 {
		t.Errorf("Expected exactly 2 underlying embed calls, got %d", mock.CallCount())
	}
}

func BenchmarkCachedEmbedder_CacheHit(b *testing.B) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, 1000)
	ctx := context.Background()

	// Pre-warm cache
	_, _ = cached.Embed(ctx, "benchmark text")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = cached.Embed(ctx, "benchmark text")
	}
}

func BenchmarkCachedEmbedder_CacheMiss(b *testing.B) {
	mock := &mockEmbedder{}
	cached := NewCachedEmbedder(mock, b.N+1)
	ctx := context.Background()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		text := string(rune('a' + i%26))
		_, _ = cached.Embed(ctx, text)
	}
}
