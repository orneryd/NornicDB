package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/localization"
)

const maxVectorQueryEmbedCacheEntries = 2048

func cloneFloat32Slice(src []float32) []float32 {
	if len(src) == 0 {
		return nil
	}
	out := make([]float32, len(src))
	copy(out, src)
	return out
}

func (e *StorageExecutor) embedVectorQueryText(ctx context.Context, text string) ([]float32, error) {
	ctx, finish, err := e.queryEmbedder.BeginUse(ctx)
	if err != nil {
		return nil, err
	}
	defer finish()
	state := e.queryEmbeddingState(ctx)
	if state == nil || state.embedder == nil {
		return nil, localizedError(localization.CypherCoreEmbedderNotConfigured(), nil)
	}
	// Only the provider can determine whether case or whitespace changes meaning.
	// Share work only for identical input, including concurrent requests.
	if strings.TrimSpace(text) == "" {
		return embedQueryChunked(ctx, state.embedder, text)
	}

	state.mu.Lock()
	if vec, ok := state.cache[text]; ok {
		state.mu.Unlock()
		return cloneFloat32Slice(vec), nil
	}
	if in, ok := state.inflight[text]; ok {
		state.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-in.done:
			if in.err != nil {
				return nil, in.err
			}
			return cloneFloat32Slice(in.vec), nil
		}
	}

	in := &vectorEmbedInflight{done: make(chan struct{})}
	state.inflight[text] = in
	state.mu.Unlock()

	vec, err := embedQueryChunked(ctx, state.embedder, text)
	in.vec = cloneFloat32Slice(vec)
	in.err = err

	state.mu.Lock()
	delete(state.inflight, text)
	if err == nil && len(in.vec) > 0 {
		if len(state.cache) >= maxVectorQueryEmbedCacheEntries {
			// Keep eviction policy simple and deterministic: clear on capacity.
			state.cache = make(map[string][]float32, 512)
		}
		// Detach the retained key from the source statement.
		state.cache[strings.Clone(text)] = cloneFloat32Slice(in.vec)
	}
	close(in.done)
	state.mu.Unlock()

	if err != nil {
		return nil, err
	}
	return cloneFloat32Slice(in.vec), nil
}
